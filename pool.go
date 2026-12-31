// Package mempool maintains a bounded, volatile set of standalone transactions.
package mempool

import (
	"bytes"
	"container/list"
	"errors"
	"log/slog"
	"math/big"
	"slices"
	"sort"
	"sync"
	"time"

	"galben.org/node/internal/config"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// ErrConflict reports a transaction that competes with an admitted one and
// does not qualify as its replacement.
var ErrConflict = errors.New("conflicting transaction or insufficient fee increase")

// Minimum relative fee increase for a replacement.
const replacementFeePercent = 10

// slot identifies the position of a transaction in its replay history. Only
// one transaction per slot can be included, so a second one must replace the
// first.
type slot struct {
	address    state.Address
	timestamp  uint64
	withdrawal bool
}

// entry is an admitted transaction with the values needed to order and evict
// it. Everything except positions and pending stays constant after admission.
type entry struct {
	positions [indexCount]int
	slot
	id         state.ID
	raw        []byte
	fee, order uint64
	pending    bool
	until      uint64
	source     state.ID
	cost       *big.Int
	shortID    p2p.Short
	// Turn to receive the funds of the sender. A replacement inherits it.
	turn uint64
}

// entrySize is the size charged to the pool budget, including a fixed
// overhead.
func entrySize(raw []byte) uint64 { return uint64(len(raw)) + 384 }
func (e *entry) size() uint64     { return entrySize(e.raw) }

// higher reports whether e has priority over other: larger fee, then earlier
// arrival.
func (e *entry) higher(other *entry) bool {
	return e.fee > other.fee || e.fee == other.fee && e.order < other.order
}

// Pool is the set of admitted transactions for the tip in parent. All fields
// are protected by mu. The rebase mutex serializes tip changes, and whoever
// needs both locks takes rebase first.
type Pool struct {
	eviction                                           [indexCount]evictionIndex
	rebase                                             sync.Mutex
	mu                                                 sync.RWMutex
	validator                                          *validation.Validator
	parent                                             *state.View
	limit, used, pending, withdrawals, order, revision uint64
	entries                                            map[state.ID]*entry
	pageIDs                                            []state.ID
	short                                              map[p2p.Short][]*entry
	priority                                           []*entry
	pageChanges                                        []orderChange[state.ID]
	priorityChanges                                    []orderChange[*entry]
	retiredBytes                                       uint64
	cache                                              CacheStats
	slots                                              map[slot]*entry
	committed                                          map[state.Address]*big.Int
	waiting                                            map[state.ID]*list.Element
	retries                                            list.List
	reinsertion                                        ReinsertionStats
	logger                                             *slog.Logger
}

// New creates an empty pool. The limit is the memory budget in bytes.
func New(v *validation.Validator, parent *state.View, limit uint64) *Pool {
	return &Pool{short: make(map[p2p.Short][]*entry), validator: v, parent: parent, limit: limit, entries: make(map[state.ID]*entry), slots: make(map[slot]*entry), committed: make(map[state.Address]*big.Int)}
}

// Stats returns the number of entries, the budget used by all of them and by
// the pending ones, and a revision that changes with every modification.
func (p *Pool) Stats() (count int, used, pending, revision uint64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.entries), p.used, p.pending, p.revision
}

// AddWithLock validates and admits a transaction received from a user or a
// peer. It takes the optional publication lock before the pool lock only for
// confirmation. Arrival order is independent of signature completion.
func (p *Pool) AddWithLock(tx transaction.Transaction, now uint64, publication sync.Locker) (result validation.Result) {
	// Run after every lock has been released.
	defer func() { p.logAdmission(result) }()
	// Fix the parent and the arrival order before the slow part.
	p.mu.Lock()
	parent := p.parent
	p.order++
	order := p.order
	p.mu.Unlock()

	// Work on a private copy that the caller cannot modify later.
	raw, err := transaction.Marshal(tx)
	if err != nil {
		return validation.Result{Err: err}
	}
	owned, err := transaction.Unmarshal(raw)
	if err != nil {
		return validation.Result{Err: err}
	}
	ctx := transaction.Context{ChainID: parent.Config().ChainID}
	id, err := ctx.Hash(owned)
	if err != nil {
		return validation.Result{Err: err}
	}
	// Skip the signature check for a transaction that is already in the pool.
	p.mu.RLock()
	duplicate := p.parent == parent && p.entries[id] != nil && p.waiting[id] == nil
	p.mu.RUnlock()
	if duplicate {
		return validation.Result{Status: validation.Duplicate}
	}
	// Validate without holding any lock.
	r := p.validator.ValidateTransaction(parent, owned, now)
	var e *entry
	if r.Status == validation.Valid || r.Status == validation.PendingFunding {
		e = newEntry(id, owned, raw, order)
	}

	if publication != nil {
		publication.Lock()
		defer publication.Unlock()
	}
	p.mu.Lock()
	if parent != p.parent && (e == nil || parent.Config().ChainID != p.parent.Config().ChainID) {
		// No reusable verification. Pin the next parent for one final pass,
		// leaving the pool available to unrelated readers and admissions.
		p.mu.Unlock()
		p.rebase.Lock()
		defer p.rebase.Unlock()
		parent = p.parent
		ctx := transaction.Context{ChainID: parent.Config().ChainID}
		id, err = ctx.Hash(owned)
		if err != nil {
			return validation.Result{Err: err}
		}
		r = p.validator.ValidateTransaction(parent, owned, now)
		e = nil
		if r.Status == validation.Valid || r.Status == validation.PendingFunding {
			e = newEntry(id, owned, raw, order)
		}
		p.mu.Lock()
	}
	defer p.mu.Unlock()
	if p.entries[id] != nil {
		r = validation.Result{Status: validation.Duplicate}
	} else if e != nil {
		// The tip changed but the signature is still valid. Repeat only the
		// checks that depend on the state.
		if parent != p.parent {
			r = e.recheck(p.parent, owned, now)
		}
		if r.Status == validation.Valid || r.Status == validation.PendingFunding {
			r = p.confirm(e, r, false)
		}
	}
	p.finishAdmission(id, r)
	return r
}

// finishAdmission removes a transaction from the retry queue once the pool
// accepts it by another path.
func (p *Pool) finishAdmission(id state.ID, r validation.Result) {
	if waiting := p.waiting[id]; waiting != nil && admitted(r) {
		p.removeRetry(waiting)
		p.reinsertion.Recovered++
	}
}

// recheck repeats the state checks against another parent, without the
// signature.
func (e *entry) recheck(parent *state.View, tx transaction.Transaction, now uint64) validation.Result {
	if err := validation.CheckStandalone(parent, tx, now); err != nil {
		return validation.Result{Err: err}
	}
	if e.withdrawal {
		return validation.CheckWithdrawal(parent, e.address, e.timestamp, e.source, e.cost)
	}
	return validation.CheckTransfer(parent, e.address, e.timestamp, e.cost)
}

// Reinsert uses ordinary admission and retains only capacity failures.
func (p *Pool) Reinsert(tx transaction.Transaction, now uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.add(tx, now, true)
}

// add admits a transaction while holding p.mu. Detached transactions come
// from a reverted block and are recorded in the reinsertion statistics.
func (p *Pool) add(tx transaction.Transaction, now uint64, detached bool) validation.Result {
	ctx := transaction.Context{ChainID: p.parent.Config().ChainID}
	id, err := ctx.Hash(tx)
	if err != nil {
		r := validation.Result{Err: err}
		if detached {
			p.record(r, 0)
		}
		return r
	}
	// The transaction is already waiting for space.
	waiting := p.waiting[id]
	if detached && waiting != nil {
		p.reinsertion.Coalesced++
		return validation.Result{Status: validation.ResourceLimit, Err: validation.ErrCapacity}
	}
	r := p.admit(id, tx, now, detached)
	if detached {
		p.record(r, validUntil(tx))
	} else {
		p.finishAdmission(id, r)
	}
	return r
}

// admit validates and inserts a transaction. With retain, a transaction that
// does not fit goes to the retry queue.
func (p *Pool) admit(id state.ID, tx transaction.Transaction, now uint64, retain bool) validation.Result {
	if p.entries[id] != nil {
		return validation.Result{Status: validation.Duplicate}
	}
	r := p.validator.ValidateTransaction(p.parent, tx, now)
	if r.Status != validation.Valid && r.Status != validation.PendingFunding {
		return r
	}
	raw, err := transaction.Marshal(tx)
	if err != nil {
		return validation.Result{Err: err}
	}
	return p.confirm(newEntry(id, tx, raw, p.order+1), r, retain)
}

// newEntry extracts the ordering and funding data from a validated
// transaction.
func newEntry(id state.ID, tx transaction.Transaction, raw []byte, order uint64) *entry {
	e := &entry{shortID: p2p.ShortID(raw), id: id, raw: raw, order: order, turn: order}
	switch x := tx.(type) {
	case *transaction.Transfer:
		e.until = x.ValidUntilHeight
		e.cost = new(big.Int).Add(x.Fee.Units(), x.Amount.Units())
		e.slot = slot{identity.DeriveAddress(x.SenderPublicKey), x.Timestamp, false}
		e.fee = x.Fee.Units().Uint64()
	case *transaction.BatchTransfer:
		e.until = x.ValidUntilHeight
		e.cost = x.Fee.Units()
		for _, r := range x.Recipients {
			e.cost.Add(e.cost, r.Amount.Units())
		}
		e.slot = slot{identity.DeriveAddress(x.SenderPublicKey), x.Timestamp, false}
		e.fee = x.Fee.Units().Uint64()
	case *transaction.GenesisWithdrawal:
		e.until = x.ValidUntilHeight
		e.source = x.GenesisTransactionHash
		e.cost = x.Amount.Units()
		e.slot = slot{x.RecipientAddress, x.Timestamp, true}
	}
	return e
}

// The maximum fee always replaces a lower one.
func replacementFee(fee uint64) uint64 {
	return min(transaction.MaximumFee, fee+max(1, (fee*replacementFeePercent+99)/100))
}

// Validation checks each payment alone. Funded payments of one sender must
// also fit together. A replacement releases the cost of the old payment.
func (p *Pool) funded(e, old *entry) bool {
	total := new(big.Int).Set(e.cost)
	if n := p.committed[e.address]; n != nil {
		total.Add(total, n)
	}
	if old != nil && !old.pending {
		total.Sub(total, old.cost)
	}
	return total.Cmp(p.parent.NextFunds(e.address)) <= 0
}

// confirm applies the replacement and funding rules and inserts the entry.
// The caller holds p.mu.
func (p *Pool) confirm(e *entry, r validation.Result, retain bool) validation.Result {
	old := p.slots[e.slot]
	if old != nil {
		// Only the fee and the signature can change, and the increase must be
		// enough.
		if e.withdrawal || e.fee <= old.fee || e.fee < replacementFee(old.fee) || !transaction.SamePayment(e.raw, old.raw) {
			return validation.Result{Err: ErrConflict}
		}
		e.turn = old.turn
	}
	// The payment is valid by itself but does not fit with the others of its
	// sender.
	if r.Status == validation.Valid && !e.withdrawal && !p.funded(e, old) {
		r = validation.Result{Status: validation.PendingFunding, Err: state.ErrBalance}
	}
	e.pending = r.Status == validation.PendingFunding
	if !p.insert(e, old) {
		if retain {
			p.enqueueRetry(e, time.Now())
		}
		return validation.Result{Status: validation.ResourceLimit, Err: validation.ErrCapacity}
	}
	p.order = max(p.order, e.order)
	return r
}

// CacheStats distinguishes full sorts from updates of already ordered views.
type CacheStats struct {
	PageBuilds, PageUpdates         uint64
	PriorityBuilds, PriorityUpdates uint64
	Added, Removed, FundingChanges  uint64
}

// orderChange is a pending addition or removal in an ordered view.
type orderChange[T any] struct {
	value T
	add   bool
}

// Record only committed membership changes. Cold views incur no journal
// allocations. A burst of changes falls back to one lazy sort per view.
func (p *Pool) membership(e *entry, add bool) {
	if add {
		p.cache.Added++
	} else {
		p.cache.Removed++
	}
	if p.pageIDs != nil {
		if len(p.pageChanges) >= min(1024, max(32, len(p.pageIDs)/4)) {
			p.pageIDs, p.pageChanges = nil, nil
		} else {
			p.pageChanges = append(p.pageChanges, orderChange[state.ID]{e.id, add})
		}
	}
	if p.priority != nil {
		if !add {
			p.retiredBytes += e.size()
		}
		// Bound the signed frames retained by a stale priority view.
		if len(p.priorityChanges) >= min(1024, max(32, len(p.priority)/4)) || p.retiredBytes > min(p.limit/8, 4<<20) {
			p.priority, p.priorityChanges, p.retiredBytes = nil, nil, 0
		} else {
			p.priorityChanges = append(p.priorityChanges, orderChange[*entry]{e, add})
		}
	}
}

// Sort only the edits. Equal keys retain mutation order, so the final edit
// wins even when a payment is removed and readmitted between reads.
func mergeOrder[T any](base []T, changes []orderChange[T], size int, less func(T, T) bool) []T {
	sort.SliceStable(changes, func(i, j int) bool { return less(changes[i].value, changes[j].value) })
	out := make([]T, 0, size)
	for i, change := range changes {
		if i+1 < len(changes) && !less(change.value, changes[i+1].value) {
			continue
		}
		pos := sort.Search(len(base), func(i int) bool { return !less(base[i], change.value) })
		out = append(out, base[:pos]...)
		base = base[pos:]
		if len(base) > 0 && !less(change.value, base[0]) {
			base = base[1:]
		}
		if change.add {
			out = append(out, change.value)
		}
	}
	return append(out, base...)
}

// priorityLess orders entries by priority, with the identifier as a tiebreak.
func priorityLess(a, b *entry) bool {
	if a.fee == b.fee && a.order == b.order {
		return bytes.Compare(a.id[:], b.id[:]) < 0
	}
	return a.higher(b)
}

// sorted returns the entries by priority. It never modifies a list that it
// has already returned.
func (p *Pool) sorted() []*entry {
	if p.priority == nil {
		a := make([]*entry, 0, len(p.entries))
		for _, e := range p.entries {
			a = append(a, e)
		}
		sort.Slice(a, func(i, j int) bool { return priorityLess(a[i], a[j]) })
		p.priority = a
		p.cache.PriorityBuilds++
	} else if len(p.priorityChanges) > 0 {
		// Candidates and the quota pass may still be traversing the old slice.
		p.priority = mergeOrder(p.priority, p.priorityChanges, len(p.entries), priorityLess)
		clear(p.priorityChanges)
		p.priorityChanges = p.priorityChanges[:0]
		p.retiredBytes = 0
		p.cache.PriorityUpdates++
	}
	return p.priority
}

// Keep the remainder of the division without overflowing the product.
// pendingLimit returns the bytes available for transfers without funds.
func (p *Pool) pendingLimit() uint64 {
	return p.limit/100*config.PendingFundingPercent + p.limit%100*config.PendingFundingPercent/100
}

// Plan all evictions before altering the original set, including replacements.
// Pending entries only evict each other and leave before any funded transfer.
func (p *Pool) insert(e, old *entry) bool {
	// Simulate the totals after the insertion.
	used, pending, wd := p.used+e.size(), p.pending, p.withdrawals
	if e.pending {
		pending += e.size()
	}
	if e.withdrawal {
		wd += e.size()
	}
	var victims []*entry
	remove := func(x *entry) {
		p.track(x, false)
		victims = append(victims, x)
		used -= x.size()
		if x.pending {
			pending -= x.size()
		}
		if x.withdrawal {
			wd -= x.size()
		}
	}
	// A replacement releases the space of the old payment first.
	if old != nil {
		remove(old)
	}
	// Release space until every quota is met. Each step evicts the least
	// competitive entry of the quota that is exceeded.
	capPending := p.pendingLimit()
	capWD := p.limit / 10
	funded := !e.pending && !e.withdrawal
	for pending > capPending || wd > capWD || used > p.limit {
		kind := allEntries
		if pending > capPending {
			kind = pendingEntries
		} else if wd > capWD {
			kind = withdrawalEntries
		} else if e.pending || funded && len(p.eviction[pendingEntries].items) > 0 {
			kind = pendingEntries
		}
		a := p.eviction[kind].items
		// The new entry cannot displace the remaining ones. Restore the
		// indexes.
		if len(a) == 0 || !e.higher(a[0]) && !(funded && a[0].pending) {
			for _, x := range victims {
				p.track(x, true)
			}
			return false
		}
		remove(a[0])
	}
	// The insertion is certain now, so complete the evictions.
	for _, x := range victims {
		p.unlink(x)
	}
	p.track(e, true)
	p.used, p.pending, p.withdrawals = used, pending, wd
	p.membership(e, true)
	p.short[e.shortID] = append(p.short[e.shortID], e)
	p.entries[e.id] = e
	p.slots[e.slot] = e
	p.revision++
	if old != nil {
		p.log().Debug("[mempool] Transaction replaced", "transactions", len(p.entries), "used_bytes", p.used, "limit_bytes", p.limit)
		victims = victims[1:]
	}
	if len(victims) != 0 {
		p.log().Debug("[mempool] Transactions evicted", "evicted", len(victims), "transactions", len(p.entries), "used_bytes", p.used, "limit_bytes", p.limit)
	}
	return true
}

// unlink removes an entry from the lookup tables. It does not update the
// eviction indexes or the totals.
func (p *Pool) unlink(x *entry) {
	p.membership(x, false)
	bucket := p.short[x.shortID]
	for i, item := range bucket {
		if item == x {
			last := len(bucket) - 1
			bucket[i] = bucket[last]
			bucket[last] = nil
			bucket = bucket[:last]
			break
		}
	}
	if len(bucket) == 0 {
		delete(p.short, x.shortID)
	} else {
		p.short[x.shortID] = bucket
	}
	delete(p.entries, x.id)
	delete(p.slots, x.slot)
}

// drop removes an entry from the pool completely.
func (p *Pool) drop(e *entry) {
	p.track(e, false)
	p.unlink(e)
	p.used -= e.size()
	if e.pending {
		p.pending -= e.size()
	}
	if e.withdrawal {
		p.withdrawals -= e.size()
	}
}

// Rebase moves the pool to a new tip. It discards the entries that are no
// longer eligible, assigns the funds again and readmits the detached
// transactions.
func (p *Pool) Rebase(parent *state.View, detached []transaction.Transaction, now uint64) {
	p.rebase.Lock()
	defer p.rebase.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	sameChain := p.parent.Config().ChainID == parent.Config().ChainID
	p.parent = parent
	p.revision++
	capacity := validation.StandaloneCapacity(parent)
	before := len(p.entries)
	defer func() {
		p.log().Debug("[mempool] Pool moved to a new tip", "height", parent.Height(), "transactions", len(p.entries), "previous_transactions", before,
			"used_bytes", p.used, "pending_bytes", p.pending, "waiting_reinsertion", p.reinsertion.Waiting)
	}()
	var transfers []*entry
	for _, e := range p.entries {
		if !sameChain || len(e.raw) > capacity || !e.eligible(parent, now) {
			p.drop(e)
		} else if !e.withdrawal {
			transfers = append(transfers, e)
		}
	}
	// Assign the funds of each sender in arrival order, as admission does.
	sort.Slice(transfers, func(i, j int) bool { return transfers[i].turn < transfers[j].turn })
	funds := make(map[state.Address]*big.Int)
	for _, e := range transfers {
		left := funds[e.address]
		if left == nil {
			left = parent.NextFunds(e.address)
			funds[e.address] = left
		}
		pending := left.Cmp(e.cost) < 0
		if !pending {
			left.Sub(left, e.cost)
		}
		if pending != e.pending {
			e.pending = pending
			p.fundingChanged(e)
		}
	}
	// Preserve greedy admission order even when the remaining quota
	// can fit a smaller, lower-priority transaction.
	if left := p.pendingLimit(); p.pending > left {
		for _, e := range p.sorted() {
			if !e.pending {
				continue
			}
			if e.size() > left {
				p.drop(e)
			} else {
				left -= e.size()
			}
		}
	}
	// Discard the retries that cannot be included on the new branch.
	for _, item := range p.waiting {
		retry := item.Value.(*retryEntry)
		outside := transaction.CheckValidity(parent.Height()+1, retry.until) != nil
		if !sameChain || outside || len(retry.raw) > capacity {
			p.removeRetry(item)
			p.reinsertion.Discarded++
			if sameChain && outside {
				p.outsideWindow(retry.until)
			} else {
				p.reinsertion.Conflicts++
			}
		}
	}
	for _, tx := range detached {
		p.add(tx, now, true)
	}
}

// Snapshot returns independent copies in fee and arrival order.
func (p *Pool) Snapshot(parent state.Hash) ([]transaction.Transaction, uint64, error) {
	p.mu.Lock()
	if parent != p.parent.Tip() {
		p.mu.Unlock()
		return nil, 0, state.ErrParent
	}
	// Published lists and transaction bytes never change. Decode unlocked.
	entries, revision := p.sorted(), p.revision
	p.mu.Unlock()
	result := make([]transaction.Transaction, 0, len(entries))
	for _, e := range entries {
		tx, err := transaction.Unmarshal(e.raw)
		if err != nil {
			return nil, 0, err
		}
		result = append(result, tx)
	}
	return result, revision, nil
}

// Only entries admitted after full validation reach this path. All fields
// used here are owned by the pool, including the original signed bytes.
func (e *entry) eligible(parent *state.View, now uint64) bool {
	if !protocol.WithinClockLimit(e.timestamp, now) || transaction.CheckValidity(parent.Height()+1, e.until) != nil {
		return false
	}
	if e.withdrawal {
		if last, ok := parent.WithdrawalHistory(e.address); ok && e.timestamp <= last.Timestamp {
			return false
		}
		n, ok := parent.Reserve(e.source)
		return ok && n.Units().Cmp(e.cost) >= 0
	}
	last, ok := parent.TransferHistory(e.address)
	return !ok || e.timestamp > last.Timestamp
}

// Candidates reads immutable transaction bytes in priority order. An entry
// waits for the older ones of its replay history, so a newer payment neither
// invalidates an older one that has funds nor raises its priority.
// A single consumer advances the two independent cursors.
type Candidates struct {
	entries                []*entry
	transfers, withdrawals int
}

// rankedEntry keeps the priority position of an entry while it is regrouped.
type rankedEntry struct {
	*entry
	index int
}

// Candidates returns the entries for a block on top of parent. It fails with
// state.ErrParent if the pool has moved to another tip.
func (p *Pool) Candidates(parent state.Hash) (*Candidates, uint64, error) {
	p.mu.Lock()
	if parent != p.parent.Tip() {
		p.mu.Unlock()
		return nil, 0, state.ErrParent
	}
	entries, revision, view := p.sorted(), p.revision, p.parent
	p.mu.Unlock()
	return &Candidates{entries: inHistoryOrder(view, entries)}, revision, nil
}

// inHistoryOrder delays each entry until the turn of the older ones in its
// replay history. A transfer that the sender can fund does not wait for older
// ones that it cannot, since these may never become valid.
func inHistoryOrder(parent *state.View, entries []*entry) []*entry {
	histories := make(map[slot][]rankedEntry)
	for i, e := range entries {
		histories[e.history()] = append(histories[e.history()], rankedEntry{e, i})
	}
	// Each position holds the entries released at that priority.
	turns := make([][]*entry, len(entries))
	for history, group := range histories {
		sort.Slice(group, func(i, j int) bool { return group[i].timestamp < group[j].timestamp })
		var left *big.Int
		if !history.withdrawal {
			left = parent.NextFunds(history.address)
		}
		// Latest turns given to a funded entry and to any entry.
		var funded, last int
		for _, e := range group {
			turn := &funded
			if left != nil {
				if left.Cmp(e.cost) < 0 {
					turn = &last
				} else {
					left.Sub(left, e.cost)
				}
			}
			*turn = max(*turn, e.index)
			last = max(last, *turn)
			turns[*turn] = append(turns[*turn], e.entry)
		}
	}
	return slices.Concat(turns...)
}

// All entries sharing a replay history map to the same key.
func (e *entry) history() slot { return slot{address: e.address, withdrawal: e.withdrawal} }

// Next returns the next transfer or withdrawal, or nil when there are no
// more.
func (c *Candidates) Next(withdrawal bool) (transaction.Transaction, error) {
	i := &c.transfers
	if withdrawal {
		i = &c.withdrawals
	}
	for *i < len(c.entries) {
		e := c.entries[*i]
		(*i)++
		if e.withdrawal == withdrawal {
			return transaction.Unmarshal(e.raw)
		}
	}
	return nil, nil
}
