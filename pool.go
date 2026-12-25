// Package mempool maintains a bounded, volatile set of standalone transactions.
package mempool

import (
	"bytes"
	"container/list"
	"errors"
	"math/big"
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

var ErrConflict = errors.New("conflicting transaction or insufficient fee increase")

type slot struct {
	address    state.Address
	timestamp  uint64
	withdrawal bool
}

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
}

func entrySize(raw []byte) uint64 { return uint64(len(raw)) + 384 }
func (e *entry) size() uint64     { return entrySize(e.raw) }
func (e *entry) higher(other *entry) bool {
	return e.fee > other.fee || e.fee == other.fee && e.order < other.order
}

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
	waiting                                            map[state.ID]*list.Element
	retries                                            list.List
	reinsertion                                        ReinsertionStats
}

func New(v *validation.Validator, parent *state.View, limit uint64) *Pool {
	return &Pool{short: make(map[p2p.Short][]*entry), validator: v, parent: parent, limit: limit, entries: make(map[state.ID]*entry), slots: make(map[slot]*entry)}
}

func (p *Pool) Stats() (count int, used, pending, revision uint64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.entries), p.used, p.pending, p.revision
}

func (p *Pool) Add(tx transaction.Transaction, now uint64) validation.Result {
	return p.AddWithLock(tx, now, nil)
}

// AddWithLock takes the optional publication lock before the pool lock only
// for confirmation. Arrival order is independent of signature completion.
func (p *Pool) AddWithLock(tx transaction.Transaction, now uint64, publication sync.Locker) validation.Result {
	p.mu.Lock()
	parent := p.parent
	p.order++
	order := p.order
	p.mu.Unlock()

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
	p.mu.RLock()
	duplicate := p.parent == parent && p.entries[id] != nil && p.waiting[id] == nil
	p.mu.RUnlock()
	if duplicate {
		return validation.Result{Status: validation.Duplicate}
	}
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

func (p *Pool) finishAdmission(id state.ID, r validation.Result) {
	if waiting := p.waiting[id]; waiting != nil && admitted(r) {
		p.removeRetry(waiting)
		p.reinsertion.Recovered++
	}
}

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

func (p *Pool) add(tx transaction.Transaction, now uint64, detached bool) validation.Result {
	ctx := transaction.Context{ChainID: p.parent.Config().ChainID}
	id, err := ctx.Hash(tx)
	if err != nil {
		r := validation.Result{Err: err}
		if detached {
			p.reinsertion.record(r)
		}
		return r
	}
	waiting := p.waiting[id]
	if detached && waiting != nil {
		p.reinsertion.Coalesced++
		return validation.Result{Status: validation.ResourceLimit, Err: validation.ErrCapacity}
	}
	r := p.admit(id, tx, now, detached)
	if detached {
		p.reinsertion.record(r)
	} else {
		p.finishAdmission(id, r)
	}
	return r
}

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

func newEntry(id state.ID, tx transaction.Transaction, raw []byte, order uint64) *entry {
	e := &entry{shortID: p2p.ShortID(raw), id: id, raw: raw, order: order}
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

func (p *Pool) confirm(e *entry, r validation.Result, retain bool) validation.Result {
	e.pending = r.Status == validation.PendingFunding
	old := p.slots[e.slot]
	if old != nil {
		if e.withdrawal || e.fee <= old.fee || !transaction.SamePayment(e.raw, old.raw) {
			return validation.Result{Err: ErrConflict}
		}
	}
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

func (p *Pool) CacheStats() CacheStats {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cache
}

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

func priorityLess(a, b *entry) bool {
	if a.fee == b.fee && a.order == b.order {
		return bytes.Compare(a.id[:], b.id[:]) < 0
	}
	return a.higher(b)
}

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

// Plan all evictions before altering the original set, including replacements.
func (p *Pool) insert(e, old *entry) bool {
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
	if old != nil {
		remove(old)
	}
	capPending := p.limit / 100 * config.PendingFundingPercent
	capWD := p.limit / 10
	for pending > capPending || wd > capWD || used > p.limit {
		kind := allEntries
		if pending > capPending {
			kind = pendingEntries
		} else if wd > capWD {
			kind = withdrawalEntries
		}
		a := p.eviction[kind].items
		if len(a) == 0 || !e.higher(a[0]) {
			for _, x := range victims {
				p.track(x, true)
			}
			return false
		}
		remove(a[0])
	}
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
	return true
}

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

func (p *Pool) Rebase(parent *state.View, detached []transaction.Transaction, now uint64) {
	p.rebase.Lock()
	defer p.rebase.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	sameChain := p.parent.Config().ChainID == parent.Config().ChainID
	p.parent = parent
	p.revision++
	for _, e := range p.entries {
		wasPending := e.pending
		if !sameChain || !e.eligible(parent, now) {
			p.drop(e)
			continue
		}
		if wasPending != e.pending {
			p.fundingChanged(e)
		}
	}
	// Preserve greedy admission order even when the remaining quota
	// can fit a smaller, lower-priority transaction.
	if left := p.limit / 100 * config.PendingFundingPercent; p.pending > left {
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
	for _, item := range p.waiting {
		retry := item.Value.(*retryEntry)
		if !sameChain || transaction.CheckValidity(parent.Height()+1, retry.until) != nil {
			p.removeRetry(item)
			p.reinsertion.Discarded++
			if sameChain {
				p.reinsertion.Expired++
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
	defer p.mu.Unlock()
	if parent != p.parent.Tip() {
		return nil, 0, state.ErrParent
	}
	result := make([]transaction.Transaction, 0, len(p.entries))
	for _, e := range p.sorted() {
		tx, err := transaction.Unmarshal(e.raw)
		if err != nil {
			return nil, 0, err
		}
		result = append(result, tx)
	}
	return result, p.revision, nil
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
	if last, ok := parent.TransferHistory(e.address); ok && e.timestamp <= last.Timestamp {
		return false
	}
	a := parent.Account(e.address)
	funds := a.AvailableBalance.Units()
	funds.Add(funds, a.LockedBalance.Units()).Add(funds, a.ImmatureBalance.Units())
	e.pending = funds.Cmp(e.cost) < 0
	return true
}

// Candidates reads immutable transaction bytes in priority order.
// A single consumer advances the two independent cursors.
type Candidates struct {
	entries                []*entry
	transfers, withdrawals int
}

func (p *Pool) Candidates(parent state.Hash) (*Candidates, uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if parent != p.parent.Tip() {
		return nil, 0, state.ErrParent
	}
	return &Candidates{entries: p.sorted()}, p.revision, nil
}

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
