// Admission, replacement, funding and rebasing of the pool.

package mempool

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/big"
	"slices"
	"sync"
	"testing"
	"time"

	"galben.org/node/internal/block"
	"galben.org/node/internal/genesis"
	"galben.org/node/internal/identity"
	"galben.org/node/internal/monetary"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/poas/asr"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/state"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

const transferEntrySize = transaction.TransferSize + 384

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// Add admits a transaction without a publication lock.
func (p *Pool) Add(tx transaction.Transaction, now uint64) validation.Result {
	return p.AddWithLock(tx, now, nil)
}

func units(n int64) monetary.Amount { return must(monetary.FromUnits(big.NewInt(n))) }

type fixture struct {
	key     *identity.PrivateKey
	id      block.ChainID
	source  state.ID
	initial *state.View
	v       *validation.Validator
}

func setup() fixture { return setupChain(block.ChainID{1}) }

func setupChain(id block.ChainID) fixture {
	key := must(identity.GenerateKey())
	g := must(genesis.CreateGenesisBlock(id, 0, key))
	cfg := protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode, ChainID: id, GenesisBlockHash: g.Hash, Consensus: protocol.Consensus{BaseDifficulty: 2, DifficultyGrowthInterval: 105120}}
	view := must(genesis.InitializeGenesisState(cfg, must(g.MarshalBinary())))
	ctx := g.Header.Context(id)
	return fixture{key, id, must(ctx.Hash(g.Body[0])), view, must(validation.New(validation.DefaultLimits()))}
}

func (f fixture) hash(tx transaction.Transaction) state.ID {
	ctx := transaction.Context{ChainID: f.id}
	return must(ctx.Hash(tx))
}

func (f fixture) sign(tx transaction.Transaction, key *identity.PrivateKey) {
	ctx := transaction.Context{ChainID: f.id}
	if err := ctx.Sign(tx, key); err != nil {
		panic(err)
	}
}

func (f fixture) pay(key *identity.PrivateKey, to state.Address, ts, until uint64, value, fee int64) *transaction.Transfer {
	tx := must(transaction.NewTransfer(ts, until, key.PublicKey(), transaction.Recipient{RecipientAddress: to, Amount: units(value)}, units(fee)))
	f.sign(tx, key)
	return tx
}

func (f fixture) withdraw(to state.Address, ts, until uint64, value int64) *transaction.GenesisWithdrawal {
	return must(transaction.NewGenesisWithdrawal(ts, until, f.source, transaction.Recipient{RecipientAddress: to, Amount: units(value)}))
}

// next validates a synthetic block and returns its state. The low difficulty
// is used only by these tests.
func (f fixture) next(t *testing.T, p *state.View, extra ...transaction.Transaction) *state.View {
	t.Helper()
	height := p.Height() + 1
	prev, _ := p.Header(p.Height())
	pk := f.key.PublicKey()
	proof := must(asr.WindowSize(asr.N).Generate(f.id, pk, height, p.Tip(), must(p.Ancestors())))
	fees := must(transaction.TotalFees(extra))
	subsidy := must(monetary.BlockSubsidy(height, must(p.FeeHistory())))
	reward := identity.Address{99}
	body := append(block.Body{
		must(transaction.NewBlockSubsidy(transaction.Recipient{RecipientAddress: reward, Amount: subsidy})),
		must(transaction.NewFeePayment(transaction.Recipient{RecipientAddress: reward, Amount: fees})),
	}, extra...)
	b := &block.Block{Body: body, Header: block.Header{
		Height: height, Version: block.Version, PublicKey: pk, PreviousBlockHash: p.Tip(),
		Timestamp: prev.ActivationTimestamp, ActivationTimestamp: prev.ActivationTimestamp + block.MinimumBlockInterval,
		FirstBlockHash: proof.FirstBlockHash, ActivityProof: proof.ActivityProof,
		TransactionCount: uint32(len(body)), PowTarget: must(p.Config().Consensus.Target(height, fees)),
	}}
	ctx := b.Header.Context(f.id)
	b.Header.MerkleRoot = must(b.Body.MerkleRoot(&ctx))
	for i := uint64(0); ; i++ {
		binary.BigEndian.PutUint64(b.Header.Nonce[8:], i)
		if hash := must(b.Header.Hash()); bytes.Compare(hash[:], b.Header.PowTarget[:]) < 0 {
			break
		}
	}
	if err := b.Sign(f.id, f.key); err != nil {
		t.Fatal(err)
	}
	r := f.v.ValidateBlock(p, b, b.Header.ActivationTimestamp)
	if r.Status != validation.Valid {
		t.Fatal(r)
	}
	return r.View()
}

// fund confirms one withdrawal for each new key.
func (f fixture) fund(t *testing.T, values ...int64) (*state.View, []*identity.PrivateKey) {
	t.Helper()
	var keys []*identity.PrivateKey
	var body []transaction.Transaction
	for _, n := range values {
		key := must(identity.GenerateKey())
		keys = append(keys, key)
		body = append(body, f.withdraw(identity.DeriveAddress(key.PublicKey()), 0, 20, n))
	}
	return f.next(t, f.initial, body...), keys
}

func checkPool(t *testing.T, p *Pool) {
	t.Helper()
	checkOrderedViews(t, p)
	committed := map[state.Address]*big.Int{}
	for _, e := range p.entries {
		if e.pending || e.withdrawal {
			continue
		}
		if committed[e.address] == nil {
			committed[e.address] = new(big.Int)
		}
		committed[e.address].Add(committed[e.address], e.cost)
	}
	if len(committed) != len(p.committed) {
		t.Fatal("stale sender total")
	}
	for a, n := range committed {
		if p.committed[a] == nil || p.committed[a].Cmp(n) != 0 || n.Cmp(p.parent.NextFunds(a)) > 0 {
			t.Fatal("funded payments exceed the sender funds")
		}
	}
	if p.used > p.limit || p.pending > p.pendingLimit() || p.withdrawals > p.limit/10 {
		t.Fatal("quota exceeded")
	}
}

func expect(t *testing.T, r validation.Result, status validation.Status, err error) {
	t.Helper()
	if r.Status != status || !errors.Is(r.Err, err) {
		t.Fatal("unexpected admission", r, status, err)
	}
}

func TestAdmission(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 100_000, 100_000)
	now := uint64(1000)
	p := New(f.v, v, 1<<20)
	to := state.Address{5}
	valid := f.pay(keys[0], to, 10, 20, 10_000, 10)
	expect(t, p.Add(valid, now), validation.Valid, nil)
	expect(t, p.Add(valid, now), validation.Duplicate, nil)
	expect(t, p.Add(f.pay(must(identity.GenerateKey()), to, 10, 20, 10_000, 10), now), validation.PendingFunding, state.ErrBalance)
	expect(t, p.Add(f.pay(keys[0], state.Address{6}, 10, 20, 10_000, 20), now), validation.Invalid, ErrConflict)
	forged := f.pay(keys[1], to, 10, 20, 10_000, 10)
	forged.Signature[0] ^= 1
	expect(t, p.Add(forged, now), validation.Invalid, identity.ErrSignature)
	expect(t, p.Add(f.pay(keys[1], to, 10, 1, 10_000, 10), now), validation.Invalid, transaction.ErrValidity)
	expect(t, p.Add(f.pay(keys[1], to, now+protocol.MaxFutureTimestamp+1, 20, 10_000, 10), now), validation.Invalid, transaction.ErrTimestamp)
	expect(t, p.Add(f.withdraw(state.Address{7}, 0, 20, 10_000), now), validation.Valid, nil)
	batch := must(transaction.NewBatchTransfer(20, 20, keys[1].PublicKey(), []transaction.Recipient{{RecipientAddress: to, Amount: units(10_000)}, {RecipientAddress: state.Address{6}, Amount: units(20_000)}}, units(3)))
	f.sign(batch, keys[1])
	expect(t, p.Add(batch, now), validation.Valid, nil)
	if e := p.entries[f.hash(batch)]; e.cost.Int64() != 30_003 || p.PendingFunding(e.id) || len(p.entries) != 4 {
		t.Fatal("batch cost or membership")
	}
	checkPool(t, p)
}

func TestReplacementFee(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 20_000)
	p := New(f.v, v, 1<<20)
	add := func(ts uint64, fee int64) validation.Result {
		return p.Add(f.pay(keys[0], state.Address{5}, ts, 20, 10_000, fee), block.MinimumBlockInterval)
	}
	expect(t, add(10, 100), validation.Valid, nil)
	original := p.slots[slot{address: identity.DeriveAddress(keys[0].PublicKey()), timestamp: 10}]
	expect(t, add(10, 109), validation.Invalid, ErrConflict)
	if p.entries[original.id] != original || len(p.entries) != 1 {
		t.Fatal("rejected replacement changed the pool")
	}
	expect(t, add(10, 110), validation.Valid, nil)
	expect(t, add(10, 9999), validation.Valid, nil)
	// The last step to the maximum is always available. The funds cover the
	// payment once, so its previous version must not count.
	expect(t, add(10, transaction.MaximumFee), validation.Valid, nil)
	checkPool(t, p)
	if len(p.entries) != 1 || p.committed[original.address].Int64() != 20_000 {
		t.Fatal("replaced payment still counted")
	}
	steps := 0
	for fee := uint64(transaction.MinimumFee); fee < transaction.MaximumFee; steps++ {
		next := replacementFee(fee)
		if next <= fee {
			t.Fatal("fee did not increase", fee)
		}
		fee = next
	}
	if steps >= 100 || replacementFee(1) != 2 {
		t.Fatal("unbounded replacements", steps)
	}
}

// Raising the fee of a payment must not give its funds to a newer one, nor
// expose it to eviction as a payment that lacks funds.
func TestReplacementKeepsFunding(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 30_000, 2_000_000)
	now := uint64(block.MinimumBlockInterval)
	pay := func(ts uint64, fee int64) *transaction.Transfer {
		return f.pay(keys[0], state.Address{5}, ts, 20, 10_000, fee)
	}
	p := New(f.v, v, 40*transferEntrySize)
	second, third := pay(11, 100), pay(12, 100)
	expect(t, p.Add(pay(10, 100), now), validation.Valid, nil)
	expect(t, p.Add(second, now), validation.Valid, nil)
	expect(t, p.Add(third, now), validation.PendingFunding, state.ErrBalance)
	var raised *transaction.Transfer
	for _, fee := range []int64{1_000, transaction.MaximumFee - 100} {
		raised = pay(10, fee)
		expect(t, p.Add(raised, now), validation.Valid, nil)
		p.Rebase(v, nil, now)
		if p.PendingFunding(f.hash(raised)) || p.PendingFunding(f.hash(second)) || !p.PendingFunding(f.hash(third)) {
			t.Fatal("replacement lost its funds at fee", fee)
		}
		checkPool(t, p)
	}
	// Cheaper funded payments fill the pool and evict only the unfunded one.
	for i := uint64(0); p.pending != 0 || p.used+transferEntrySize <= p.limit; i++ {
		expect(t, p.Add(f.pay(keys[1], state.Address{5}, 10+i, 20, 10_000, 2), now), validation.Valid, nil)
	}
	if p.Raw(f.hash(raised)) == nil || p.Raw(f.hash(second)) == nil || p.Raw(f.hash(third)) != nil {
		t.Fatal("wrong payment evicted")
	}
	checkPool(t, p)
}

func TestSenderFunds(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 30_300)
	p := New(f.v, v, 1<<20)
	var payments []*transaction.Transfer
	for i := range uint64(4) {
		payments = append(payments, f.pay(keys[0], state.Address{5}, 10+i, 20, 10_000, 100))
	}
	for i, tx := range payments {
		status, err := validation.Valid, error(nil)
		if i == 3 {
			status, err = validation.PendingFunding, state.ErrBalance
		}
		expect(t, p.Add(tx, block.MinimumBlockInterval), status, err)
	}
	if !p.PendingFunding(f.hash(payments[3])) || p.PendingFunding(f.hash(payments[0])) {
		t.Fatal("wrong classification")
	}
	checkPool(t, p)
	// Dropping a funded payment releases its cost at the next rebase.
	p.drop(p.entries[f.hash(payments[1])])
	checkPool(t, p)
	p.Rebase(v, nil, block.MinimumBlockInterval)
	if len(p.entries) != 3 || p.pending != 0 {
		t.Fatal("released funds not reassigned")
	}
	checkPool(t, p)
}

// One account with no funds, or with funds for a single payment, must not
// displace funded payments even when it always offers the maximum fee.
func TestPendingFlood(t *testing.T) {
	for _, balance := range []int64{0, transaction.MaximumFee + transaction.MinimumPayment} {
		f := setup()
		values := []int64{20_000, 20_000, 20_000, 2_000_000}
		if balance != 0 {
			values = append(values, balance)
		}
		v, keys := f.fund(t, values...)
		now := uint64(1000)
		attacker := must(identity.GenerateKey())
		if balance != 0 {
			attacker = keys[4]
		}
		p := New(f.v, v, 40*transferEntrySize)
		var legitimate []state.ID
		for _, key := range keys[:3] {
			tx := f.pay(key, state.Address{5}, 10, 20, 10_000, transaction.MinimumFee)
			expect(t, p.Add(tx, now), validation.Valid, nil)
			legitimate = append(legitimate, f.hash(tx))
		}
		funded := 0
		for i := range uint64(60) {
			if p.Add(f.pay(attacker, state.Address{6}, 10+i, 20, transaction.MinimumPayment, transaction.MaximumFee), now).Status == validation.Valid {
				funded++
			}
		}
		if want := int(min(balance, 1)); funded != want {
			t.Fatal("wrong funded payments", funded, want)
		}
		checkPool(t, p)
		// Fill the pool with funded payments. They evict every pending entry.
		for i := 0; p.pending != 0 || p.used+transferEntrySize <= p.limit; i++ {
			expect(t, p.Add(f.pay(keys[3], state.Address{5}, 10+uint64(i), 20, transaction.MinimumPayment, 2), now), validation.Valid, nil)
		}
		expect(t, p.Add(f.pay(attacker, state.Address{6}, 90, 20, transaction.MinimumPayment, transaction.MaximumFee), now), validation.ResourceLimit, validation.ErrCapacity)
		for _, id := range legitimate {
			if p.entries[id] == nil {
				t.Fatal("funded payment evicted")
			}
		}
		checkPool(t, p)
	}
}

func TestFailedAdmissionKeepsTotals(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 100_000, 100_000)
	now := uint64(1000)
	p := New(f.v, v, 2*transferEntrySize)
	for i := range uint64(2) {
		expect(t, p.Add(f.pay(keys[0], state.Address{5}, 10+i, 20, 10_000, 50), now), validation.Valid, nil)
	}
	expect(t, p.Add(f.pay(keys[1], state.Address{5}, 10, 20, 10_000, 50), now), validation.ResourceLimit, validation.ErrCapacity)
	checkPool(t, p)
	expect(t, p.Add(f.pay(keys[1], state.Address{5}, 10, 20, 10_000, 51), now), validation.Valid, nil)
	checkPool(t, p)
	if len(p.entries) != 2 || p.committed[identity.DeriveAddress(keys[0].PublicKey())].Int64() != 10_050 {
		t.Fatal("evicted payment still counted")
	}
}

func TestRebaseMatchesNewPool(t *testing.T) {
	f := setup()
	parent, keys := f.fund(t, 30_000, 50_000)
	now := uint64(1000)
	poor := must(identity.GenerateKey())
	first := f.pay(keys[0], identity.DeriveAddress(poor.PublicKey()), 10, 20, 15_000, 1)
	txs := []transaction.Transaction{
		first,
		f.pay(keys[0], state.Address{5}, 11, 20, 10_000, 100),
		f.pay(keys[0], state.Address{5}, 12, 20, 10_000, 200),
		f.pay(keys[1], state.Address{5}, 10, 2, 10_000, 300),
		f.pay(keys[1], state.Address{5}, 11, 20, 10_000, 1),
		f.pay(poor, state.Address{5}, 10, 20, 10_000, 1),
		f.pay(poor, state.Address{5}, 11, 20, 10_000, 2),
		f.withdraw(state.Address{7}, 0, 20, 10_000),
	}
	p := New(f.v, parent, 1<<20)
	for _, tx := range txs {
		p.Add(tx, now)
	}
	child := f.next(t, parent, first)
	for _, v := range []*state.View{child, parent, f.next(t, parent), child, parent} {
		// Admit the surviving entries in arrival order.
		survivors := make([]*entry, 0, len(p.entries))
		for _, e := range p.entries {
			survivors = append(survivors, e)
		}
		slices.SortFunc(survivors, func(a, b *entry) int { return int(a.order) - int(b.order) })
		ref := New(f.v, v, 1<<20)
		for _, e := range survivors {
			ref.Add(must(transaction.Unmarshal(e.raw)), now)
		}
		p.Rebase(v, nil, now)
		checkPool(t, p)
		checkPool(t, ref)
		if len(p.entries) != len(ref.entries) || p.used != ref.used || p.pending != ref.pending {
			t.Fatal("accounting differs from a new pool")
		}
		for id, e := range p.entries {
			if ref.entries[id] == nil || ref.entries[id].pending != e.pending {
				t.Fatal("membership or funding differs from a new pool")
			}
		}
		a, _, err := p.Snapshot(v.Tip())
		b, _, refErr := ref.Snapshot(v.Tip())
		if err != nil || refErr != nil || len(a) != len(b) {
			t.Fatal(err, refErr)
		}
		for i := range a {
			if f.hash(a[i]) != f.hash(b[i]) {
				t.Fatal("order differs from a new pool")
			}
		}
	}
	if _, _, err := p.Snapshot(child.Tip()); !errors.Is(err, state.ErrParent) {
		t.Fatal("stale snapshot", err)
	}
	if _, _, err := p.Candidates(child.Tip()); !errors.Is(err, state.ErrParent) {
		t.Fatal("stale candidates", err)
	}
}

// A new tip can spend a genesis reserve or the timestamps of a recipient.
func TestRebaseDropsWithdrawals(t *testing.T) {
	f := setup()
	parent := f.next(t, f.initial)
	now := uint64(1000)
	p := New(f.v, parent, 1<<20)
	repeated := f.withdraw(state.Address{7}, 5, 20, 10_000)
	excessive := f.withdraw(state.Address{8}, 0, 20, monetary.GenesisInitialAmount-10_000)
	later := f.withdraw(state.Address{7}, 6, 20, 10_000)
	remaining := f.withdraw(state.Address{9}, 0, 20, monetary.GenesisInitialAmount-20_000)
	for _, tx := range []transaction.Transaction{repeated, excessive, later, remaining} {
		expect(t, p.Add(tx, now), validation.Valid, nil)
	}
	p.Rebase(f.next(t, parent, f.withdraw(state.Address{7}, 5, 20, 20_000)), nil, now)
	if len(p.entries) != 2 || p.Raw(f.hash(later)) == nil || p.Raw(f.hash(remaining)) == nil {
		t.Fatal("wrong withdrawals kept", len(p.entries))
	}
	checkPool(t, p)
}

// rebaseLock changes the tip between the validation and the confirmation of
// one admission.
type rebaseLock struct {
	p      *Pool
	parent *state.View
	now    uint64
}

func (l rebaseLock) Lock()   { l.p.Rebase(l.parent, nil, l.now) }
func (l rebaseLock) Unlock() {}

// The result always belongs to the tip that is active at confirmation, even if
// the payment was accepted or rejected for the previous one.
func TestAdmissionDuringTipChange(t *testing.T) {
	f := setup()
	parent, keys := f.fund(t, 50_000)
	now := uint64(1000)
	to := state.Address{5}
	poor := must(identity.GenerateKey())
	mined := f.pay(keys[0], identity.DeriveAddress(poor.PublicKey()), 10, 20, 20_000, 1)
	child := f.next(t, parent, mined)
	foreign := setupChain(block.ChainID{2})
	other := foreign.next(t, foreign.initial)
	early := parent.Height() + 1 + transaction.MaxTransactionValidityBlocks
	for _, tc := range []struct {
		name         string
		tx           transaction.Transaction
		before, next *state.View
		status       validation.Status
		err          error
	}{
		{"still valid", f.pay(keys[0], to, 11, 20, 10_000, 1), parent, child, validation.Valid, nil},
		{"included in the new tip", mined, parent, child, validation.Invalid, state.ErrHistory},
		{"funds spent by the new tip", f.pay(keys[0], to, 11, 20, 40_000, 1), parent, child, validation.PendingFunding, state.ErrBalance},
		{"funds received from the new tip", f.pay(poor, to, 11, 20, 10_000, 1), parent, child, validation.Valid, nil},
		{"eligible from the new tip", f.pay(keys[0], to, 11, early, 10_000, 1), parent, child, validation.Valid, nil},
		{"no longer eligible", f.pay(keys[0], to, 11, early, 10_000, 1), child, parent, validation.Invalid, transaction.ErrNotYetEligible},
		{"rejected before for another reason", f.pay(keys[0], to, 10, early, 10_000, 1), parent, child, validation.Invalid, state.ErrHistory},
		{"withdrawal", f.withdraw(state.Address{7}, 0, 20, 10_000), parent, child, validation.Valid, nil},
		{"signed for another chain", f.pay(keys[0], to, 11, 20, 10_000, 1), parent, other, validation.Invalid, identity.ErrSignature},
		{"reserve of another chain", f.withdraw(state.Address{7}, 0, 20, 10_000), parent, other, validation.Invalid, state.ErrReserve},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := New(f.v, tc.before, 1<<20)
			r := p.AddWithLock(tc.tx, now, rebaseLock{p, tc.next, now})
			expect(t, r, tc.status, tc.err)
			want := 0
			if tc.err == nil || tc.status == validation.PendingFunding {
				want = 1
			}
			if len(p.entries) != want || want == 1 && p.PendingFunding(f.hash(tc.tx)) != (tc.status == validation.PendingFunding) {
				t.Fatal("pool differs from the result", len(p.entries))
			}
			checkPool(t, p)
		})
	}
}

func TestCandidatesOldestFirst(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 100_000, 100_000)
	p := New(f.v, v, 1<<20)
	for _, tx := range []*transaction.Transfer{
		f.pay(keys[0], state.Address{5}, 30, 20, 10_000, 9),
		f.pay(keys[1], state.Address{5}, 10, 20, 10_000, 5),
		f.pay(keys[0], state.Address{5}, 10, 20, 10_000, 1),
		f.pay(keys[0], state.Address{5}, 20, 20, 10_000, 7),
	} {
		expect(t, p.Add(tx, block.MinimumBlockInterval), validation.Valid, nil)
	}
	c, _, err := p.Candidates(v.Tip())
	if err != nil {
		t.Fatal(err)
	}
	// Sender 0 waits for the turn of its oldest payment.
	want := []struct {
		key *identity.PrivateKey
		ts  uint64
	}{{keys[1], 10}, {keys[0], 10}, {keys[0], 20}, {keys[0], 30}}
	for _, w := range want {
		tx := must(c.Next(false)).(*transaction.Transfer)
		if tx.SenderPublicKey != w.key.PublicKey() || tx.Timestamp != w.ts {
			t.Fatal("newer payment before an older one", tx.Timestamp, w.ts)
		}
	}
	if tx, err := c.Next(false); tx != nil || err != nil {
		t.Fatal("repeated candidate")
	}
}

// A payment without funds holds back nothing that the sender can pay and gives
// no priority to the older ones, whatever its fee.
func TestCandidatesUnfundedPriority(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 50_000, 100_000)
	p := New(f.v, v, 1<<20)
	for _, x := range []struct {
		key       *identity.PrivateKey
		ts        uint64
		value     int64
		fee       int64
		admission validation.Status
	}{
		{keys[0], 10, 10_000, 1, validation.Valid},
		{keys[0], 20, 1_000_000, 10_000, validation.PendingFunding},
		{keys[0], 30, 10_000, 6, validation.Valid},
		{keys[1], 10, 1_000_000, 2, validation.PendingFunding},
		{keys[1], 20, 10_000, 8, validation.Valid},
	} {
		if r := p.Add(f.pay(x.key, state.Address{5}, x.ts, 20, x.value, x.fee), block.MinimumBlockInterval); r.Status != x.admission {
			t.Fatal(r)
		}
	}
	c, _, err := p.Candidates(v.Tip())
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range []struct {
		key *identity.PrivateKey
		ts  uint64
	}{{keys[1], 20}, {keys[1], 10}, {keys[0], 10}, {keys[0], 20}, {keys[0], 30}} {
		tx := must(c.Next(false)).(*transaction.Transfer)
		if tx.SenderPublicKey != w.key.PublicKey() || tx.Timestamp != w.ts {
			t.Fatal("unexpected order", tx.Timestamp, w.ts)
		}
	}
}

func TestReinsertionWindow(t *testing.T) {
	f := setup()
	const until = transaction.MaxTransactionValidityBlocks + 1
	for _, c := range []struct {
		height, until uint64
		expired       bool
	}{{0, until, false}, {1, 1, true}} {
		v := f.initial
		if c.height == 1 {
			v = f.next(t, v)
		}
		want := func(p *Pool, n uint64) {
			t.Helper()
			s := p.ReinsertionStats()
			expired, premature := uint64(0), n
			if c.expired {
				expired, premature = n, 0
			}
			if s.Expired != expired || s.Premature != premature || s.Discarded != n || s.Waiting != 0 || s.WaitingBytes != 0 {
				t.Fatal("wrong classification", c, s)
			}
		}
		tx := f.withdraw(state.Address{7}, 0, c.until, 10_000)
		p := New(f.v, v, 1<<20)
		e := newEntry(f.hash(tx), tx, must(transaction.Marshal(tx)), 1)
		p.Reinsert(tx, 0)
		want(p, 1)
		clock := time.Unix(100, 0)
		p.enqueueRetry(e, clock)
		p.retryReinsertions(0, clock.Add(time.Second))
		want(p, 2)
		p.enqueueRetry(e, clock)
		p.Rebase(v, nil, 0)
		want(p, 3)
	}
}

func TestReinsertAfterCapacity(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 100_000, 100_000)
	now := uint64(1000)
	p := New(f.v, v, transferEntrySize)
	first := f.pay(keys[0], state.Address{5}, 10, 20, 10_000, 50)
	second := f.pay(keys[1], state.Address{5}, 10, 20, 10_000, 50)
	p.Reinsert(first, now)
	p.Reinsert(second, now)
	p.Reinsert(second, now)
	if s := p.ReinsertionStats(); s.Accepted != 1 || s.Capacity != 1 || s.Waiting != 1 || s.Coalesced != 1 {
		t.Fatal("capacity failure not retained", s)
	}
	p.drop(p.entries[f.hash(first)])
	p.revision++
	p.RetryReinsertions(now)
	if s := p.ReinsertionStats(); s.Recovered != 1 || s.Waiting != 0 || p.Raw(f.hash(second)) == nil {
		t.Fatal("payment not recovered", s)
	}
	checkPool(t, p)
}

func TestNetworkCopies(t *testing.T) {
	p := New(nil, nil, 1<<20)
	if len(p.MatchBatch(nil)) != 0 {
		t.Fatal("empty batch")
	}
	create := func(id byte, short p2p.Short) *entry {
		e := cacheEntry(uint64(id), uint64(id))
		e.shortID, e.raw = short, []byte{id, id}
		return e
	}
	unique, ambiguous, missing := p2p.Short{1}, p2p.Short{2}, p2p.Short{3}
	a, b, c := create(1, unique), create(2, ambiguous), create(3, ambiguous)
	for _, e := range []*entry{a, b, c} {
		if !p.insert(e, nil) {
			t.Fatal("insert")
		}
	}
	keys := []p2p.Short{unique, ambiguous, missing, unique}
	got := p.MatchBatch(keys)
	if len(got) != 4 || !bytes.Equal(got[0], a.raw) || got[1] != nil || got[2] != nil || !bytes.Equal(got[3], a.raw) {
		t.Fatal("batch positions", got)
	}
	raw := p.Raw(a.id)
	got[0][0], raw[1] = 99, 99
	if !bytes.Equal(got[3], []byte{1, 1}) || !bytes.Equal(p.Raw(a.id), []byte{1, 1}) || !bytes.Equal(p.MatchBatch(keys)[0], []byte{1, 1}) || p.Raw(state.ID{200}) != nil {
		t.Fatal("shared bytes")
	}
	p.drop(c)
	if got = p.MatchBatch(keys); !bytes.Equal(got[1], b.raw) || got[2] != nil {
		t.Fatal("collision not resolved")
	}
}

func TestConcurrentPool(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 200_000, 200_000, 200_000)
	now := uint64(1000)
	mined := f.pay(keys[0], state.Address{5}, 10, 20, 10_000, 50)
	child := f.next(t, v, mined)
	p := New(f.v, v, 12*transferEntrySize)
	var writers, readers sync.WaitGroup
	for i, key := range keys {
		var txs []*transaction.Transfer
		for j := range uint64(12) {
			txs = append(txs, f.pay(key, state.Address{5}, 10+j, 20, 10_000, int64(50+(i+int(j))%7)))
		}
		writers.Go(func() {
			for _, tx := range txs {
				p.Add(tx, now)
			}
		})
	}
	writers.Go(func() {
		for i := range 40 {
			next := child
			if i%2 != 0 {
				next = v
			}
			p.Rebase(next, nil, now)
			p.Reinsert(mined, now)
			p.RetryReinsertions(now)
		}
	})
	done := make(chan struct{})
	for range 2 {
		readers.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				p.Page(nil)
				for _, view := range []*state.View{v, child} {
					if _, _, err := p.Snapshot(view.Tip()); err != nil && !errors.Is(err, state.ErrParent) {
						t.Error(err)
					}
					c, _, err := p.Candidates(view.Tip())
					if errors.Is(err, state.ErrParent) {
						continue
					}
					last := map[identity.PublicKey]uint64{}
					for {
						tx, err := c.Next(false)
						if err != nil {
							t.Error(err)
						}
						if tx == nil {
							break
						}
						x := tx.(*transaction.Transfer)
						if x.Timestamp <= last[x.SenderPublicKey] {
							t.Error("candidate order")
						}
						last[x.SenderPublicKey] = x.Timestamp
					}
				}
			}
		})
	}
	writers.Wait()
	close(done)
	readers.Wait()
	p.Rebase(v, nil, now)
	checkPool(t, p)
}
