// Quotas, eviction order, retry queue and ordered views.

package mempool

import (
	"bytes"
	"encoding/binary"
	"math/big"
	"slices"
	"sort"
	"testing"
	"time"

	"galben.org/node/internal/config"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/state"
	"galben.org/node/internal/validation"
)

// pendingPool returns the smallest pool whose pending quota is the given size.
func pendingPool(quota uint64) uint64 {
	return (quota*100 + config.PendingFundingPercent - 1) / config.PendingFundingPercent
}

func TestPendingLimit(t *testing.T) {
	for _, limit := range []uint64{1, 99, 100, 101, 10000, 1 << 20, 256 << 20, 1<<63 - 1} {
		want := new(big.Int).SetUint64(limit)
		want.Mul(want, big.NewInt(config.PendingFundingPercent)).Quo(want, big.NewInt(100))
		if p := New(nil, nil, limit); p.pendingLimit() != want.Uint64() {
			t.Fatal("rounded quota", limit, p.pendingLimit(), want)
		}
	}
}

func TestQuotaEvictionAndOrder(t *testing.T) {
	// Fill the pending quota before testing eviction.
	p := New(nil, nil, pendingPool(1000))
	add := func(id byte, fee uint64, pending, withdrawal bool) *entry {
		return &entry{slot: slot{address: state.Address{id}, withdrawal: withdrawal}, id: state.ID{id}, raw: make([]byte, 116), fee: fee, order: uint64(id), pending: pending}
	}
	for i := byte(1); i <= 2; i++ {
		if !p.insert(add(i, 3, true, false), nil) {
			t.Fatal(i)
		}
	}
	if p.insert(add(3, 3, true, false), nil) || p.pending != 1000 {
		t.Fatal("pending quota or arrival order")
	}
	if !p.insert(add(4, 4, true, false), nil) || p.entries[state.ID{2}] != nil {
		t.Fatal("fee priority")
	}
	p.limit = max(p.limit, 10000)
	id := byte(5)
	for ; p.withdrawals+500 <= p.limit/10; id++ {
		if !p.insert(add(id, 0, false, true), nil) {
			t.Fatal(id)
		}
	}
	count, withdrawals := len(p.entries), p.withdrawals
	if p.insert(add(id, 0, false, true), nil) || p.pending != 1000 || p.withdrawals != withdrawals {
		t.Fatal("independent withdrawal quota")
	}
	original := p.entries[state.ID{4}]
	large := add(id+1, 5, true, false)
	large.raw = make([]byte, p.limit+1)
	if p.insert(large, original) || p.entries[original.id] != original || len(p.entries) != count {
		t.Fatal("failed replacement changed pool")
	}
}

func TestShortCollision(t *testing.T) {
	p := New(nil, nil, 10000)
	a := &entry{id: state.ID{1}, raw: []byte{1}, fee: 1, cost: new(big.Int)}
	b := &entry{id: state.ID{2}, raw: []byte{2}, fee: 2, slot: slot{timestamp: 1}, cost: new(big.Int)}
	if !p.insert(a, nil) || !p.insert(b, nil) || p.MatchBatch([]p2p.Short{a.shortID})[0] != nil {
		t.Fatal("ambiguous match")
	}
	c := &entry{id: state.ID{3}, raw: []byte{3}, fee: 3, shortID: [8]byte{1}, slot: b.slot, cost: new(big.Int)}
	if !p.insert(c, b) || len(p.MatchBatch([]p2p.Short{a.shortID})[0]) != 1 || p.pageIDs != nil {
		t.Fatal("collision removal or eager page sort")
	}
}

func BenchmarkShortMatch(b *testing.B) {
	p := New(nil, nil, 1<<30)
	for i := range 10000 {
		id := state.ID{byte(i), byte(i >> 8)}
		p.insert(&entry{id: id, shortID: [8]byte{byte(i), byte(i >> 8)}, raw: []byte{1}, slot: slot{timestamp: uint64(i)}, cost: new(big.Int)}, nil)
	}
	keys := []p2p.Short{{2}}
	for b.Loop() {
		p.MatchBatch(keys)
	}
}

func TestEvictionRollback(t *testing.T) {
	p := New(nil, nil, pendingPool(2000))
	makeEntry := func(id byte, fee uint64, size int) *entry {
		return &entry{id: state.ID{id}, slot: slot{timestamp: uint64(id)}, raw: make([]byte, size-384), fee: fee, order: uint64(id), pending: true}
	}
	for i := byte(1); i <= 4; i++ {
		if !p.insert(makeEntry(i, uint64(i), 500), nil) {
			t.Fatal(i)
		}
	}
	page := p.Page(nil)
	priority := slices.Clone(p.sorted())
	stats := p.cache
	old := p.entries[state.ID{2}]
	if p.insert(makeEntry(5, 3, 1500), old) {
		t.Fatal("evicted a higher priority entry")
	}
	if !slices.Equal(page, p.Page(nil)) || !slices.Equal(priority, p.sorted()) || stats != p.cache || p.pending != 2000 || p.used != 2000 {
		t.Fatal("failed replacement changed caches or quotas")
	}
	for _, kind := range []int{allEntries, pendingEntries} {
		h := &p.eviction[kind]
		if h.Len() != 4 || h.items[0].fee != 1 {
			t.Fatal("rollback lost entries")
		}
		for i, e := range h.items {
			if e.positions[kind] != i || p.entries[e.id] != e {
				t.Fatal("stale position")
			}
		}
	}
	if !p.insert(makeEntry(6, 5, 1500), old) || len(p.entries) != 2 || p.entries[state.ID{4}] == nil || p.used != 2000 || p.pending != 2000 {
		t.Fatal("multi-entry replacement")
	}
}

func TestRetryQueueBounds(t *testing.T) {
	clock := time.Unix(100, 0)
	p := New(nil, nil, 500)
	e := &entry{id: state.ID{1}, raw: make([]byte, 116), until: 20}
	p.enqueueRetry(e, clock)
	e.raw[0] = 99
	p.enqueueRetry(&entry{id: state.ID{2}, raw: make([]byte, 116)}, clock)
	r := p.retries.Front().Value.(*retryEntry)
	if r.raw[0] != 0 || r.id != e.id || p.reinsertion.WaitingBytes != 500 || p.reinsertion.Overflow != 1 || p.reinsertion.Discarded != 1 {
		t.Fatal("ownership or overflow", p.reinsertion)
	}
	p.retryReinsertions(0, clock)
	if p.reinsertion.Attempts != 0 {
		t.Fatal("ignored initial delay")
	}
	p.removeRetry(p.retries.Front())
	if p.reinsertion.WaitingBytes != 0 || len(p.waiting) != 0 || p.retries.Len() != 0 {
		t.Fatal("leaked retry")
	}
	p = New(nil, nil, maxRetryBytes)
	for i := range maxRetryEntries + 1 {
		p.enqueueRetry(&entry{id: state.ID{byte(i), byte(i >> 8)}, raw: []byte{1}}, clock)
	}
	if p.retries.Len() != maxRetryEntries || p.reinsertion.Overflow != 1 {
		t.Fatal("entry limit", p.reinsertion)
	}
	// Malformed test frames terminate before validation and consume one turn.
	p.retryReinsertions(0, clock.Add(time.Second))
	if p.reinsertion.Retries != retryBatch || p.retries.Len() != maxRetryEntries-retryBatch {
		t.Fatal("unbounded retry cycle", p.reinsertion)
	}
}

func TestRetryDelayAndRevision(t *testing.T) {
	clock := time.Unix(100, 0)
	p := New(nil, nil, 1000)
	p.enqueueRetry(&entry{id: state.ID{1}, raw: []byte{1}}, clock)
	r := p.retries.Front().Value.(*retryEntry)
	for _, seconds := range []time.Duration{1, 2, 4, 8, 16, 32, 60, 60} {
		if !r.next.Equal(clock.Add(seconds * time.Second)) {
			t.Fatal("retry delay", r.delay)
		}
		p.retryReinsertions(0, r.next.Add(-time.Nanosecond))
		if p.reinsertion.Attempts != 0 {
			t.Fatal("early retry")
		}
		clock = r.next
		r.deferRetry(p.revision, clock)
	}
	p.revision++
	p.retryReinsertions(0, clock)
	if p.reinsertion.Retries != 1 || p.reinsertion.WaitingBytes != 0 {
		t.Fatal("revision did not wake retry")
	}
}

func TestConfirmationPreservesArrival(t *testing.T) {
	p := New(nil, setup().initial, 1000)
	p.order = 3
	for _, n := range []byte{3, 2, 1} {
		e := &entry{id: state.ID{n}, slot: slot{timestamp: uint64(n)}, fee: 5, order: uint64(n), raw: make([]byte, 116), cost: new(big.Int)}
		if r := p.confirm(e, validation.Result{Status: validation.Valid}, false); r.Status != validation.Valid {
			t.Fatal(r)
		}
	}
	a := p.sorted()
	if len(a) != 2 || a[0].order != 1 || a[1].order != 2 || p.order != 3 || p.used != 1000 || p.pending != 0 {
		t.Fatal("completion order changed equal-fee priority or accounting")
	}
	if p.entries[state.ID{3}] != nil || len(p.slots) != 2 || p.eviction[allEntries].Len() != 2 {
		t.Fatal("stale eviction or slot index")
	}
}

func cacheEntry(id, order uint64) *entry {
	e := &entry{slot: slot{timestamp: id}, order: order, fee: order % 11, raw: []byte{byte(order)}, cost: new(big.Int)}
	binary.BigEndian.PutUint64(e.id[:8], id)
	binary.BigEndian.PutUint64(e.shortID[:], id)
	return e
}

func checkOrderedViews(t *testing.T, p *Pool) {
	t.Helper()
	var ids []state.ID
	var entries []*entry
	var used, pending, withdrawals uint64
	for id, e := range p.entries {
		ids = append(ids, id)
		entries = append(entries, e)
		used += e.size()
		if e.pending {
			pending += e.size()
		}
		if e.withdrawal {
			withdrawals += e.size()
		}
		if p.slots[e.slot] != e || !bytes.Equal(p.MatchBatch([]p2p.Short{e.shortID})[0], e.raw) {
			t.Fatal("stale slot or short ID")
		}
	}
	if used != p.used || pending != p.pending || withdrawals != p.withdrawals {
		t.Fatal("quota accounting")
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].fee != entries[j].fee {
			return entries[i].fee > entries[j].fee
		}
		return entries[i].order < entries[j].order
	})
	var got []state.ID
	var cursor []byte
	for {
		page := p.Page(cursor)
		if len(page) == 0 {
			break
		}
		if len(page) > p2p.MaxMempoolIDsPerMessage || len(got)+len(page) > len(ids) {
			t.Fatal("oversized or repeated page")
		}
		got = append(got, page...)
		cursor = got[len(got)-1][:]
	}
	if !slices.Equal(got, ids) || !slices.Equal(p.sorted(), entries) {
		t.Fatal("cached lists differ from independent sorts")
	}
	for kind := range p.eviction {
		h := &p.eviction[kind]
		for i, e := range h.items {
			if e.positions[kind] != i || p.entries[e.id] != e || i > 0 && h.Less(i, (i-1)/2) {
				t.Fatal("stale eviction index", kind, i)
			}
		}
	}
}

func TestIndependentOrderedViews(t *testing.T) {
	p := New(nil, nil, 1<<30)
	n := int(p2p.MaxMempoolIDsPerMessage) + 17
	for i := range n {
		if !p.insert(cacheEntry(uint64(n-i), uint64(i+1)), nil) {
			t.Fatal("initial admission")
		}
	}
	checkOrderedViews(t, p)
	before := p.cache
	first := p.Page(nil)
	saved := slices.Clone(first)
	candidates := &Candidates{entries: p.sorted()}
	original := slices.Clone(candidates.entries)
	for i := range 80 {
		e := p.slots[slot{timestamp: uint64(i%n + 1)}]
		e.pending = !e.pending
		p.fundingChanged(e)
	}
	checkOrderedViews(t, p)
	before.FundingChanges += 80
	if p.cache != before {
		t.Fatal("funding changed an ordered view")
	}
	for i := range 60 {
		id := uint64(i%n + 1)
		old := p.slots[slot{timestamp: id}]
		e := cacheEntry(id, uint64(n+i+1))
		if i%3 == 0 {
			e = cacheEntry(uint64(n+i+1), uint64(n+i+1))
			e.slot = old.slot
		}
		if i%2 == 0 {
			p.drop(old)
			old = nil
		}
		if !p.insert(e, old) {
			t.Fatal("replacement failed")
		}
		if i%2 == 0 {
			p.Page(nil)
		}
		if i%5 == 0 {
			p.sorted()
		}
		if i%11 == 0 {
			checkOrderedViews(t, p)
		}
	}
	checkOrderedViews(t, p)
	if !slices.Equal(candidates.entries, original) || !slices.Equal(first, saved) {
		t.Fatal("previously returned page or candidate list changed")
	}
	after := p.cache
	if after.PageBuilds != 1 || after.PriorityBuilds != 1 || after.PageUpdates == 0 || after.PriorityUpdates == 0 {
		t.Fatal("unexpected rebuilds", after)
	}
}

func TestOrderedViewBurst(t *testing.T) {
	p := New(nil, nil, 1<<30)
	checkOrderedViews(t, p)
	for i := range 100 {
		p.insert(cacheEntry(uint64(i), uint64(i+1)), nil)
	}
	if p.priority != nil || p.pageIDs != nil || len(p.pageChanges)+len(p.priorityChanges) != 0 {
		t.Fatal("unbounded edits")
	}
	checkOrderedViews(t, p)
	for i := range 20 {
		e := p.slots[slot{timestamp: uint64(i)}]
		p.drop(e)
		if i%3 == 0 {
			p.insert(cacheEntry(uint64(i), uint64(i+101)), nil)
		}
	}
	checkOrderedViews(t, p)
}

func BenchmarkOrderedViews(b *testing.B) {
	const count = 4096
	for _, mode := range []string{"cold-writes", "warm-writes", "pages", "priority", "both", "full-sort"} {
		b.Run(mode, func(b *testing.B) {
			p := New(nil, nil, 1<<30)
			for i := range count {
				p.insert(cacheEntry(uint64(i), uint64(i+1)), nil)
			}
			if mode != "cold-writes" {
				p.index()
				p.sorted()
			}
			start := p.cache
			order := uint64(count)
			b.ReportAllocs()
			for b.Loop() {
				order++
				id := order % count
				old := p.slots[slot{timestamp: id}]
				if mode == "full-sort" {
					p.pageIDs, p.priority = nil, nil
				}
				e := cacheEntry(order, order)
				e.slot = old.slot
				if !p.insert(e, old) {
					b.Fatal("replacement failed")
				}
				if mode == "warm-writes" && order%128 == 0 {
					// Drain the journals outside the write timing interval.
					b.StopTimer()
					p.index()
					p.sorted()
					b.StartTimer()
				}
				if mode == "pages" || mode == "both" || mode == "full-sort" {
					p.Page(nil)
				}
				if mode == "priority" || mode == "both" || mode == "full-sort" {
					p.sorted()
				}
			}
			end := p.cache
			b.ReportMetric(float64(end.PageBuilds-start.PageBuilds)/float64(b.N), "page-sorts/op")
			b.ReportMetric(float64(end.PriorityBuilds-start.PriorityBuilds)/float64(b.N), "priority-sorts/op")
			b.ReportMetric(float64(end.PageUpdates-start.PageUpdates)/float64(b.N), "page-updates/op")
			b.ReportMetric(float64(end.PriorityUpdates-start.PriorityUpdates)/float64(b.N), "priority-updates/op")
		})
	}
}
