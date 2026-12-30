package mempool

import (
	"container/heap"
	"math/big"
)

// Eviction indexes. An entry always belongs to the first one, and to the
// others only while it is pending or if it is a withdrawal.
const (
	allEntries = iota
	pendingEntries
	withdrawalEntries
	indexCount
)

// Each index exposes the least competitive entry in its quota.
type evictionIndex struct {
	kind  int
	items []*entry
}

// These methods implement heap.Interface. The least competitive entry is at
// the root, and each entry remembers its position so that it can be removed
// directly.
func (h *evictionIndex) Len() int           { return len(h.items) }
func (h *evictionIndex) Less(i, j int) bool { return h.items[j].higher(h.items[i]) }
func (h *evictionIndex) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].positions[h.kind], h.items[j].positions[h.kind] = i, j
}

// Push adds an entry at the end. Use heap.Push instead of calling it.
func (h *evictionIndex) Push(value any) {
	e := value.(*entry)
	e.positions[h.kind] = len(h.items)
	h.items = append(h.items, e)
}

// Pop removes the last entry. Use heap.Pop or heap.Remove instead of calling
// it.
func (h *evictionIndex) Pop() any {
	i := len(h.items) - 1
	e := h.items[i]
	h.items[i] = nil
	h.items = h.items[:i]
	return e
}

// updateIndex adds an entry to one eviction index or removes it.
func (p *Pool) updateIndex(e *entry, kind int, add bool) {
	h := &p.eviction[kind]
	if add {
		h.kind = kind
		heap.Push(h, e)
	} else {
		heap.Remove(h, e.positions[kind])
	}
}

// track adds or removes an entry in every index that applies to it, together
// with the funds committed by its sender.
func (p *Pool) track(e *entry, add bool) {
	p.updateIndex(e, allEntries, add)
	if e.pending {
		p.updateIndex(e, pendingEntries, add)
	} else {
		p.commit(e, add)
	}
	if e.withdrawal {
		p.updateIndex(e, withdrawalEntries, add)
	}
}

// Total the cost of the funded transfers of each sender.
func (p *Pool) commit(e *entry, add bool) {
	if e.withdrawal {
		return
	}
	n := p.committed[e.address]
	if n == nil {
		n = new(big.Int)
		p.committed[e.address] = n
	}
	if add {
		n.Add(n, e.cost)
	} else {
		n.Sub(n, e.cost)
	}
	if n.Sign() == 0 {
		delete(p.committed, e.address)
	}
}

// Funding changes affect the quota and the sender total, never the ID or fee order.
func (p *Pool) fundingChanged(e *entry) {
	p.updateIndex(e, pendingEntries, e.pending)
	p.commit(e, !e.pending)
	if e.pending {
		p.pending += e.size()
	} else {
		p.pending -= e.size()
	}
	p.cache.FundingChanges++
}
