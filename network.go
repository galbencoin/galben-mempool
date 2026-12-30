package mempool

import (
	"bytes"
	"galben.org/node/internal/p2p"
	"galben.org/node/internal/state"
	"slices"
	"sort"
)

// Raw returns a copy of the encoded transaction, or nil if it is not in the
// pool.
func (p *Pool) Raw(id state.ID) []byte {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if e := p.entries[id]; e != nil {
		return bytes.Clone(e.raw)
	}
	return nil
}

// PendingFunding reports whether an admitted entry lacks funds.
func (p *Pool) PendingFunding(id state.ID) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	e := p.entries[id]
	return e != nil && e.pending
}

// Pagination is independent of compact block matching.
// index brings the sorted identifier list up to date. The caller holds p.mu.
func (p *Pool) index() {
	if p.pageIDs == nil {
		p.pageIDs = make([]state.ID, 0, len(p.entries))
		for id := range p.entries {
			p.pageIDs = append(p.pageIDs, id)
		}
		sort.Slice(p.pageIDs, func(i, j int) bool { return bytes.Compare(p.pageIDs[i][:], p.pageIDs[j][:]) < 0 })
		p.cache.PageBuilds++
		return
	}
	if len(p.pageChanges) == 0 {
		return
	}
	// Page returns copies. A single add, removal or replacement can reuse
	// this backing array without affecting a caller's page.
	if len(p.pageChanges) <= 2 {
		for _, change := range p.pageChanges {
			id := change.value
			i := sort.Search(len(p.pageIDs), func(i int) bool { return bytes.Compare(p.pageIDs[i][:], id[:]) >= 0 })
			if change.add {
				p.pageIDs = slices.Insert(p.pageIDs, i, id)
			} else {
				p.pageIDs = slices.Delete(p.pageIDs, i, i+1)
			}
		}
	} else {
		p.pageIDs = mergeOrder(p.pageIDs, p.pageChanges, len(p.entries), func(a, b state.ID) bool {
			return bytes.Compare(a[:], b[:]) < 0
		})
	}
	p.pageChanges = p.pageChanges[:0]
	p.cache.PageUpdates++
}

// Page returns the identifiers that follow cursor in byte order, up to the
// limit of one network message. An empty cursor starts from the beginning.
func (p *Pool) Page(cursor []byte) []state.ID {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.index()
	i := sort.Search(len(p.pageIDs), func(i int) bool { return bytes.Compare(p.pageIDs[i][:], cursor) > 0 })
	return append([]state.ID(nil), p.pageIDs[i:min(i+p2p.MaxMempoolIDsPerMessage, len(p.pageIDs))]...)
}

// Match returns the transaction with the given short identifier. It returns
// nil when two entries collide, because the match would be ambiguous.
func (p *Pool) Match(k p2p.Short) []byte {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if bucket := p.short[k]; len(bucket) == 1 {
		return bytes.Clone(bucket[0].raw)
	}
	return nil
}

// MatchBatch resolves several short identifiers under a single lock. The
// result has one position per key, with nil for the missing ones.
func (p *Pool) MatchBatch(keys []p2p.Short) [][]byte {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([][]byte, len(keys))
	for i, k := range keys {
		if bucket := p.short[k]; len(bucket) == 1 {
			out[i] = bytes.Clone(bucket[0].raw)
		}
	}
	return out
}
