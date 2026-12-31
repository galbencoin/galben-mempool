package mempool

import (
	"bytes"
	"container/list"
	"errors"
	"time"

	"galben.org/node/internal/state"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// Limits of the retry queue and entries examined in each call.
const (
	maxRetryEntries = 4096
	maxRetryBytes   = 16 << 20
	retryBatch      = 64
)

// Attempts includes retries. Queued counts one admission per ID while it
// remains outstanding. A later detachment after resolution starts a new cycle.
// Discarded includes overflow, expiry and permanent validation failures.
// Premature counts inclusion windows that start after the next height.
type ReinsertionStats struct {
	Accepted, Duplicates, Expired, Premature, Conflicts, PendingFunding, Capacity, Unexpected uint64
	Attempts, Retries, Queued, Coalesced, Recovered, Discarded, Overflow                      uint64
	Waiting, WaitingBytes                                                                     uint64
}

// admitted reports whether the transaction ended up in the pool.
func admitted(r validation.Result) bool {
	return r.Status == validation.Valid || r.Status == validation.PendingFunding || r.Status == validation.Duplicate
}

// Errors from both ends of the inclusion window match ErrValidity.
func (p *Pool) outsideWindow(until uint64) {
	if p.parent.Height() >= until {
		p.reinsertion.Expired++
	} else {
		p.reinsertion.Premature++
	}
}

// validUntil returns the expiry height of an individual transaction.
func validUntil(tx transaction.Transaction) uint64 {
	switch x := tx.(type) {
	case *transaction.Transfer:
		return x.ValidUntilHeight
	case *transaction.BatchTransfer:
		return x.ValidUntilHeight
	case *transaction.GenesisWithdrawal:
		return x.ValidUntilHeight
	}
	return 0
}

// record adds one reinsertion attempt to the statistics.
func (p *Pool) record(r validation.Result, until uint64) {
	s := &p.reinsertion
	s.Attempts++
	switch r.Status {
	case validation.Valid:
		s.Accepted++
	case validation.Duplicate:
		s.Duplicates++
	case validation.PendingFunding:
		s.PendingFunding++
	case validation.ResourceLimit:
		s.Capacity++
	default:
		s.Discarded++
		switch {
		case errors.Is(r.Err, transaction.ErrValidity):
			p.outsideWindow(until)
		case errors.Is(r.Err, state.ErrHistory) || errors.Is(r.Err, state.ErrReserve) || errors.Is(r.Err, ErrConflict):
			s.Conflicts++
		default:
			s.Unexpected++
		}
	}
}

// ReinsertionStats returns the accumulated counters.
func (p *Pool) ReinsertionStats() ReinsertionStats {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.reinsertion
}

// retryEntry is a detached transaction that waits for space in the pool.
type retryEntry struct {
	id              state.ID
	raw             []byte
	until, revision uint64
	next            time.Time
	delay           time.Duration
}

// deferRetry schedules the next attempt. The delay doubles from one second to
// one minute.
func (r *retryEntry) deferRetry(revision uint64, clock time.Time) {
	r.revision = revision
	r.delay = min(time.Minute, max(time.Second, 2*r.delay))
	r.next = clock.Add(r.delay)
}

// This volatile queue is separate from admitted entries. Charge the same
// overhead as the pool and reject the newest overflow without evicting work.
func (p *Pool) enqueueRetry(e *entry, clock time.Time) {
	s := &p.reinsertion
	limit := min(p.limit, maxRetryBytes)
	if p.retries.Len() >= maxRetryEntries || s.WaitingBytes >= limit || e.size() > limit-s.WaitingBytes {
		s.Overflow++
		s.Discarded++
		return
	}
	if p.waiting == nil {
		p.waiting = make(map[state.ID]*list.Element)
	}
	r := &retryEntry{id: e.id, raw: bytes.Clone(e.raw), until: e.until}
	r.deferRetry(p.revision, clock)
	p.waiting[e.id] = p.retries.PushBack(r)
	s.Queued++
	s.Waiting++
	s.WaitingBytes += e.size()
}

// removeRetry removes a transaction from the queue and releases its bytes.
func (p *Pool) removeRetry(item *list.Element) {
	r := p.retries.Remove(item).(*retryEntry)
	delete(p.waiting, r.id)
	p.reinsertion.Waiting--
	p.reinsertion.WaitingBytes -= entrySize(r.raw)
}

// A pool revision (including a new tip) wakes blocked entries immediately.
// Otherwise retry on a monotonic clock, independent of the protocol clock.
func (p *Pool) RetryReinsertions(now uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.retryReinsertions(now, time.Now())
}

// retryReinsertions examines one batch and moves each entry to the back, so
// that all of them get their turn.
func (p *Pool) retryReinsertions(now uint64, clock time.Time) {
	before := p.reinsertion
	defer func() {
		if tried := p.reinsertion.Retries - before.Retries; tried != 0 {
			p.log().Debug("[mempool] Detached transactions retried", "tried", tried, "recovered", p.reinsertion.Recovered-before.Recovered, "waiting", p.reinsertion.Waiting)
		}
	}()
	for range min(retryBatch, p.retries.Len()) {
		item := p.retries.Front()
		r := item.Value.(*retryEntry)
		p.retries.MoveToBack(item)
		if r.revision == p.revision && clock.Before(r.next) {
			continue
		}
		tx, err := transaction.Unmarshal(r.raw)
		result := validation.Result{Err: err}
		if err == nil {
			result = p.admit(r.id, tx, now, false)
		}
		p.reinsertion.Retries++
		p.record(result, r.until)
		if result.Status == validation.ResourceLimit {
			r.deferRetry(p.revision, clock)
			continue
		}
		if admitted(result) {
			p.reinsertion.Recovered++
		}
		p.removeRetry(item)
	}
}
