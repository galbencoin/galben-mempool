package mempool

import (
	"context"
	"errors"
	"log/slog"

	"galben.org/node/internal/state"
	"galben.org/node/internal/validation"
)

// NewWithLogger creates an empty pool with an optional diagnostic logger.
func NewWithLogger(v *validation.Validator, parent *state.View, limit uint64, logger *slog.Logger) *Pool {
	p := New(v, parent, limit)
	if logger != nil {
		p.logger = logger.With("component", "mempool")
	}
	return p
}

// discard receives the messages of a pool without a logger.
var discard = slog.New(slog.DiscardHandler)

// log returns the logger of the pool. It is never nil.
func (p *Pool) log() *slog.Logger {
	if p.logger == nil {
		return discard
	}
	return p.logger
}

// logAdmission records the decision about one transaction, without identifying
// it because the user of this node could have sent it. It must run without
// p.mu.
func (p *Pool) logAdmission(r validation.Result) {
	log := p.log()
	if !log.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	message := "[mempool] Transaction rejected"
	if admitted(r) {
		message = "[mempool] Transaction admitted"
	}
	count, used, pending, _ := p.Stats()
	log.Debug(message, "status", r.Status.String(), "cause", cause(r.Err), "transactions", count, "used_bytes", used, "pending_bytes", pending, "limit_bytes", p.limit)
}

// cause adds the errors of the pool to the categories of the validation.
func cause(err error) string {
	if errors.Is(err, ErrConflict) {
		return "conflict"
	}
	return validation.Cause(err)
}
