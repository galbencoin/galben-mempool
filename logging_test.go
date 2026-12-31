// Messages about the pool must not identify transactions.

package mempool

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"galben.org/node/internal/state"
	"galben.org/node/internal/validation"
)

func TestAdmissionLogging(t *testing.T) {
	f := setup()
	v, keys := f.fund(t, 100_000)
	var logs bytes.Buffer
	p := NewWithLogger(f.v, v, 1<<20, slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	tx := f.pay(keys[0], state.Address{5}, 10, 20, 10_000, 10)
	expect(t, p.Add(tx, 1000), validation.Valid, nil)
	expect(t, p.Add(f.pay(keys[0], state.Address{6}, 10, 20, 10_000, 20), 1000), validation.Invalid, ErrConflict)
	p.Rebase(v, nil, 1000)
	got := logs.String()
	for _, want := range []string{`"[mempool] Transaction admitted"`, `"[mempool] Transaction rejected"`, `"cause":"conflict"`, `"[mempool] Pool moved to a new tip"`} {
		if strings.Count(got, want) != 1 {
			t.Fatal(want, got)
		}
	}
	if strings.Contains(got, fmt.Sprintf("%x", f.hash(tx))) {
		t.Fatal("transaction identified", got)
	}
}
