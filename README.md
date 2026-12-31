# galben-mempool

Manages pending Galben transactions before they are included in blocks.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/mempool`).

## Features

- Transaction admission and resource limits
- Candidate selection, eviction and reinsertion
- Pool rebasing and network transaction lookup

## Policy

The pool is a local policy. It does not affect block validity.

- **Limits.** The configured budget covers the serialized transactions plus a fixed 384 bytes each. It is an accounting limit, not process memory. Within it, transfers waiting for funds can use up to `config.PendingFundingPercent` (10%) and genesis withdrawals up to 10%.
- **Funding.** The funded transfers of one sender must fit together in its balance for the next height. Admission assigns the funds in arrival order and marks the excess as pending funding. `Rebase` repeats the assignment after every tip change, so funds released by an eviction are reused then. A replacement keeps the turn of the payment it replaces.
- **Priority.** Higher fees go first, then earlier arrivals. In `Candidates`, an entry also waits for the older ones of the same sender, so a low fee in an older payment delays the newer ones. Raise the fee of the older payment to advance them. A transfer that the sender can fund does not wait for older ones that it cannot.
- **Eviction.** A transfer waiting for funds can only evict others in the same state. A funded transfer evicts those first, whatever their fee, and then the lowest priority entry. Withdrawals pay no fee and have no reserved space.
- **Replacement.** A new version of a transfer can only change the fee and the signature. The fee must increase by at least 10%, rounded up. The maximum fee always replaces a lower one.
- **Reinsertion.** Transactions from detached blocks that do not fit wait in a separate queue of up to 4,096 entries and 16 MiB, or the pool limit if lower. Other failures are discarded. `Expired` counts closed inclusion windows and `Premature` those that start after the next height.
- **Restart.** The pool and the queue are volatile.

The fee is capped by the protocol. An account that can actually pay for enough transfers at the maximum fee can still fill the pool until they are mined. With the default 256 MiB that takes about 3.5 GLB in fees.

## Flow

```text
AddWithLock(tx) -> private copy -> ValidateTransaction (no lock held)
  -> replacement and funding rules
  -> insert, evicting lower priority entries if needed
  -> Valid, PendingFunding, Duplicate or ResourceLimit

new tip -> Rebase(view, detached, now)
  -> drop expired and replayed entries -> assign funds again -> readmit detached

mining  -> Candidates(tip) -> Next(false) for transfers, Next(true) for withdrawals
network -> Page, Raw and MatchBatch
```

## Ports and adapters

The pool has no interfaces. It receives the validator, the state view and the clock from its owner. `NewWithLogger` also accepts a `*slog.Logger` for the `[mempool]` messages, which never identify a transaction.

| Module | Relation |
| --- | --- |
| `galben-validation` | Injected `Validator`, shared with the rest of the node |
| `galben-state` | Current view, replaced by `Rebase` after each tip change |
| `galben-config`, `galben-p2p` | Share for unfunded transfers, page size and short identifiers |
| `galben-ledger` | Owns the pool. It calls `AddWithLock` with its own lock, so an admission cannot overlap a tip change. |
| `galben-mining` | Reads `Candidates` and the revision |
| `galben-p2p-service` | Uses the pool through the ledger to answer peers and rebuild compact blocks |

## Example

```go
package mempool_test

import (
	"time"

	"galben.org/node/internal/mempool"
	"galben.org/node/internal/state"
	"galben.org/node/internal/transaction"
	"galben.org/node/internal/validation"
)

// admit creates a 64 MiB pool and tries to add one signed transaction.
func admit(view *state.View, tx transaction.Transaction) (validation.Status, error) {
	v, err := validation.New(validation.DefaultLimits())
	if err != nil {
		return validation.Invalid, err
	}
	pool := mempool.New(v, view, 64<<20)
	r := pool.AddWithLock(tx, uint64(time.Now().Unix()), nil)
	return r.Status, r.Err
}
```

`PendingFunding` means that the pool accepted the transaction, but the sender cannot pay for it yet.

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The related Galben modules in sibling directories, using the shared Go workspace.

## Build

This is a library, so `go build` only checks that it compiles. Build it once for each profile:

```sh
go build ./...
go build -tags=testnet ./...
```

## Testing

Run from this repository directory:

```sh
go test ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
