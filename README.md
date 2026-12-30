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

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The related Galben modules in sibling directories, using the shared Go workspace.

## Testing

Run from this repository directory:

```sh
go test ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
