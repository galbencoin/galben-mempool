# galben-mempool

Manages pending Galben transactions before they are included in blocks.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/mempool`).

## Features

- Transaction admission and resource limits
- Candidate selection, eviction and reinsertion
- Pool rebasing and network transaction lookup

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
