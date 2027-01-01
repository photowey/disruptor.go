# Development

## Local checks

The library targets Go 1.26.4. Use Go 1.27 or newer for the separate `tools`
module, which pins `golayout`. Install Git, Bash, Make and golangci-lint
v2.15.0. The manual uses uv with Python 3.12.

```sh
make setup
make check-license-headers
make format
make check
make docs-build
```

`make format` rewrites owned Go files. Use `make check-format` for a read-only
check. `codequality/HEADER` is the source for `make license-headers`.
`make check` verifies the modules, notices and layout, then runs vet, coverage,
shuffled race tests, lint and the [benchmark smoke test](benchmarks.md).
`make ci` is an alias. `make compatibility` checks the library with the
selected Go compiler outside a workspace.

## Work across both modules

From a parent directory containing both checkouts, create a local workspace.
Use `go work use` instead if a workspace already exists.

```sh
go work init ./disruptor.go ./pool.go
go test -race -shuffle=on -count=1 ./disruptor.go/... ./pool.go/...
go vet ./disruptor.go/... ./pool.go/...
```

Keep local paths in the workspace. Run `GOWORK=off make check` inside each
checkout to verify standalone resolution. In particular, Disruptor selects
the published Pool version from its own `go.mod` in that mode.

## Package changes

Keep public contracts under `pkg/` and implementation details under `internal/`.
Document ownership, cancellation and callbacks in English Go comments. Pair
`doc.go` with an executable `example_test.go`. Test the affected boundary,
including errors, before running the repository checks. Maintain English and
Simplified Chinese pages together under `docs/design/docs`.
