# Static dependencies

```mermaid
flowchart LR
    S([START]) --> V["Validate"]
    S --> P["Price"]
    V --> W["Save"]
    P --> W
    W --> E([END])
```

`START` and `END` are virtual terminals. Each real node has a handler and
one processor. In this example, validation and pricing may run concurrently.
For sequence 12, saving waits until both processors reach at least 12. The
save processor is the only leaf, so its progress gates producers.

## Build and inspect

Use `graph.New` and the error-returning `Node` and `Edge` methods for dynamic
input. The `Must` variants panic on invalid definitions. Connect the two
prerequisites with `orders.Join("validate", "price").To("save")`.
A join expands to one edge for each source and target pair.

Names must identify distinct nodes. Each real node must be reachable from
`START` and lead to `END`. Validation rejects cycles. `BuildPlan` freezes a
valid graph. `HandleGraph` builds the plan itself, so pass it an unused graph.
Inspect `Snapshot`, `Mermaid` or `DOT` to describe the topology without
consuming registration.

## Failure and slot lifetime

A node policy takes precedence over `WithGraphExceptionHandler`. A terminal
failure stops peers and leaves the failed sequence unadvanced. A leaf may
exit while an upstream handler still holds a slot. The graph removes all
leaf gates after its final processor exits. See [processor shutdown](processing.md).

```sh
go run ./examples/diamond
go run ./examples/graph_export
go test -run '^ExampleGraph_Join$' ./pkg/graph
```
