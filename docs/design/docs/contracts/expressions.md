# Variables and expressions

```mermaid
flowchart LR
    Q["Variables().Lookup"] --> B["Event bag"]
    B -->|"Missing"| P["Provider"]
    P -->|"Missing"| R["Event resolver"]
```

`request.Runtime.Lookup` reads the local bag. For merged lookup use
`request.Runtime.Variables().Lookup`. A local value shadows the provider
and the event resolver. Deleting it exposes the next matching source.
The scheduler resets the bag for every event. Keep the runtime view within
the callback. Concurrent map access is protected, but competing writes to the
same path still depend on scheduling.

## Select a condition

Use `runtimegraph.WhenCondition` for Go logic or `WhenExpression` for a
compiled expression. For example, `${order.amount} >= 100` selects 125 and
skips 50. Paths use dots between nonempty segments and reject surrounding
whitespace. A provider supplies per-event values. The default resolver reads
the event through reflection.

Logical `&&` and `||` short-circuit and require boolean operands. A final
integer uses zero as false. Final strings follow `strconv.ParseBool`.
Scalar values use the built-in conversion path. A `NumberAdapter` handles
application number types, comparisons and final boolean conversion.
Ordered adapters run in ascending `Order()` with registration order for ties.

```sh
go test -run '^Example' ./pkg/expression ./pkg/runtimevars ./pkg/runtimegraph
go run ./examples/runtime_graph
```
