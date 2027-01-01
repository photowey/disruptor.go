# Runtime routing

```mermaid
flowchart LR
    S([START]) --> R["Classify"]
    R -->|"Large order"| A["Review"]
    R -->|"Always"| B["Record"]
    A --> J["Notify"]
    B --> J
    J --> E([END])
```

One scheduler processes events in sequence order. Within an event it
evaluates all outgoing edges. Each predecessor resolves its edge exactly once.
A join waits for every inbound decision and runs once if any edge selected it.
For a small order, review is skipped and its outgoing edge resolves false.
Recording alone activates notification.

## Choose the executor

| Registration option | Scheduling and shutdown |
| --- | --- |
| Default or one worker | Call handlers inline in deterministic ready order |
| `WithRuntimeGraphWorkers(n)` with `n > 1` | Keep up to `n` tasks in flight. The scheduler owns the fixed pool |
| `WithRuntimeGraphExecutor(exec)` | The caller owns the executor and closes it after `Wait` |

The two explicit options are mutually exclusive. Only handlers run on
workers. Edge decisions, joins and sequence advancement stay on the scheduler.
Use separate fields or synchronization for concurrent side effects.

External submission uses a dedicated goroutine. The scheduler can process a
failure while another `Execute` waits for capacity. A blocking executor must
honor the request context. Each accepted task must call exactly one of `Run`
and `QueuedCancelable.CancelQueued`. On halt the scheduler cancels the event
context and drains pending work before releasing the slot.

## Error decisions

- A node policy handles ordinary handler errors first. Otherwise the graph
  policy decides. `Retry` puts the node back on the ready list.
- Handler and condition panics reach the graph policy as `RuntimeGraphExceptionKindPanic`.
  A continued handler evaluates its outgoing edges. A continued condition
  failure leaves that edge unselected.
- Continuing an executor rejection clears the node retry budget and skips
  its outgoing edges. Other branches can still activate the join.
- If no selected path reaches `END`, the default reports `runtimegraph.ErrNoRoute`.
  Choose `RuntimeNoRouteActionComplete` for intentional filtering.

See [variables and expressions](expressions.md) for condition evaluation.
Run `go run ./examples/runtime_graph_executor` for a caller-owned pool.
