# Architecture and ownership

```mermaid
sequenceDiagram
    participant P as Producer
    participant R as Ring
    participant B as Barrier
    participant H as Handler
    P->>R: Claim sequence n
    P->>R: Write slot and publish n
    B->>R: Read contiguous cursor
    B->>B: Check upstream progress
    B->>H: Deliver borrowed slot
    H-->>R: Processor advances its sequence
    R-->>P: Capacity available for reuse
```

## Where state lives

| Owner | Responsibility | Lifetime |
| --- | --- | --- |
| `pkg/ringbuffer` | Preallocate slots, expose barriers and register gates | One ring |
| `internal/sequencer` | Issue claims, track publication and check wrap bounds | One sequencer per ring |
| `pkg/processor` | Wait, call a handler and publish its progress | One launch |
| `pkg/graph` and `pkg/runtimegraph` | Validate and freeze a description into a plan | One registration |
| `pkg/disruptor` | Own registered processors, graph gates and scheduler shutdown | One application pipeline |

`internal/topology` checks endpoints and reachability for both graph builders.
The builders retain their own public snapshots and error contracts. Static graphs
wire processor barriers once. Runtime graphs reuse a plan and rebuild the set of
active nodes for each sequence.

## Choose an execution model

Use `HandleEventsWith` to give every consumer every event. Use `HandleGraph`
when handlers have fixed prerequisites, and `HandleRuntimeGraph` when selection
depends on event data. A ring can host static and runtime graphs together.
Mixing graph registration and fan-out returns `ErrConsumerModeConflict`.

A slow consumer can hold up every producer that needs its slot. A larger ring
absorbs a longer burst. Persistent lag still reaches the same capacity bound.
Follow [publication](contracts/publication.md) to see how this is enforced.
