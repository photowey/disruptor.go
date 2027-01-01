# Disruptor.go

Disruptor.go passes events through a preallocated ring. Producers claim sequences and fill slots. Consumer progress controls reuse. Dependencies can be fixed or selected separately for each event.

Requires **Go 1.26.4 or later**. Runtime graph executors implement `github.com/photowey/pool.go/pkg/pool.Executor`.

[Quick start](quick-start.md){ .md-button .md-button--primary }
[Architecture](architecture.md){ .md-button }

```mermaid
flowchart TD
    P["Producers"] -->|"Claim · write · publish"| R["Preallocated ring"]
    R --> B["Sequence barrier"]
    B --> A["Independent handlers"]
    B --> G["Static dependencies"]
    B --> S["Runtime scheduler"]
    S --> E["Inline or executor"]
    A & G & S --> C["Consumer progress"]
    C -. "Limits slot reuse" .-> R
```

## Find a contract

| Contract | Public packages | Behavior |
| --- | --- | --- |
| [Publication and backpressure](contracts/publication.md) | `pkg/ringbuffer` · `pkg/sequence` · `pkg/wait` | Claims, batches, barriers and slot reuse |
| [Processor lifecycle](contracts/processing.md) | `pkg/disruptor` · `pkg/event` · `pkg/processor` · `pkg/metrics` | Fan-out, retry, stopping and waiting |
| [Static graphs](contracts/graphs.md) | `pkg/graph` | Pipelines, joins and leaf progress |
| [Runtime routing](contracts/routing.md) | `pkg/runtimegraph` · `pkg/disruptor` | Route selection, parallel nodes and executor ownership |
| [Variables and expressions](contracts/expressions.md) | `pkg/expression` · `pkg/runtimevars` | Lookup order, types and number adapters |

See [Development](development.md) for local checks and [Benchmarks](benchmarks.md) for completion criteria and units.
