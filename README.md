# Disruptor.go

[English](README.md) | [简体中文](README.zh_CN.md) | [Online manual](https://photowey.github.io/disruptor.go/)

Disruptor.go passes events through a preallocated ring. Producers claim sequences and fill slots. Consumer progress controls reuse. Dependencies can be fixed or selected separately for each event.

Requires **Go 1.26.4 or later**. Runtime graph executors implement `github.com/photowey/pool.go/pkg/pool.Executor`.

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

## Usage

```sh
go get github.com/photowey/disruptor.go/pkg/disruptor
```

Run the [example](examples/basic/main.go) in this checkout, or copy the [quick start](https://photowey.github.io/disruptor.go/quick-start/) into your own module.

```sh
go run ./examples/basic
go test -run '^Example' ./pkg/...
```

## Contracts

| Contract | Public packages | Behavior |
| --- | --- | --- |
| [Publication and backpressure](https://photowey.github.io/disruptor.go/contracts/publication/) | `pkg/ringbuffer` · `pkg/sequence` · `pkg/wait` | Claims, batches, barriers and slot reuse |
| [Processor lifecycle](https://photowey.github.io/disruptor.go/contracts/processing/) | `pkg/disruptor` · `pkg/event` · `pkg/processor` · `pkg/metrics` | Fan-out, retry, stopping and waiting |
| [Static graphs](https://photowey.github.io/disruptor.go/contracts/graphs/) | `pkg/graph` | Pipelines, joins and leaf progress |
| [Runtime routing](https://photowey.github.io/disruptor.go/contracts/routing/) | `pkg/runtimegraph` · `pkg/disruptor` | Route selection, parallel nodes and executor ownership |
| [Variables and expressions](https://photowey.github.io/disruptor.go/contracts/expressions/) | `pkg/expression` · `pkg/runtimevars` | Lookup order, types and number adapters |

## Development

- [Architecture and ownership](https://photowey.github.io/disruptor.go/architecture/)
- [Source checks and local integration](https://photowey.github.io/disruptor.go/development/)
- [Benchmark scenarios and timing](benchmarks/README.md)
- [Manual maintenance](docs/design/README.md)
- [Apache License 2.0](LICENSE)
