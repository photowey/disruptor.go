# Processor lifecycle

```mermaid
stateDiagram-v2
    [*] --> Registered
    Registered --> Running: Start
    Running --> Running: Process a batch
    Running --> Stopping: Stop, cancellation or failure
    Stopping --> Exited: Shutdown and release gates
    Exited --> [*]: Wait
```

Register handlers before `Start`. A second start or late registration returns
`ErrClosed`. Startup launches processors without waiting for every `OnStart`.
Inspect `Wait` for callback errors. If launch itself fails, the facade stops
peers and lets the remaining processors release their gates.

## Delivery and shutdown

Each processor handles its available batch in sequence order. `EndOfBatch`
marks the end of that observed range. An optional `BatchStartHandler` receives
its size before delivery. Independent consumers can read the same slot at
the same time. Copy mutable data before retaining it or handing it off.

`Stop` requests cancellation and wakes waiters. If every published event must
finish, stop publishing first and wait for the required consumer or leaf
sequences to reach the last published sequence before calling `Stop`.
`Wait` waits for cleanup, stops peers on the first observed failure and joins
terminal errors. Use `errors.Is` for processing and shutdown errors.

## Failure policy

| Action | Effect |
| --- | --- |
| `Continue` | Advance past the failed event |
| `Retry` | Try the same sequence again while the context is live |
| `Halt` | Stop and report the cause through `Wait` |

The built-in retry handler takes a retry count and an exhausted action of
`Halt` or `Continue`. A count of two allows three attempts in total. Every
processor and runtime node gets its own budget. Synchronize mutable state
in a shared custom handler. Static graph halts preserve the failed sequence
for [downstream ordering](graphs.md).

`ringbuffer.WithMetricsSink` accepts a `metrics.Sink`. Callbacks can run
concurrently on producers and processors. Copy observations quickly and
keep blocking I/O outside those callbacks.
