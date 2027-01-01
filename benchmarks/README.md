# Disruptor benchmarks

[English](README.md) | [简体中文](README.zh_CN.md)

Run from the [module root](../README.md). The first command checks all scenarios,
including the package-level sequencer, ring buffer and variable lookup benchmarks.
The second measures only end-to-end delivery and latency. Run the
[batch example](example_test.go) with `go test ./benchmarks`.

```sh
make bench-smoke
go test -run '^$' -bench='^BenchmarkE2E' -benchmem -benchtime=1s -count=10 ./benchmarks
```

## What one operation measures

| Benchmark | Timed work |
| --- | --- |
| `BenchmarkRingBufferMatrix` | Claim, write and publish one small value, padded value or preallocated pointer in a 1024, 65536 or 1048576-slot ring. |
| `BenchmarkRingBufferBatchSizes` | Claim and publish **one batch** of 1, 4, 16, 64 or 256 events. Divide `ns/op` by batch size for cost per event. |
| `BenchmarkRingBufferParallelProducers` | Concurrent claims and publication without consumers. |
| `BenchmarkE2EDisruptor`, `BenchmarkE2EDisruptorParallelProducers` | One producer or Go benchmark workers publish to one or four consumers with blocking or busy-spin waits. |
| `BenchmarkGraphTopology` | Deliver through a single node, pipeline, fan-in or diamond and wait for every leaf. |
| `BenchmarkRuntimeGraphRouting`, `BenchmarkRuntimeGraphRoutingParallel` | Complete a single path, expression branch or active join inline, or run parallel branches with two workers. |
| `BenchmarkChannelComparison` | Transfer a value or allocated pointer through a channel, or a value through a `sync.Cond` queue. The spin case retries full sends. |
| `BenchmarkE2ELatencyQuantiles` | Sample publication to handler entry at a fixed stride across the run, up to 4096 samples. |
| `BenchmarkExpressionNumberAdapterComparison` | Evaluate a compiled comparison using a custom decimal adapter. |

The end-to-end and graph rings hold 65536 events. Their `ns/op` and `events/s`
use the same interval, from publication work through the final completed sequence.
Fan-out counts each published event once. Channel and queue timing includes
the final receive. After timing, the suite checks delivery counts and payload
sums for each consumer and graph node, including inactive branches.

Latency adds `p50_ns`, `p95_ns` and `p99_ns`. Only sampled events read the clock.
Track the inline runtime routes against the steady-state target of `0 B/op` and
`0 allocs/op`. Compare worker-backed routing and the custom adapter separately.

## Release comparison

Run the first command on the reference revision and the second on the candidate.
Use the same machine, Go version and measurement rules. `make bench-release`
collects ten 100 ms samples for each of 1, 2, 4 and 8 CPUs. Setting
`BENCH_BASELINE` also runs `benchstat` on the two files.

```sh
make bench-release BENCH_OUTPUT=/tmp/disruptor-old.txt
make bench-release BENCH_OUTPUT=/tmp/disruptor-new.txt BENCH_BASELINE=/tmp/disruptor-old.txt
```

The [historical baseline](baseline/README.md) records Darwin/amd64 samples.
It predates graph coverage, explicit single-producer selection, drain-inclusive
timing, sampled clock reads and lossless spin sends. Use fresh paired runs for
those scenarios. Refresh the archive only during a deliberate release run.
