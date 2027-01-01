# Benchmark methodology

```sh
make bench-smoke
go test -run '^$' -bench='^Benchmark(RuntimeGraphRouting|GraphTopology|E2E)' -benchmem -benchtime=1s -count=10 ./benchmarks
```

The smoke test runs each benchmark for 100 iterations. For performance
comparisons collect repeated runs on the same host, Go version and CPU
settings. Compare paired output with `benchstat before.txt after.txt`.

## What the timer includes

| Group | Operation |
| --- | --- |
| Ring matrix | Claim, write and publish one event without consumers |
| Batch sizes | Publish a whole batch. Divide `ns/op` by the batch size for per-event cost |
| End-to-end and graph | Publish through the final consumer or leaf sequence. Fan-out counts one event per publication |
| Channel and condition queue | Include the final receive. The spinning sender retries a full channel |
| Runtime routing | Compare inline and two-worker execution separately |

Delivery benchmarks check counts and payload sums after timing. Latency
quantiles sample publication to handler entry at a fixed stride, up to 4096
samples. Read `p50_ns`, `p95_ns` and `p99_ns` alongside throughput and
allocations. The historical Darwin/amd64 samples predate the revised timing
and lossless sends. Recollect matching samples before drawing comparisons.

The full scenario list is in `benchmarks/README.md`. Run `make bench` for
the complete suite.
