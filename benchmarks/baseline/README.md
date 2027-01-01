# Historical benchmark baseline

[baseline.txt](baseline.txt) records ten samples per CPU setting (1, 2, 4 and 8)
on Darwin/amd64, Intel Core i7-7700HQ. It covers the earlier end-to-end, ring,
channel, latency and lower-level suites. Graph and expression-adapter cases
were added later.

Use the [measurement guide](../README.md) for comparable paired runs. Older
delivery measurements could stop timing before the last receive. The spin
sender could drop values, and the one-producer runs used the default
multi-producer sequencer. Clock sampling has also changed.

To refresh the archive during a release run, capture the complete output on the
target machine. Check the exit status and sample coverage before replacing the
tracked file.

```sh
go test -run '^$' -bench=. -benchmem -benchtime=100ms -count=10 -cpu=1,2,4,8 ./... > /tmp/disruptor-baseline.txt
```
