# Disruptor 基准测试

[English](README.md) | [简体中文](README.zh_CN.md)

在[模块根目录](../README.zh_CN.md)运行。第一条命令快速检查所有场景，包括序列器、环形缓冲区和变量查找的包内基准。第二条只测端到端交付和延迟。执行 `go test ./benchmarks` 可运行[批量发布示例](example_test.go)。

```sh
make bench-smoke
go test -run '^$' -bench='^BenchmarkE2E' -benchmem -benchtime=1s -count=10 ./benchmarks
```

## 每次操作的计时范围

| 基准 | 计时内容 |
| --- | --- |
| `BenchmarkRingBufferMatrix` | 在容量为 1024、65536 或 1048576 的环形缓冲区中申请、写入并发布一个小值、填充值或预分配指针。 |
| `BenchmarkRingBufferBatchSizes` | 申请并发布**一批**事件，批大小为 1、4、16、64 或 256。将 `ns/op` 除以批大小可得到单个事件的成本。 |
| `BenchmarkRingBufferParallelProducers` | 多个生产者并发申请和发布，无消费者。 |
| `BenchmarkE2EDisruptor`、`BenchmarkE2EDisruptorParallelProducers` | 单个生产者或 Go 基准测试的多个工作协程向 1 或 4 个消费者发布事件，分别使用阻塞等待和忙等。 |
| `BenchmarkGraphTopology` | 事件经过单节点、流水线、扇入或菱形图，等待所有叶节点完成。 |
| `BenchmarkRuntimeGraphRouting`、`BenchmarkRuntimeGraphRoutingParallel` | 在当前协程执行单路径、表达式分支或活跃分支汇合，或用两个工作协程执行并行分支。 |
| `BenchmarkChannelComparison` | 通过通道传递值或新分配的指针，或通过 `sync.Cond` 队列传递值。自旋场景遇到满通道会重试。 |
| `BenchmarkE2ELatencyQuantiles` | 在整个运行期间按固定步长采集发布到进入处理器的延迟，最多 4096 个样本。 |
| `BenchmarkExpressionNumberAdapterComparison` | 使用自定义十进制适配器执行已编译的比较表达式。 |

端到端和图场景的环形缓冲区容量为 65536。`ns/op` 和 `events/s` 使用同一计时区间，从开始发布到最后一个序号处理完成。扇出场景按发布的事件数计算吞吐量，每个事件只计一次。通道和队列的计时包含最后一次接收。计时结束后，逐个校验消费者和图节点的事件数与载荷总和，包括未激活的分支。

延迟场景只对采样事件读取时钟，额外报告 `p50_ns`、`p95_ns` 和 `p99_ns`。运行时图的内联路由以稳态 `0 B/op` 和 `0 allocs/op` 为目标。工作协程路由和自定义适配器分别比较。

## 发布前比较

在参考版本运行第一条命令，在待测版本运行第二条。两次测量使用相同的机器、Go 版本和计时规则。`make bench-release` 默认在 1、2、4、8 个 CPU 下各采集 10 轮，每轮 100 ms。指定 `BENCH_BASELINE` 时会调用 `benchstat` 比较两份输出。

```sh
make bench-release BENCH_OUTPUT=/tmp/disruptor-old.txt
make bench-release BENCH_OUTPUT=/tmp/disruptor-new.txt BENCH_BASELINE=/tmp/disruptor-old.txt
```

[历史基线](baseline/README.md)记录了 Darwin/amd64 上的样本。当时尚未覆盖图场景，单生产者配置、等待消费完成的计时范围、采样时钟读取和自旋重试规则也与当前版本不同。这些场景应在相同条件下重新采集两组样本。仅在正式执行发布基准测试后更新存档。
