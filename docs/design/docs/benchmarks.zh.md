# 基准测试方法

```sh
make bench-smoke
go test -run '^$' -bench='^Benchmark(RuntimeGraphRouting|GraphTopology|E2E)' -benchmem -benchtime=1s -count=10 ./benchmarks
```

冒烟测试让每个场景执行 100 次。比较性能时，在同一机器上固定 Go 版本与 CPU 设置，
分别采集多轮结果，再用 `benchstat before.txt after.txt` 比较。

## 计时范围

| 组别 | 每次操作 |
| --- | --- |
| 环形缓冲区矩阵 | 无消费者，申请、写入并发布一条事件 |
| 批量发布 | 每次发布整个批次。将 `ns/op` 除以批大小得到单事件成本 |
| 端到端与图 | 从发布到最后一个消费者或叶子序列完成。扇出按发布次数计数 |
| 通道与条件队列 | 包含最后一次接收。自旋发送方在通道满时重试 |
| 运行时路由 | 内联路径与双工作协程路径分别比较 |

交付基准在计时后校验计数与载荷总和。延迟分位数按固定步长采样从发布到处理函数入口的耗时，
最多 4096 个样本。结合吞吐量和分配次数读取 `p50_ns`、`p95_ns`、`p99_ns`。
历史 Darwin/amd64 样本使用旧计时方式和发送规则，比较前需要用统一口径重新采样。

完整场景见 `benchmarks/README.zh_CN.md`，运行 `make bench` 可执行全套基准。
