# 架构与所有权

```mermaid
sequenceDiagram
    participant P as 生产者
    participant R as 环形缓冲区
    participant B as 屏障
    participant H as 事件处理器
    P->>R: 申请序列 n
    P->>R: 写入槽位并发布 n
    B->>R: 读取连续发布游标
    B->>B: 检查上游消费进度
    B->>H: 交付借用的槽位
    H-->>R: 处理完成后推进消费序列
    R-->>P: 容量可复用
```

## 状态归属

| 负责人 | 职责 | 生命周期 |
| --- | --- | --- |
| `pkg/ringbuffer` | 预分配槽位、创建屏障、注册限制复用的消费序列 | 一个环 |
| `internal/sequencer` | 分配序列、跟踪发布进度、检查回绕边界 | 每个环一个序列器 |
| `pkg/processor` | 等待事件、调用处理函数、发布消费进度 | 一次启动 |
| `pkg/graph` 和 `pkg/runtimegraph` | 校验图并将定义冻结成执行计划 | 一次注册 |
| `pkg/disruptor` | 管理已注册的处理器、图的消费序列与调度器关闭 | 一条应用处理链 |

`internal/topology` 为两种图检查端点和可达性。各构建器负责自己的公开快照和错误契约。
静态图在注册时连接处理器屏障。运行时图复用执行计划，每个序列重新确定需要运行的节点。

## 选择执行方式

每个处理器都要收到每条事件时，使用 `HandleEventsWith`。有固定先后依赖时，使用 `HandleGraph`。
需要根据事件数据选择分支时，使用 `HandleRuntimeGraph`。同一个环可以同时注册静态图和运行时图。
混用图注册与扇出注册会返回 `ErrConsumerModeConflict`。

慢消费者会阻塞需要复用对应槽位的生产者。增大容量可以吸收更长的突发流量，持续积压仍会触及容量上限。
具体边界见[发布与背压](contracts/publication.zh.md)。
