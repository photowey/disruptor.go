# Disruptor.go

Disruptor.go 在预分配的环形缓冲区中传递事件。生产者申请序列并写入槽位，消费者按进度控制复用。依赖关系可以固定，也可以按事件选择分支。

要求 **Go 1.26.4 或更高版本**。 运行时图执行器使用 `github.com/photowey/pool.go/pkg/pool`。

[快速开始](quick-start.zh.md){ .md-button .md-button--primary }
[了解架构](architecture.zh.md){ .md-button }

```mermaid
flowchart TD
    P["生产者"] -->|"申请 · 写入 · 发布"| R["预分配环形缓冲区"]
    R --> B["序列屏障"]
    B --> A["独立处理器"]
    B --> G["静态依赖图"]
    B --> S["运行时调度器"]
    S --> E["内联或执行器"]
    A & G & S --> C["消费进度"]
    C -. "限制槽位复用" .-> R
```

## 按问题查找

| 契约 | 公开包 | 说明 |
| --- | --- | --- |
| [发布与背压](contracts/publication.zh.md) | `pkg/ringbuffer` · `pkg/sequence` · `pkg/wait` | 申请、批量发布、屏障和槽位复用 |
| [处理器生命周期](contracts/processing.zh.md) | `pkg/disruptor` · `pkg/event` · `pkg/processor` · `pkg/metrics` | 扇出、重试、停止和等待 |
| [静态依赖图](contracts/graphs.zh.md) | `pkg/graph` | 流水线、分支汇合和叶子进度 |
| [运行时路由](contracts/routing.zh.md) | `pkg/runtimegraph` · `pkg/disruptor` | 选路、并发节点、执行器归属 |
| [变量与表达式](contracts/expressions.zh.md) | `pkg/expression` · `pkg/runtimevars` | 变量作用域、类型和数值适配器 |

[开发指南](development.zh.md)说明如何验证本地源码。[基准测试](benchmarks.zh.md)解释各场景的完成条件和计量单位。
