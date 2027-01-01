# Disruptor.go

[English](README.md) | [简体中文](README.zh_CN.md) | [在线手册](https://photowey.github.io/disruptor.go/zh/)

Disruptor.go 在预分配的环形缓冲区中传递事件。生产者申请序列并写入槽位，消费者按进度控制复用。依赖关系可以固定，也可以按事件选择分支。

要求 **Go 1.26.4 或更高版本**。 运行时图执行器使用 `github.com/photowey/pool.go/pkg/pool`。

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

## 使用方式

```sh
go get github.com/photowey/disruptor.go/pkg/disruptor
```

在本仓库运行[示例](examples/basic/main.go)，或将[快速开始](https://photowey.github.io/disruptor.go/zh/quick-start/)中的程序复制到自己的模块。

```sh
go run ./examples/basic
go test -run '^Example' ./pkg/...
```

## 行为契约

| 契约 | 公开包 | 说明 |
| --- | --- | --- |
| [发布与背压](https://photowey.github.io/disruptor.go/zh/contracts/publication/) | `pkg/ringbuffer` · `pkg/sequence` · `pkg/wait` | 申请、批量发布、屏障和槽位复用 |
| [处理器生命周期](https://photowey.github.io/disruptor.go/zh/contracts/processing/) | `pkg/disruptor` · `pkg/event` · `pkg/processor` · `pkg/metrics` | 扇出、重试、停止和等待 |
| [静态依赖图](https://photowey.github.io/disruptor.go/zh/contracts/graphs/) | `pkg/graph` | 流水线、分支汇合和叶子进度 |
| [运行时路由](https://photowey.github.io/disruptor.go/zh/contracts/routing/) | `pkg/runtimegraph` · `pkg/disruptor` | 选路、并发节点、执行器归属 |
| [变量与表达式](https://photowey.github.io/disruptor.go/zh/contracts/expressions/) | `pkg/expression` · `pkg/runtimevars` | 变量作用域、类型和数值适配器 |

## 参与开发

- [架构与所有权](https://photowey.github.io/disruptor.go/zh/architecture/)
- [源码检查与本地联调](https://photowey.github.io/disruptor.go/zh/development/)
- [基准场景与计时边界](benchmarks/README.zh_CN.md)
- [文档维护](docs/design/README.zh.md)
- [Apache License 2.0](LICENSE)
