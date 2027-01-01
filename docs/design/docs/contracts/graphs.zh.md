# 静态依赖图

```mermaid
flowchart LR
    S([START]) --> V["校验"]
    S --> P["计价"]
    V --> W["保存"]
    P --> W
    W --> E([END])
```

`START` 与 `END` 是虚拟端点。每个实际节点分别绑定处理函数和处理器。
图中的校验与计价可以并发执行。保存序列 12 的事件前，两条上游消费序列都必须至少达到 12。
保存节点是唯一的叶子，它的进度限制生产者复用槽位。

## 构建与检查

动态输入适合使用 `graph.New` 和返回错误的 `Node`、`Edge`。`Must` 系列遇到无效定义会 panic。
使用 `orders.Join("validate", "price").To("save")` 连接两个前置节点。
Join 为每一对源节点和目标节点创建一条边。

节点名必须唯一。每个实际节点都必须能从 `START` 到达，并且有路径通往 `END`。
校验会拒绝环路。`BuildPlan` 成功后冻结图。`HandleGraph` 内部会构建计划，应传入尚未构建过计划的图。
通过 `Snapshot`、`Mermaid` 或 `DOT` 检查拓扑可以保留后续注册机会。

## 失败与槽位生命周期

节点策略优先于 `WithGraphExceptionHandler`。终止性错误会停止同图其他处理器，失败序列不会推进。
叶子可能先退出，此时上游仍持有槽位。图会等最后一个处理器退出再移除所有叶子门控。
详见[处理器关闭](processing.zh.md)。

```sh
go run ./examples/diamond
go run ./examples/graph_export
go test -run '^ExampleGraph_Join$' ./pkg/graph
```
