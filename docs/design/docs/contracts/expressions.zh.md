# 变量与表达式

```mermaid
flowchart LR
    Q["Variables().Lookup"] --> B["当前事件变量袋"]
    B -->|"未命中"| P["变量提供方"]
    P -->|"未命中"| R["事件解析器"]
```

`request.Runtime.Lookup` 读取本地变量袋。合并查询使用 `request.Runtime.Variables().Lookup`。
本地值优先于提供方和事件解析器。删除本地值后，可以读到下一层匹配的数据。
调度器为每条事件重置变量袋。运行时视图只在回调期间有效。
变量袋支持并发访问，多个节点写同一路径时，最终结果仍取决于调度顺序。

## 选择条件

使用 `runtimegraph.WhenCondition` 编写 Go 判断，或用 `WhenExpression` 注册编译后的表达式。
例如 `${order.amount} >= 100` 会选中 125，跳过 50。路径以点分隔，各段不能为空，首尾不能有空白。
提供方按事件提供变量，默认解析器通过反射读取事件。

逻辑运算 `&&` 与 `||` 支持短路，操作数必须是布尔值。最终结果为整数时，零表示假；
字符串使用 `strconv.ParseBool`。内置标量走默认转换路径。应用自定义数值类型可以通过
`NumberAdapter` 处理转换、比较和最终的布尔转换。带顺序的适配器按 `Order()` 升序执行，
同序时保持注册顺序。

```sh
go test -run '^Example' ./pkg/expression ./pkg/runtimevars ./pkg/runtimegraph
go run ./examples/runtime_graph
```
