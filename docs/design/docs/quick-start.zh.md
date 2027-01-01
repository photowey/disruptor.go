# 快速开始

在使用 Go 1.26.4 或更高版本的模块中添加依赖。

```sh
go get github.com/photowey/disruptor.go/pkg/disruptor
```

## 传递一笔订单

将下面的程序保存为 `main.go`，执行 `go run .`，输出为 `42`。

```go
package main

import (
    "context"
    "fmt"

    "github.com/photowey/disruptor.go/pkg/disruptor"
    "github.com/photowey/disruptor.go/pkg/event"
)

type Order struct {
    ID int
}

func main() {
    ctx := context.Background()
    factory := event.FactoryFunc[Order](func() Order {
        return Order{}
    })
    stream, err := disruptor.New(factory, 1024)
    if err != nil {
        panic(err)
    }

    received := make(chan int, 1)
    _, err = stream.HandleEventsWith(event.HandlerFunc[Order](func(r event.Request[Order]) error {
        received <- r.Event.ID
        return nil
    }))
    if err != nil {
        panic(err)
    }
    if err := stream.Start(ctx); err != nil {
        panic(err)
    }
    defer func() {
        stream.Stop()
        if err := stream.Wait(); err != nil {
            panic(err)
        }
    }()

    ring := stream.RingBuffer()
    seq, err := ring.Next(ctx)
    if err != nil {
        panic(err)
    }
    ring.Get(seq).ID = 42
    ring.Publish(seq)
    fmt.Println(<-received)
}
```

处理器将订单号复制到通道。读取通道后才调用 `Stop`，这样处理器有机会消费这笔订单。槽位指针随环回绕而复用，传给其他协程时应复制所需数据。

## 运行仓库示例

```sh
go run ./examples/basic
go test -run '^Example' ./pkg/...
```

详见[发布与背压](contracts/publication.zh.md)和[处理器生命周期](contracts/processing.zh.md)。
