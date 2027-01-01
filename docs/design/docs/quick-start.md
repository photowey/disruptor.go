# Quick start

In a Go module using Go 1.26.4 or later, add the package.

```sh
go get github.com/photowey/disruptor.go/pkg/disruptor
```

## Deliver an order

Save this program as `main.go`. Running `go run .` prints `42`.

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

The handler copies the order ID into a channel. Receiving it before calling `Stop` gives the handler time to process the order. Ring slots are reused, so copy the fields needed by another goroutine.

## Run the repository examples

```sh
go run ./examples/basic
go test -run '^Example' ./pkg/...
```

See [Publication and backpressure](contracts/publication.md) and [Processor lifecycle](contracts/processing.md).
