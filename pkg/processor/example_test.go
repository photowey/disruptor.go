// Copyright © 2026-present The Disruptor.go Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package processor_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/processor"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
)

func ExampleNewBatchEventProcessor() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ring, err := ringbuffer.New(event.FactoryFunc[int](func() int {
		return 0
	}), 8)
	if err != nil {
		panic(err)
	}

	retry, err := event.NewRetryExceptionHandler[int](1, event.ExceptionActionHalt)
	if err != nil {
		panic(err)
	}
	handled := make(chan int, 1)
	attempts := 0
	handler := event.HandlerFunc[int](func(request event.Request[int]) error {
		attempts++
		if attempts == 1 {
			return errors.New("temporary failure")
		}
		handled <- *request.Event
		return nil
	})
	consumer, err := processor.NewBatchEventProcessor(
		ring,
		ring.NewBarrier(),
		handler,
		processor.WithExceptionHandler[int](retry),
	)
	if err != nil {
		panic(err)
	}
	if err := consumer.Start(ctx); err != nil {
		panic(err)
	}

	write := event.TranslatorFunc[int](func(request event.TranslateRequest[int]) {
		*request.Event = 42
	})
	if err := ring.PublishEvent(ctx, write); err != nil {
		panic(err)
	}
	value := <-handled
	consumer.Stop()
	if err := consumer.Wait(); err != nil {
		panic(err)
	}
	fmt.Printf("value=%d attempts=%d sequence=%d\n", value, attempts, consumer.Sequence().Value())
	// Output:
	// value=42 attempts=2 sequence=0
}
