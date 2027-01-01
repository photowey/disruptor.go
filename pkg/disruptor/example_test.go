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

package disruptor_test

import (
	"context"
	"fmt"

	"github.com/photowey/disruptor.go/pkg/disruptor"
	"github.com/photowey/disruptor.go/pkg/event"
)

func ExampleDisruptor() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	factory := event.FactoryFunc[int](func() int {
		return 0
	})
	d, err := disruptor.New(factory, 8)
	if err != nil {
		panic(err)
	}

	handled := make(chan int, 1)
	consumer := event.HandlerFunc[int](func(request event.Request[int]) error {
		// Copy the value before the producer can reuse the slot.
		handled <- *request.Event
		return nil
	})
	if _, err := d.HandleEventsWith(consumer); err != nil {
		panic(err)
	}
	if err := d.Start(ctx); err != nil {
		panic(err)
	}

	write := event.TranslatorFunc[int](func(request event.TranslateRequest[int]) {
		*request.Event = 42
	})
	if err := d.RingBuffer().PublishEvent(ctx, write); err != nil {
		panic(err)
	}
	fmt.Println(<-handled)

	d.Stop()
	if err := d.Wait(); err != nil {
		panic(err)
	}
	// Output:
	// 42
}
