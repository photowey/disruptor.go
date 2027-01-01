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

package benchmarks_test

import (
	"context"
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
)

func Example() {
	ctx := context.Background()
	ring, err := ringbuffer.New(event.FactoryFunc[int64](func() int64 {
		return 0
	}), 1024)
	if err != nil {
		fmt.Println(err)
		return
	}

	// One iteration of the batch_4 benchmark publishes four consecutive slots.
	const batchSize = 4
	hi, err := ring.NextN(ctx, batchSize)
	if err != nil {
		fmt.Println(err)
		return
	}
	lo := hi - batchSize + 1
	for seq := lo; seq <= hi; seq++ {
		*ring.Get(seq) = seq
	}
	ring.PublishRange(lo, hi)
	fmt.Println("last published sequence:", ring.NewBarrier().Cursor())
	// Output:
	// last published sequence: 3
}
