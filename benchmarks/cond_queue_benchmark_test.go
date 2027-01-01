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

package benchmarks

import (
	"sync"
	"testing"
)

func benchmarkCondQueueValue(b *testing.B, capacity int) {
	q := newBenchmarkCondQueue(capacity)
	benchmarkTransfer(b, func() {
		for i := range b.N {
			q.push(benchEvent{
				Value: int64(i),
			})
		}
	}, func() deliveries {
		var got deliveries
		for range b.N {
			got.record(q.pop().Value)
		}
		return got
	})
}

// The producer and consumer agree on b.N transfers before they start.
type benchmarkCondQueue struct {
	mu       sync.Mutex
	notEmpty *sync.Cond
	notFull  *sync.Cond

	buffer []benchEvent
	head   int
	tail   int
	count  int
}

func newBenchmarkCondQueue(capacity int) *benchmarkCondQueue {
	queue := &benchmarkCondQueue{
		buffer: make([]benchEvent, capacity),
	}
	queue.notEmpty = sync.NewCond(&queue.mu)
	queue.notFull = sync.NewCond(&queue.mu)
	return queue
}

func (q *benchmarkCondQueue) push(e benchEvent) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for q.count == len(q.buffer) {
		q.notFull.Wait()
	}
	q.buffer[q.tail] = e
	q.tail = (q.tail + 1) % len(q.buffer)
	q.count++
	q.notEmpty.Signal()
}

func (q *benchmarkCondQueue) pop() benchEvent {
	q.mu.Lock()
	defer q.mu.Unlock()

	for q.count == 0 {
		q.notEmpty.Wait()
	}
	e := q.buffer[q.head]
	q.head = (q.head + 1) % len(q.buffer)
	q.count--
	q.notFull.Signal()
	return e
}
