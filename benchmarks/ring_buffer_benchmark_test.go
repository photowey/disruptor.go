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
	"context"
	"fmt"
	"testing"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
)

type paddedBenchEvent struct {
	Value int64
	_     [7]int64
}

func BenchmarkRingBufferMatrix(b *testing.B) {
	for _, size := range benchmarkRingSizes() {
		b.Run(fmt.Sprintf("ring_%d", size), func(b *testing.B) {
			for _, payload := range benchmarkPayloadShapes() {
				b.Run(payload.name, func(b *testing.B) {
					payload.run(b, size)
				})
			}
		})
	}
}

func newBenchmarkRing[T any](b *testing.B, size int, factory func() T) *ringbuffer.RingBuffer[T] {
	b.Helper()

	rb, err := ringbuffer.New(
		event.FactoryFunc[T](factory),
		size,
		ringbuffer.WithProducerType(ringbuffer.ProducerTypeMulti),
	)
	if err != nil {
		b.Fatalf("new ring buffer: %v", err)
	}
	return rb
}

func benchmarkRingBufferMatrixSmallValue(b *testing.B, size int) {
	rb := newBenchmarkRing(b, size, func() benchEvent {
		return benchEvent{}
	})
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		seq, err := rb.Next(ctx)
		if err != nil {
			b.Fatalf("claim: %v", err)
		}
		rb.Get(seq).Value = seq
		rb.Publish(seq)
	}
}

func benchmarkRingBufferMatrixPaddedValue(b *testing.B, size int) {
	rb := newBenchmarkRing(b, size, func() paddedBenchEvent {
		return paddedBenchEvent{}
	})
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		seq, err := rb.Next(ctx)
		if err != nil {
			b.Fatalf("claim: %v", err)
		}
		rb.Get(seq).Value = seq
		rb.Publish(seq)
	}
}

func benchmarkRingBufferMatrixPointerAdapter(b *testing.B, size int) {
	rb := newBenchmarkRing(b, size, func() *benchEvent {
		return &benchEvent{}
	})
	ctx := context.Background()

	b.ReportAllocs()
	for b.Loop() {
		seq, err := rb.Next(ctx)
		if err != nil {
			b.Fatalf("claim: %v", err)
		}
		(*rb.Get(seq)).Value = seq
		rb.Publish(seq)
	}
}

func BenchmarkRingBufferParallelProducers(b *testing.B) {
	rb := newBenchmarkRing(b, benchmarkRingSize, func() benchEvent {
		return benchEvent{}
	})

	b.ReportAllocs()
	b.ResetTimer()
	publishParallel(b, rb)
}

func BenchmarkRingBufferBatchSizes(b *testing.B) {
	for _, batchSize := range benchmarkBatchSizes() {
		b.Run(fmt.Sprintf("batch_%d", batchSize), func(b *testing.B) {
			rb := newBenchmarkRing(b, benchmarkRingSize, func() benchEvent {
				return benchEvent{}
			})
			ctx := context.Background()

			b.ReportAllocs()
			for b.Loop() {
				hi, err := rb.NextN(ctx, batchSize)
				if err != nil {
					b.Fatalf("claim batch: %v", err)
				}
				lo := hi - batchSize + 1
				for seq := lo; seq <= hi; seq++ {
					rb.Get(seq).Value = seq
				}
				rb.PublishRange(lo, hi)
			}
		})
	}
}
