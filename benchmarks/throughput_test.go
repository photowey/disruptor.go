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
	"runtime"
	"testing"
	"time"

	"github.com/photowey/disruptor.go/pkg/disruptor"
	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

const benchmarkRingSize = 65536

type benchEvent struct {
	Value int64
}

// Each consumer owns its counters until its processor or goroutine exits.
type deliveries struct {
	count int
	sum   int64
}

func (d *deliveries) record(value int64) {
	d.count++
	d.sum += value
}

func (d deliveries) check(b *testing.B, name string, want int) {
	b.Helper()

	sum := int64(want) * int64(want-1) / 2
	if d.count != want || d.sum != sum {
		b.Errorf("%s received %d events (sum %d), want %d (sum %d)", name, d.count, d.sum, want, sum)
	}
}

func benchmarkHandler(b *testing.B, name string, want int) event.Handler[benchEvent] {
	var received deliveries
	b.Cleanup(func() {
		received.check(b, name, want)
	})
	return event.HandlerFunc[benchEvent](func(request event.Request[benchEvent]) error {
		received.record(request.Event.Value)
		return nil
	})
}

func newBenchmarkDisruptor[T any](
	b *testing.B,
	producer ringbuffer.ProducerType,
	opts ...ringbuffer.Option,
) *disruptor.Disruptor[T] {
	b.Helper()

	factory := event.FactoryFunc[T](func() T {
		var value T
		return value
	})
	opts = append(opts, ringbuffer.WithProducerType(producer))
	d, err := disruptor.New(factory, benchmarkRingSize, opts...)
	if err != nil {
		b.Fatalf("new disruptor: %v", err)
	}
	return d
}

func startBenchmarkDisruptor[T any](b *testing.B, d *disruptor.Disruptor[T]) {
	b.Helper()

	// Cleanups run in reverse order. Join processors before checking their counters.
	b.Cleanup(func() {
		d.Stop()
		if err := d.Wait(); err != nil {
			b.Errorf("wait disruptor: %v", err)
		}
	})
	if err := d.Start(context.Background()); err != nil {
		b.Fatalf("start disruptor: %v", err)
	}
}

func benchmarkThroughput(
	b *testing.B,
	d *disruptor.Disruptor[benchEvent],
	completed sequence.Reader,
	parallel bool,
) {
	b.Helper()

	startBenchmarkDisruptor(b, d)
	rb := d.RingBuffer()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	if parallel {
		publishParallel(b, rb)
	} else {
		for range b.N {
			seq, err := rb.Next(ctx)
			if err != nil {
				b.Fatalf("claim: %v", err)
			}
			rb.Get(seq).Value = seq
			rb.Publish(seq)
		}
	}
	waitForBenchmarkSequence(b, completed, int64(b.N)-1)
	stopThroughputTimer(b)
}

func publishParallel(b *testing.B, rb *ringbuffer.RingBuffer[benchEvent]) {
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			seq, err := rb.Next(ctx)
			if err != nil {
				b.Errorf("claim: %v", err)
				return
			}
			rb.Get(seq).Value = seq
			rb.Publish(seq)
		}
	})
}

func waitForBenchmarkSequence(b *testing.B, completed sequence.Reader, target int64) {
	if completed.Value() >= target {
		return
	}
	deadline := time.Now().Add(5 * time.Second)
	for completed.Value() < target {
		if time.Now().After(deadline) {
			b.Fatalf("last completed sequence = %d, want %d", completed.Value(), target)
		}
		runtime.Gosched()
	}
}

func stopThroughputTimer(b *testing.B) {
	b.StopTimer()
	if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed, "events/s")
	}
}
