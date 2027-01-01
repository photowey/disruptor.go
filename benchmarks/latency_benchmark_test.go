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
	"slices"
	"testing"
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/wait"
)

const latencySampleLimit = 4096

type latencyEvent struct {
	PublishedAt time.Time
}

func BenchmarkE2ELatencyQuantiles(b *testing.B) {
	for _, strategy := range benchmarkWaitStrategyCases() {
		b.Run(strategy.name+"_1p_1c", func(b *testing.B) {
			benchmarkE2ELatencyQuantiles(b, strategy.factory())
		})
	}
}

func benchmarkE2ELatencyQuantiles(b *testing.B, strategy wait.Strategy) {
	d := newBenchmarkDisruptor[latencyEvent](
		b,
		ringbuffer.ProducerTypeSingle,
		ringbuffer.WithWaitStrategy(strategy),
	)
	stride := latencySampleEvery(b.N)
	sampleCount := 1 + (int64(b.N)-1)/stride
	latencies := make([]int64, 0, sampleCount)

	// Each side tracks the next sampled sequence independently. Slots can wrap
	// without clearing timestamps or reading the clock for unsampled events.
	var nextHandle int64
	handler := event.HandlerFunc[latencyEvent](func(request event.Request[latencyEvent]) error {
		if request.Sequence == nextHandle {
			latencies = append(latencies, time.Since(request.Event.PublishedAt).Nanoseconds())
			nextHandle += stride
		}
		return nil
	})
	processors, err := d.HandleEventsWith(handler)
	if err != nil {
		b.Fatalf("handle events: %v", err)
	}
	startBenchmarkDisruptor(b, d)

	ctx := context.Background()
	rb := d.RingBuffer()
	var nextPublish int64
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		seq, err := rb.Next(ctx)
		if err != nil {
			b.Fatalf("claim: %v", err)
		}
		if seq == nextPublish {
			rb.Get(seq).PublishedAt = time.Now()
			nextPublish += stride
		}
		rb.Publish(seq)
	}
	waitForBenchmarkSequence(b, processors[0].Sequence(), int64(b.N)-1)
	stopThroughputTimer(b)

	if int64(len(latencies)) != sampleCount {
		b.Fatalf("latency samples = %d, want %d", len(latencies), sampleCount)
	}
	slices.Sort(latencies)
	reportLatencyQuantiles(b, latencies)
}

func latencySampleEvery(iterations int) int64 {
	return int64(1 + (iterations-1)/latencySampleLimit)
}

func reportLatencyQuantiles(b *testing.B, sortedLatencies []int64) {
	b.ReportMetric(float64(latencyPercentile(sortedLatencies, 0.50)), "p50_ns")
	b.ReportMetric(float64(latencyPercentile(sortedLatencies, 0.95)), "p95_ns")
	b.ReportMetric(float64(latencyPercentile(sortedLatencies, 0.99)), "p99_ns")
}

func latencyPercentile(sortedLatencies []int64, quantile float64) int64 {
	index := int(float64(len(sortedLatencies)-1) * quantile)
	return sortedLatencies[index]
}
