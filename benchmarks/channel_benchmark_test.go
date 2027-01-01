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
	"runtime"
	"testing"
)

func BenchmarkChannelComparison(b *testing.B) {
	b.Run("unbuffered_value", func(b *testing.B) {
		benchmarkChannelValue(b, 0)
	})
	b.Run("buffered_value_65536", func(b *testing.B) {
		benchmarkChannelValue(b, benchmarkRingSize)
	})
	b.Run("buffered_pointer_allocating_65536", func(b *testing.B) {
		benchmarkChannelPointer(b, benchmarkRingSize)
	})
	b.Run("buffered_value_non_blocking_spin_1024", func(b *testing.B) {
		benchmarkChannelNonBlockingSpin(b, 1024)
	})
	b.Run("sync_cond_ring_65536", func(b *testing.B) {
		benchmarkCondQueueValue(b, benchmarkRingSize)
	})
}

// Keep the transfer loops in the individual cases. The common timer includes
// the final receive and excludes verification of the delivered values.
func benchmarkTransfer(b *testing.B, send func(), receive func() deliveries) {
	done := make(chan deliveries, 1)
	go func() {
		done <- receive()
	}()

	b.ReportAllocs()
	b.ResetTimer()
	send()
	got := <-done
	stopThroughputTimer(b)
	got.check(b, "consumer", b.N)
}

func benchmarkChannelValue(b *testing.B, capacity int) {
	ch := make(chan benchEvent, capacity)
	benchmarkTransfer(b, func() {
		for i := range b.N {
			ch <- benchEvent{
				Value: int64(i),
			}
		}
		close(ch)
	}, func() deliveries {
		var got deliveries
		for e := range ch {
			got.record(e.Value)
		}
		return got
	})
}

func benchmarkChannelPointer(b *testing.B, capacity int) {
	ch := make(chan *benchEvent, capacity)
	benchmarkTransfer(b, func() {
		for i := range b.N {
			ch <- &benchEvent{
				Value: int64(i),
			}
		}
		close(ch)
	}, func() deliveries {
		var got deliveries
		for e := range ch {
			got.record(e.Value)
		}
		return got
	})
}

func benchmarkChannelNonBlockingSpin(b *testing.B, capacity int) {
	ch := make(chan benchEvent, capacity)
	benchmarkTransfer(b, func() {
		for i := 0; i < b.N; {
			select {
			case ch <- benchEvent{
				Value: int64(i),
			}:
				i++
			default:
				runtime.Gosched()
			}
		}
		close(ch)
	}, func() deliveries {
		var got deliveries
		for {
			select {
			case e, ok := <-ch:
				if !ok {
					return got
				}
				got.record(e.Value)
			default:
				runtime.Gosched()
			}
		}
	})
}
