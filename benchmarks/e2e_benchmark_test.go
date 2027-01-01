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
	"fmt"
	"testing"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

func BenchmarkE2EDisruptor(b *testing.B) {
	benchmarkDisruptorE2E(b, ringbuffer.ProducerTypeSingle)
}

func BenchmarkE2EDisruptorParallelProducers(b *testing.B) {
	benchmarkDisruptorE2E(b, ringbuffer.ProducerTypeMulti)
}

func benchmarkDisruptorE2E(b *testing.B, producer ringbuffer.ProducerType) {
	parallel := producer == ringbuffer.ProducerTypeMulti
	for _, strategy := range benchmarkWaitStrategyCases() {
		for _, topology := range benchmarkTopologies(producer) {
			b.Run(strategy.name+"_"+topology.name, func(b *testing.B) {
				d := newBenchmarkDisruptor[benchEvent](
					b,
					producer,
					ringbuffer.WithWaitStrategy(strategy.factory()),
				)
				handlers := make([]event.Handler[benchEvent], topology.consumers)
				for i := range handlers {
					handlers[i] = benchmarkHandler(b, fmt.Sprintf("consumer %d", i), b.N)
				}
				processors, err := d.HandleEventsWith(handlers...)
				if err != nil {
					b.Fatalf("handle events: %v", err)
				}
				sequences := make([]*sequence.Sequence, len(processors))
				for i, processor := range processors {
					sequences[i] = processor.Sequence()
				}
				benchmarkThroughput(b, d, sequence.NewMinimumReader(sequences...), parallel)
			})
		}
	}
}
