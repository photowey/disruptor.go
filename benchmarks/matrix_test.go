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
	"slices"
	"testing"

	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/wait"
)

func benchmarkRingSizes() []int {
	return []int{1024, 65536, 1048576}
}

func benchmarkBatchSizes() []int64 {
	return []int64{1, 4, 16, 64, 256}
}

type benchmarkPayload struct {
	name string
	run  func(*testing.B, int)
}

func benchmarkPayloadShapes() []benchmarkPayload {
	return []benchmarkPayload{
		{
			name: "small_value",
			run:  benchmarkRingBufferMatrixSmallValue,
		},
		{
			name: "padded_value",
			run:  benchmarkRingBufferMatrixPaddedValue,
		},
		{
			name: "pointer_adapter",
			run:  benchmarkRingBufferMatrixPointerAdapter,
		},
	}
}

type benchmarkTopology struct {
	name      string
	consumers int
}

func benchmarkTopologies(producer ringbuffer.ProducerType) []benchmarkTopology {
	prefix := "1p"
	if producer == ringbuffer.ProducerTypeMulti {
		prefix = "mp"
	}

	var cases []benchmarkTopology
	for _, consumers := range []int{1, 4} {
		cases = append(cases, benchmarkTopology{
			name:      fmt.Sprintf("%s_%dc", prefix, consumers),
			consumers: consumers,
		})
	}
	return cases
}

type benchmarkWaitStrategyCase struct {
	name    string
	factory func() wait.Strategy
}

func benchmarkWaitStrategyCases() []benchmarkWaitStrategyCase {
	return []benchmarkWaitStrategyCase{
		{
			name:    "blocking",
			factory: wait.NewBlockingStrategy,
		},
		{
			name:    "busy_spin",
			factory: wait.NewBusySpinStrategy,
		},
	}
}

func TestBenchmarkMatrixCoversReleaseAxes(t *testing.T) {
	var payloads, topologies, strategies []string
	for _, payload := range benchmarkPayloadShapes() {
		payloads = append(payloads, payload.name)
	}
	for _, producer := range []ringbuffer.ProducerType{
		ringbuffer.ProducerTypeSingle,
		ringbuffer.ProducerTypeMulti,
	} {
		for _, topology := range benchmarkTopologies(producer) {
			topologies = append(topologies, topology.name)
		}
	}
	for _, strategy := range benchmarkWaitStrategyCases() {
		strategies = append(strategies, strategy.name)
	}

	checkAxis(t, "ring sizes", benchmarkRingSizes(), []int{1024, 65536, 1048576})
	checkAxis(t, "batch sizes", benchmarkBatchSizes(), []int64{1, 4, 16, 64, 256})
	checkAxis(t, "payload shapes", payloads, []string{"small_value", "padded_value", "pointer_adapter"})
	checkAxis(t, "topologies", topologies, []string{"1p_1c", "1p_4c", "mp_1c", "mp_4c"})
	checkAxis(t, "wait strategies", strategies, []string{"blocking", "busy_spin"})
}

func checkAxis[T comparable](t *testing.T, name string, got, want []T) {
	t.Helper()

	if !slices.Equal(got, want) {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}
