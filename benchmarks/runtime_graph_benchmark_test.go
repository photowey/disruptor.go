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
	"testing"

	"github.com/photowey/disruptor.go/pkg/disruptor"
	topology "github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/runtimegraph"
)

func BenchmarkRuntimeGraphRouting(b *testing.B) {
	for _, shape := range []string{"single_path", "expression_branch", "active_join"} {
		b.Run(shape, func(b *testing.B) {
			benchmarkRuntimeGraphRouting(b, shape, 1)
		})
	}
}

func BenchmarkRuntimeGraphRoutingParallel(b *testing.B) {
	benchmarkRuntimeGraphRouting(b, "parallel_workers", 2)
}

func benchmarkRuntimeGraphRouting(b *testing.B, shape string, workers int) {
	d := newBenchmarkDisruptor[benchEvent](b, ringbuffer.ProducerTypeSingle)
	processors, err := d.HandleRuntimeGraph(
		newBenchmarkRuntimeGraph(b, shape),
		disruptor.WithRuntimeGraphWorkers[benchEvent](workers),
	)
	if err != nil {
		b.Fatalf("handle runtime graph: %v", err)
	}
	benchmarkThroughput(b, d, processors.Sequence(), false)
}

func newBenchmarkRuntimeGraph(b *testing.B, shape string) *runtimegraph.RuntimeGraph[benchEvent] {
	switch shape {
	case "single_path":
		return runtimegraph.MustRuntimeGraph[benchEvent]("runtime-single").
			MustNode("A", benchmarkHandler(b, "A", b.N)).
			MustEdge(topology.StartNode, "A").
			MustEdge("A", topology.EndNode)
	case "expression_branch":
		return runtimegraph.MustRuntimeGraph[benchEvent]("runtime-expression").
			MustNode("route", benchmarkHandler(b, "route", b.N)).
			MustNode("fast", benchmarkHandler(b, "fast", b.N)).
			MustNode("audit", benchmarkHandler(b, "audit", 0)).
			MustEdge(topology.StartNode, "route").
			MustEdge("route", "fast", runtimegraph.WhenExpression[benchEvent](`${value} >= 0`)).
			MustEdge("route", "audit", runtimegraph.WhenExpression[benchEvent](`${value} < 0`)).
			MustEdge("fast", topology.EndNode).
			MustEdge("audit", topology.EndNode)
	case "active_join":
		return runtimegraph.MustRuntimeGraph[benchEvent]("runtime-join").
			MustNode("A", benchmarkHandler(b, "A", b.N)).
			MustNode("B", benchmarkHandler(b, "B", 0)).
			MustNode("C", benchmarkHandler(b, "C", b.N)).
			MustEdge(
				topology.StartNode,
				"A",
				runtimegraph.WhenCondition[benchEvent](benchRuntimeCondition(true)),
			).
			MustEdge(
				topology.StartNode,
				"B",
				runtimegraph.WhenCondition[benchEvent](benchRuntimeCondition(false)),
			).
			MustEdge("A", "C").
			MustEdge("B", "C").
			MustEdge("C", topology.EndNode)
	case "parallel_workers":
		return runtimegraph.MustRuntimeGraph[benchEvent]("runtime-parallel").
			MustNode("A", benchmarkHandler(b, "A", b.N)).
			MustNode("B", benchmarkHandler(b, "B", b.N)).
			MustNode("C", benchmarkHandler(b, "C", b.N)).
			MustEdge(topology.StartNode, "A").
			MustEdge(topology.StartNode, "B").
			MustEdge("A", "C").
			MustEdge("B", "C").
			MustEdge("C", topology.EndNode)
	default:
		panic("unknown runtime graph benchmark shape: " + shape)
	}
}

type benchRuntimeCondition bool

func (c benchRuntimeCondition) Evaluate(
	request runtimegraph.EdgeConditionRequest[benchEvent],
) (bool, error) {
	return bool(c), nil
}
