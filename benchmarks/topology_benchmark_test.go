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

	topology "github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

func BenchmarkGraphTopology(b *testing.B) {
	for _, shape := range []string{"single_node", "pipeline", "fan_in", "diamond"} {
		b.Run(shape, func(b *testing.B) {
			benchmarkGraphTopology(b, shape)
		})
	}
}

func benchmarkGraphTopology(b *testing.B, shape string) {
	d := newBenchmarkDisruptor[benchEvent](b, ringbuffer.ProducerTypeSingle)
	processors, err := d.HandleGraph(newBenchmarkGraph(b, shape))
	if err != nil {
		b.Fatalf("handle graph: %v", err)
	}

	var leaves []*sequence.Sequence
	for _, name := range processors.Snapshot().Leaves {
		leaf, ok := processors.Sequence(name)
		if !ok || leaf == nil {
			b.Fatalf("missing sequence for leaf %q", name)
		}
		leaves = append(leaves, leaf)
	}
	if len(leaves) == 0 {
		b.Fatal("graph has no leaves")
	}
	benchmarkThroughput(b, d, sequence.NewMinimumReader(leaves...), false)
}

func newBenchmarkGraph(b *testing.B, shape string) *topology.Graph[benchEvent] {
	switch shape {
	case "single_node":
		return topology.Must[benchEvent]("single-node").
			MustNode("A", benchmarkHandler(b, "A", b.N)).
			MustEdge(topology.StartNode, "A").
			MustEdge("A", topology.EndNode)
	case "pipeline":
		return topology.Must[benchEvent]("pipeline").
			MustNode("A", benchmarkHandler(b, "A", b.N)).
			MustNode("B", benchmarkHandler(b, "B", b.N)).
			MustNode("C", benchmarkHandler(b, "C", b.N)).
			MustEdge(topology.StartNode, "A").
			MustEdge("A", "B").
			MustEdge("B", "C").
			MustEdge("C", topology.EndNode)
	case "fan_in":
		graph := topology.Must[benchEvent]("fan-in").
			MustNode("A", benchmarkHandler(b, "A", b.N)).
			MustNode("B", benchmarkHandler(b, "B", b.N)).
			MustNode("C", benchmarkHandler(b, "C", b.N)).
			MustEdge(topology.StartNode, "A").
			MustEdge(topology.StartNode, "B").
			MustEdge("C", topology.EndNode)
		graph.Join("A", "B").MustTo("C")
		return graph
	case "diamond":
		graph := topology.Must[benchEvent]("diamond").
			MustNode("A", benchmarkHandler(b, "A", b.N)).
			MustNode("B", benchmarkHandler(b, "B", b.N)).
			MustNode("C", benchmarkHandler(b, "C", b.N)).
			MustNode("D", benchmarkHandler(b, "D", b.N)).
			MustEdge(topology.StartNode, "A").
			MustEdge("A", "B").
			MustEdge("A", "C")
		graph.Join("B", "C").MustTo("D")
		graph.MustEdge("D", topology.EndNode)
		return graph
	default:
		panic("unknown graph benchmark shape: " + shape)
	}
}
