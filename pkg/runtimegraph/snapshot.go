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

package runtimegraph

import (
	"maps"

	"github.com/photowey/disruptor.go/internal/topology"
	"github.com/photowey/disruptor.go/pkg/graph"
)

// RuntimeGraphSnapshot is a handler-free view of a runtime graph.
type RuntimeGraphSnapshot struct {
	Name    string
	Frozen  bool
	Nodes   []graph.NodeSnapshot
	Edges   []RuntimeGraphEdgeSnapshot
	Sources []string
	Leaves  []string
	Entries []string
	Exits   []string
}

// RuntimeGraphEdgeSnapshot describes one runtime graph routing edge.
type RuntimeGraphEdgeSnapshot struct {
	From      string
	To        string
	Condition string
}

// Snapshot returns a deterministic, defensive runtime graph snapshot.
func (g *RuntimeGraph[T]) Snapshot() RuntimeGraphSnapshot {
	if g == nil {
		return RuntimeGraphSnapshot{}
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	return g.snapshotLocked(topology.Inspect(g.nodes, g.edges))
}

func (g *RuntimeGraph[T]) snapshotLocked(layout topology.Layout) RuntimeGraphSnapshot {
	if len(layout.Nodes) == 0 {
		return RuntimeGraphSnapshot{
			Name:   g.name,
			Frozen: g.frozen,
			Nodes:  []graph.NodeSnapshot{},
		}
	}

	nodes := make([]graph.NodeSnapshot, 0, len(layout.Nodes)+2)
	nodes = append(nodes, graph.NodeSnapshot{
		Name:  graph.StartNode,
		Label: graph.StartNode,
	})
	for _, name := range layout.Nodes {
		node := g.nodes[name]
		nodes = append(nodes, graph.NodeSnapshot{
			Name:     name,
			Label:    node.label,
			Metadata: maps.Clone(node.metadata),
		})
	}
	nodes = append(nodes, graph.NodeSnapshot{
		Name:  graph.EndNode,
		Label: graph.EndNode,
	})

	edges := make([]RuntimeGraphEdgeSnapshot, len(layout.Edges))
	for i, edge := range layout.Edges {
		edges[i] = RuntimeGraphEdgeSnapshot{
			From:      edge.From,
			To:        edge.To,
			Condition: g.edges[edge].conditionLabel,
		}
	}

	return RuntimeGraphSnapshot{
		Name:    g.name,
		Frozen:  g.frozen,
		Nodes:   nodes,
		Edges:   edges,
		Sources: layout.Sources,
		Leaves:  layout.Leaves,
		Entries: layout.Entries,
		Exits:   layout.Exits,
	}
}
