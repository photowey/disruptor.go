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

package graph

import (
	"maps"

	"github.com/photowey/disruptor.go/internal/topology"
)

// Snapshot is a handler-free view of a graph.
// Nodes and Edges include explicit virtual START and END terminals for export.
// Sources, Leaves, Entries, and Exits list real handler nodes only.
type Snapshot struct {
	Name    string
	Frozen  bool
	Nodes   []NodeSnapshot
	Edges   []EdgeSnapshot
	Sources []string
	Leaves  []string
	Entries []string
	Exits   []string
}

// NodeSnapshot describes one graph node.
type NodeSnapshot struct {
	Name     string
	Label    string
	Metadata map[string]string
}

// EdgeSnapshot describes one graph dependency edge.
type EdgeSnapshot struct {
	From string
	To   string
}

// Copy returns a deterministic defensive copy of the snapshot.
func (s Snapshot) Copy() Snapshot {
	return copySnapshot(s)
}

// Snapshot returns a deterministic, defensive graph snapshot.
func (g *Graph[T]) Snapshot() Snapshot {
	if g == nil {
		return Snapshot{}
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	return g.snapshotLocked(topology.Inspect(g.nodes, g.edges))
}

func (g *Graph[T]) snapshotLocked(layout topology.Layout) Snapshot {
	if len(layout.Nodes) == 0 {
		return Snapshot{
			Name:    g.name,
			Frozen:  g.frozen,
			Nodes:   []NodeSnapshot{},
			Edges:   []EdgeSnapshot{},
			Sources: []string{},
			Leaves:  []string{},
		}
	}

	nodes := make([]NodeSnapshot, 0, len(layout.Nodes)+2)
	nodes = append(nodes, NodeSnapshot{
		Name:  StartNode,
		Label: StartNode,
	})
	for _, name := range layout.Nodes {
		node := g.nodes[name]
		nodes = append(nodes, NodeSnapshot{
			Name:     name,
			Label:    node.label,
			Metadata: maps.Clone(node.metadata),
		})
	}
	nodes = append(nodes, NodeSnapshot{
		Name:  EndNode,
		Label: EndNode,
	})

	edges := make([]EdgeSnapshot, len(layout.Edges))
	for i, edge := range layout.Edges {
		edges[i] = EdgeSnapshot(edge)
	}

	return Snapshot{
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

// processing returns an independent view of a validated, nonempty snapshot.
func (s Snapshot) processing() Snapshot {
	realEdges := s.Edges[len(s.Entries) : len(s.Edges)-len(s.Exits)]
	return Snapshot{
		Name:    s.Name,
		Frozen:  s.Frozen,
		Nodes:   copyNodes(s.Nodes[1 : len(s.Nodes)-1]),
		Edges:   append([]EdgeSnapshot{}, realEdges...),
		Sources: append([]string(nil), s.Sources...),
		Leaves:  append([]string(nil), s.Leaves...),
	}
}

func copyNodes(nodes []NodeSnapshot) []NodeSnapshot {
	cloned := make([]NodeSnapshot, len(nodes))
	for i, node := range nodes {
		cloned[i] = NodeSnapshot{
			Name:  node.Name,
			Label: node.Label,
		}
		if len(node.Metadata) != 0 {
			cloned[i].Metadata = maps.Clone(node.Metadata)
		}
	}

	return cloned
}

func copySnapshot(snapshot Snapshot) Snapshot {
	return Snapshot{
		Name:    snapshot.Name,
		Frozen:  snapshot.Frozen,
		Nodes:   copyNodes(snapshot.Nodes),
		Edges:   append([]EdgeSnapshot(nil), snapshot.Edges...),
		Sources: append([]string(nil), snapshot.Sources...),
		Leaves:  append([]string(nil), snapshot.Leaves...),
		Entries: append([]string(nil), snapshot.Entries...),
		Exits:   append([]string(nil), snapshot.Exits...),
	}
}
