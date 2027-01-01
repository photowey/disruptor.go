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

package topology

import (
	"cmp"
	"maps"
	"slices"
)

// Layout holds sorted real nodes and their declared and inferred terminals.
// Edges are ordered by entry, processing, then exit, and by endpoints within
// each group. Each slice belongs to the caller.
type Layout struct {
	Nodes   []string
	Edges   []Edge
	Sources []string
	Leaves  []string
	Entries []string
	Exits   []string
}

// Inspect derives the topology of the registered nodes and checked edges.
// The map values remain private to the builder.
func Inspect[N, E any](nodes map[string]N, edges map[Edge]E) Layout {
	layout := Layout{
		Nodes:   slices.Sorted(maps.Keys(nodes)),
		Edges:   make([]Edge, 0, len(edges)),
		Entries: make([]string, 0),
		Exits:   make([]string, 0),
	}
	incoming := make(map[string]bool, len(nodes))
	outgoing := make(map[string]bool, len(nodes))
	for edge := range edges {
		layout.Edges = append(layout.Edges, edge)
		if edge.From != StartNode && edge.To != EndNode {
			outgoing[edge.From] = true
			incoming[edge.To] = true
		}
	}
	slices.SortFunc(layout.Edges, compareEdges)
	for _, edge := range layout.Edges {
		switch {
		case edge.From == StartNode:
			layout.Entries = append(layout.Entries, edge.To)
		case edge.To == EndNode:
			layout.Exits = append(layout.Exits, edge.From)
		}
	}
	for _, name := range layout.Nodes {
		if !incoming[name] {
			layout.Sources = append(layout.Sources, name)
		}
		if !outgoing[name] {
			layout.Leaves = append(layout.Leaves, name)
		}
	}

	return layout
}

// ProcessingEdges returns the real dependencies within Edges.
func (l Layout) ProcessingEdges() []Edge {
	return l.Edges[len(l.Entries) : len(l.Edges)-len(l.Exits)]
}

func compareEdges(left, right Edge) int {
	if order := cmp.Compare(left.group(), right.group()); order != 0 {
		return order
	}
	if order := cmp.Compare(left.From, right.From); order != 0 {
		return order
	}
	return cmp.Compare(left.To, right.To)
}

func (e Edge) group() int {
	switch {
	case e.From == StartNode:
		return 0
	case e.To == EndNode:
		return 2
	default:
		return 1
	}
}
