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

import "github.com/photowey/disruptor.go/internal/topology"

// Mermaid renders the runtime graph as a Mermaid flowchart.
func (g *RuntimeGraph[T]) Mermaid() string {
	return g.Snapshot().diagram().Mermaid()
}

// DOT renders the runtime graph as a Graphviz DOT graph.
func (g *RuntimeGraph[T]) DOT() string {
	return g.Snapshot().diagram().DOT()
}

func (s RuntimeGraphSnapshot) diagram() topology.Diagram {
	diagram := topology.Diagram{
		Name:  s.Name,
		Nodes: make([]topology.NodeLabel, len(s.Nodes)),
		Edges: make([]topology.Link, len(s.Edges)),
	}
	for i, node := range s.Nodes {
		diagram.Nodes[i] = topology.NodeLabel{
			Name:  node.Name,
			Label: node.Label,
		}
	}
	for i, edge := range s.Edges {
		diagram.Edges[i] = topology.Link(edge)
	}

	return diagram
}
