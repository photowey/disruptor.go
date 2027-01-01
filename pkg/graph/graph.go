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
	"fmt"
	"sync"

	"github.com/photowey/disruptor.go/internal/topology"
)

const (
	// StartNode is the reserved virtual node name for graph entry points.
	StartNode = topology.StartNode
	// EndNode is the reserved virtual node name for graph exit points.
	EndNode = topology.EndNode
)

// Graph defines a named event processor dependency topology.
type Graph[T any] struct {
	mu sync.RWMutex

	name   string
	nodes  map[string]*graphNode[T]
	edges  map[topology.Edge]struct{}
	frozen bool
}

// New creates a mutable graph builder.
func New[T any](name string) (*Graph[T], error) {
	normalized, err := normalizeGraphName("graph", name)
	if err != nil {
		return nil, err
	}

	return &Graph[T]{
		name:  normalized,
		nodes: make(map[string]*graphNode[T]),
		edges: make(map[topology.Edge]struct{}),
	}, nil
}

// Must creates a graph builder or panics when name is invalid.
func Must[T any](name string) *Graph[T] {
	graph, err := New[T](name)
	if err != nil {
		panic(err)
	}

	return graph
}

// Name returns the graph name.
func (g *Graph[T]) Name() string {
	if g == nil {
		return ""
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	return g.name
}

// Validate checks whether the graph can be scheduled.
func (g *Graph[T]) Validate() error {
	if g == nil {
		return fmt.Errorf("%w: graph is nil", ErrInvalid)
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	_, err := g.validateLocked()
	return err
}

func (g *Graph[T]) validateLocked() (topology.Layout, error) {
	layout := topology.Inspect(g.nodes, g.edges)
	if err := layout.Validate(); err != nil {
		return topology.Layout{}, fmt.Errorf("%w: graph %s: %v", ErrInvalid, g.name, err)
	}

	return layout, nil
}

func normalizeGraphName(kind string, name string) (string, error) {
	return topology.NormalizeName(kind, name, ErrInvalid)
}
