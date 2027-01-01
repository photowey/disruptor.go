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

	"github.com/photowey/disruptor.go/internal/topology"
)

// Edge registers a dependency from one node to another.
func (g *Graph[T]) Edge(from string, to string) error {
	if g == nil {
		return fmt.Errorf("%w: graph is nil", ErrInvalid)
	}

	normalizedFrom, err := normalizeGraphName("node", from)
	if err != nil {
		return err
	}
	normalizedTo, err := normalizeGraphName("node", to)
	if err != nil {
		return err
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.frozen {
		return ErrFrozen
	}
	key := topology.Edge{
		From: normalizedFrom,
		To:   normalizedTo,
	}
	if err := topology.CheckEdge(g.nodes, key); err != nil {
		return fmt.Errorf("%w: graph %s: %v", ErrInvalid, g.name, err)
	}
	g.edges[key] = struct{}{}

	return nil
}

// MustEdge registers an edge or panics when registration fails.
func (g *Graph[T]) MustEdge(from string, to string) *Graph[T] {
	if err := g.Edge(from, to); err != nil {
		panic(err)
	}

	return g
}
