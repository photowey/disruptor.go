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
	"fmt"
	"sync"

	"github.com/photowey/disruptor.go/internal/topology"
	"github.com/photowey/disruptor.go/pkg/expression"
)

// RuntimeGraph defines a conditional event routing topology.
type RuntimeGraph[T any] struct {
	mu sync.RWMutex

	name     string
	nodes    map[string]*runtimeNode[T]
	edges    map[topology.Edge]*runtimeGraphEdge[T]
	compiler expression.Compiler
	frozen   bool
}

// RuntimeGraphOption configures a RuntimeGraph builder.
type RuntimeGraphOption func(config *runtimeGraphConfig) error

type runtimeGraphConfig struct {
	compiler expression.Compiler
}

// WithExpressionCompiler replaces the graph expression compiler.
func WithExpressionCompiler(compiler expression.Compiler) RuntimeGraphOption {
	return func(config *runtimeGraphConfig) error {
		if compiler == nil {
			return fmt.Errorf("%w: runtime expression compiler is nil", ErrInvalid)
		}

		config.compiler = compiler
		return nil
	}
}

// NewRuntimeGraph creates a mutable runtime graph builder.
func NewRuntimeGraph[T any](name string, opts ...RuntimeGraphOption) (*RuntimeGraph[T], error) {
	normalized, err := normalizeGraphName("runtime graph", name)
	if err != nil {
		return nil, err
	}

	config := runtimeGraphConfig{
		compiler: expression.NewCompiler(),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&config); err != nil {
			return nil, fmt.Errorf("applying runtime graph option: %w", err)
		}
	}

	return &RuntimeGraph[T]{
		name:     normalized,
		nodes:    make(map[string]*runtimeNode[T]),
		edges:    make(map[topology.Edge]*runtimeGraphEdge[T]),
		compiler: config.compiler,
	}, nil
}

// MustRuntimeGraph creates a runtime graph builder or panics.
func MustRuntimeGraph[T any](name string, opts ...RuntimeGraphOption) *RuntimeGraph[T] {
	graph, err := NewRuntimeGraph[T](name, opts...)
	if err != nil {
		panic(err)
	}

	return graph
}

// Name returns the runtime graph name.
func (g *RuntimeGraph[T]) Name() string {
	if g == nil {
		return ""
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	return g.name
}

// Validate checks whether the runtime graph can be scheduled.
func (g *RuntimeGraph[T]) Validate() error {
	if g == nil {
		return fmt.Errorf("%w: runtime graph is nil", ErrInvalid)
	}

	g.mu.RLock()
	defer g.mu.RUnlock()

	_, err := g.validateLocked()
	return err
}

func (g *RuntimeGraph[T]) validateLocked() (topology.Layout, error) {
	layout := topology.Inspect(g.nodes, g.edges)
	if err := layout.Validate(); err != nil {
		return topology.Layout{}, fmt.Errorf("%w: runtime graph %s: %v", ErrInvalid, g.name, err)
	}

	return layout, nil
}

func normalizeGraphName(kind string, name string) (string, error) {
	return topology.NormalizeName(kind, name, ErrInvalid)
}
