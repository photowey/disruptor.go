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
	"maps"

	"github.com/photowey/disruptor.go/internal/topology"
	"github.com/photowey/disruptor.go/pkg/event"
)

type runtimeNode[T any] struct {
	name             string
	handler          event.Handler[T]
	exceptionHandler event.ExceptionHandler[T]
	label            string
	metadata         map[string]string
}

type nodeConfig[T any] struct {
	exceptionHandler event.ExceptionHandler[T]
	label            string
	metadata         map[string]string
}

// RuntimeNodeOption configures one runtime graph node.
type RuntimeNodeOption[T any] func(config *nodeConfig[T]) error

// WithNodeExceptionHandler sets the exception handler for one runtime graph node.
func WithNodeExceptionHandler[T any](handler event.ExceptionHandler[T]) RuntimeNodeOption[T] {
	return func(config *nodeConfig[T]) error {
		if handler == nil {
			return fmt.Errorf("%w: runtime node exception handler is nil", ErrInvalid)
		}

		config.exceptionHandler = handler
		return nil
	}
}

// WithNodeLabel sets the display label for one runtime graph node.
func WithNodeLabel[T any](label string) RuntimeNodeOption[T] {
	return func(config *nodeConfig[T]) error {
		normalized, err := normalizeGraphName("node label", label)
		if err != nil {
			return err
		}

		config.label = normalized
		return nil
	}
}

// WithNodeMetadata adds one metadata key-value pair to a runtime graph node.
func WithNodeMetadata[T any](key string, value string) RuntimeNodeOption[T] {
	return func(config *nodeConfig[T]) error {
		normalizedKey, err := normalizeGraphName("metadata key", key)
		if err != nil {
			return err
		}
		normalizedValue, err := normalizeGraphName("metadata value", value)
		if err != nil {
			return err
		}

		if config.metadata == nil {
			config.metadata = make(map[string]string)
		}
		config.metadata[normalizedKey] = normalizedValue
		return nil
	}
}

// Node registers a runtime graph handler node.
func (g *RuntimeGraph[T]) Node(
	name string,
	handler event.Handler[T],
	opts ...RuntimeNodeOption[T],
) error {
	if g == nil {
		return fmt.Errorf("%w: runtime graph is nil", ErrInvalid)
	}
	if handler == nil {
		return fmt.Errorf("%w: runtime graph %s: node handler is nil", ErrInvalid, g.Name())
	}

	normalized, err := normalizeGraphName("node", name)
	if err != nil {
		return err
	}
	if normalized == topology.StartNode || normalized == topology.EndNode {
		return fmt.Errorf(
			"%w: runtime graph %s: node name %s is reserved",
			ErrInvalid,
			g.Name(),
			normalized,
		)
	}

	config := nodeConfig[T]{
		label: normalized,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&config); err != nil {
			return fmt.Errorf("applying runtime node option: %w", err)
		}
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.frozen {
		return ErrFrozen
	}
	if _, exists := g.nodes[normalized]; exists {
		return fmt.Errorf(
			"%w: runtime graph %s: node %s already exists",
			ErrInvalid,
			g.name,
			normalized,
		)
	}

	g.nodes[normalized] = &runtimeNode[T]{
		name:             normalized,
		handler:          handler,
		exceptionHandler: config.exceptionHandler,
		label:            config.label,
		metadata:         maps.Clone(config.metadata),
	}

	return nil
}

// MustNode registers a runtime graph node or panics.
func (g *RuntimeGraph[T]) MustNode(
	name string,
	handler event.Handler[T],
	opts ...RuntimeNodeOption[T],
) *RuntimeGraph[T] {
	if err := g.Node(name, handler, opts...); err != nil {
		panic(err)
	}

	return g
}
