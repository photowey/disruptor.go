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
	"strings"

	"github.com/photowey/disruptor.go/internal/topology"
	"github.com/photowey/disruptor.go/pkg/expression"
)

type runtimeGraphEdge[T any] struct {
	condition         EdgeCondition[T]
	conditionLabel    string
	compiledCondition expression.BoolExpression
}

// RuntimeEdgeOption configures one runtime graph edge.
type RuntimeEdgeOption[T any] func(config *runtimeEdgeConfig[T]) error

type runtimeEdgeConfig[T any] struct {
	condition      EdgeCondition[T]
	conditionLabel string
	expression     expression.Expression
	hasExpression  bool
}

// WhenCondition sets a typed runtime graph edge condition.
func WhenCondition[T any](condition EdgeCondition[T]) RuntimeEdgeOption[T] {
	return func(config *runtimeEdgeConfig[T]) error {
		if condition == nil {
			return fmt.Errorf("%w: runtime edge condition is nil", ErrInvalid)
		}

		config.condition = condition
		config.conditionLabel = "custom"
		config.hasExpression = false
		return nil
	}
}

// WhenExpression sets an expression runtime graph edge condition.
func WhenExpression[T any](runtimeExpression expression.Expression) RuntimeEdgeOption[T] {
	return func(config *runtimeEdgeConfig[T]) error {
		if strings.TrimSpace(string(runtimeExpression)) == "" {
			return fmt.Errorf("%w: runtime edge expression is empty", ErrInvalid)
		}

		config.expression = runtimeExpression
		config.conditionLabel = string(runtimeExpression)
		config.hasExpression = true
		config.condition = nil
		return nil
	}
}

// Edge registers a conditional runtime graph edge.
func (g *RuntimeGraph[T]) Edge(
	from string,
	to string,
	opts ...RuntimeEdgeOption[T],
) error {
	if g == nil {
		return fmt.Errorf("%w: runtime graph is nil", ErrInvalid)
	}

	normalizedFrom, err := normalizeGraphName("node", from)
	if err != nil {
		return err
	}
	normalizedTo, err := normalizeGraphName("node", to)
	if err != nil {
		return err
	}

	config := runtimeEdgeConfig[T]{
		condition:      runtimeTrueCondition[T]{},
		conditionLabel: "true",
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&config); err != nil {
			return fmt.Errorf("applying runtime edge option: %w", err)
		}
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
		return fmt.Errorf("%w: runtime graph %s: %v", ErrInvalid, g.name, err)
	}

	var compiled expression.BoolExpression
	if config.hasExpression {
		compiled, err = g.compiler.Compile(config.expression)
		if err != nil {
			return fmt.Errorf("compiling runtime edge expression: %w", err)
		}
	}

	g.edges[key] = &runtimeGraphEdge[T]{
		condition:         config.condition,
		conditionLabel:    config.conditionLabel,
		compiledCondition: compiled,
	}

	return nil
}

// MustEdge registers a runtime graph edge or panics.
func (g *RuntimeGraph[T]) MustEdge(
	from string,
	to string,
	opts ...RuntimeEdgeOption[T],
) *RuntimeGraph[T] {
	if err := g.Edge(from, to, opts...); err != nil {
		panic(err)
	}

	return g
}
