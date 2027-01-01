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

	"github.com/photowey/disruptor.go/internal/topology"
	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/expression"
	"github.com/photowey/disruptor.go/pkg/graph"
)

// VirtualNodeIndex marks START/END virtual nodes in indexed scheduling fields.
const VirtualNodeIndex = -1

// Plan is an immutable scheduling view of a validated runtime graph.
type Plan[T any] struct {
	Name         string
	Snapshot     RuntimeGraphSnapshot
	Nodes        map[string]*PlanNode[T]
	NodesByIndex []PlanNode[T]
	Start        []PlanEdge[T]
}

// PlanNode describes one real handler node in a runtime graph plan.
type PlanNode[T any] struct {
	Index            int
	Name             string
	Handler          event.Handler[T]
	ExceptionHandler event.ExceptionHandler[T]
	Label            string
	Incoming         int
	Outgoing         []PlanEdge[T]
}

// PlanEdge describes one runtime graph routing edge.
type PlanEdge[T any] struct {
	From              string
	To                string
	FromIndex         int
	ToIndex           int
	Condition         EdgeCondition[T]
	CompiledCondition expression.BoolExpression
}

// Evaluate returns whether the edge is selected for the current event.
func (e PlanEdge[T]) Evaluate(request EdgeConditionRequest[T]) (bool, error) {
	if e.CompiledCondition != nil {
		return e.CompiledCondition.EvaluateBool(expression.Request{
			Context:   request.Context,
			Variables: request.Runtime.Variables(),
		})
	}
	if e.Condition == nil {
		return true, nil
	}

	return e.Condition.Evaluate(request)
}

// BuildPlan validates, freezes, and returns a scheduling plan.
func (g *RuntimeGraph[T]) BuildPlan() (*Plan[T], error) {
	if g == nil {
		return nil, fmt.Errorf("%w: runtime graph is nil", ErrInvalid)
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if g.frozen {
		return nil, ErrHandled
	}
	layout, err := g.validateLocked()
	if err != nil {
		return nil, err
	}
	g.frozen = true

	plan := &Plan[T]{
		Name:         g.name,
		Snapshot:     g.snapshotLocked(layout),
		Nodes:        make(map[string]*PlanNode[T], len(layout.Nodes)),
		NodesByIndex: make([]PlanNode[T], len(layout.Nodes)),
		Start:        make([]PlanEdge[T], 0, len(layout.Entries)),
	}
	for index, name := range layout.Nodes {
		node := g.nodes[name]
		exceptionHandler := node.exceptionHandler
		if retry, ok := exceptionHandler.(*event.RetryExceptionHandler[T]); ok {
			exceptionHandler = retry.Clone()
		}
		plan.NodesByIndex[index] = PlanNode[T]{
			Index:            index,
			Name:             node.name,
			Handler:          node.handler,
			ExceptionHandler: exceptionHandler,
			Label:            node.label,
		}
		plan.Nodes[name] = &plan.NodesByIndex[index]
	}
	plan.connect(layout.Edges, g.edges)
	return plan, nil
}

// The validated layout orders destinations within each source. Only leaves
// have an END edge, so no outgoing list needs a second sort.
func (p *Plan[T]) connect(keys []topology.Edge, edges map[topology.Edge]*runtimeGraphEdge[T]) {
	for _, key := range keys {
		edge := edges[key]
		planEdge := PlanEdge[T]{
			From:              key.From,
			To:                key.To,
			FromIndex:         planIndex(p.Nodes, key.From),
			ToIndex:           planIndex(p.Nodes, key.To),
			Condition:         edge.condition,
			CompiledCondition: edge.compiledCondition,
		}
		if key.From == graph.StartNode {
			p.Start = append(p.Start, planEdge)
		} else {
			node := &p.NodesByIndex[planEdge.FromIndex]
			node.Outgoing = append(node.Outgoing, planEdge)
		}
		if key.To != graph.EndNode {
			p.NodesByIndex[planEdge.ToIndex].Incoming++
		}
	}
}

func planIndex[T any](nodes map[string]*PlanNode[T], name string) int {
	if node := nodes[name]; node != nil {
		return node.Index
	}

	return VirtualNodeIndex
}
