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

package disruptor

import (
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
	topology "github.com/photowey/disruptor.go/pkg/runtimegraph"
)

func (h *runtimeGraphEventHandler[T]) routeEdges(source event.Node, edges []topology.PlanEdge[T]) error {
	request := h.runState.request
	for _, edge := range edges {
		selected, kind, err := evaluateRuntimeEdge(edge, topology.EdgeConditionRequest[T]{
			Context:   request.Context,
			Event:     request.Event,
			Sequence:  request.Sequence,
			GraphName: h.plan.Name,
			From:      edge.From,
			To:        edge.To,
			Runtime:   request.Runtime,
		})
		if err != nil {
			failure := h.exception(kind, err)
			failure.NodeName = source.NodeName
			failure.EdgeFrom = edge.From
			failure.EdgeTo = edge.To
			if err := h.raiseRuntimeException(failure); err != nil {
				return err
			}
			selected = false
		}
		h.emitMetric(RuntimeGraphMetric{
			Kind:      runtimeGraphEdgeMetricKind(selected),
			GraphName: h.plan.Name,
			Node:      source,
			EdgeFrom:  edge.From,
			EdgeTo:    edge.To,
			Sequence:  request.Sequence,
			Selected:  selected,
		})
		h.resolveInbound(edge.ToIndex, selected)
	}
	return nil
}

func evaluateRuntimeEdge[T any](
	edge topology.PlanEdge[T],
	request topology.EdgeConditionRequest[T],
) (selected bool, kind RuntimeGraphExceptionKind, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			kind = RuntimeGraphExceptionKindPanic
			err = fmt.Errorf("disruptor: condition %s -> %s panic: %v", edge.From, edge.To, recovered)
		}
	}()
	selected, err = edge.Evaluate(request)
	return selected, RuntimeGraphExceptionKindCondition, err
}

// Each predecessor resolves its outgoing edges exactly once, even when
// skipped. A join becomes runnable only when all inbound decisions are known
// and at least one predecessor selected it.
func (h *runtimeGraphEventHandler[T]) resolveInbound(index int, selected bool) {
	if index == topology.VirtualNodeIndex {
		h.runState.endReached = h.runState.endReached || selected
		return
	}

	node := &h.runState.nodes[index]
	node.resolved++
	node.selected = node.selected || selected
	if node.resolved != h.plan.NodesByIndex[index].Incoming {
		return
	}
	if node.selected {
		h.runState.pushReady(index)
		return
	}
	h.skipNode(index)
}

func (h *runtimeGraphEventHandler[T]) skipNode(index int) {
	node := &h.plan.NodesByIndex[index]
	h.emitMetric(RuntimeGraphMetric{
		Kind:      metricNodeSkipped,
		GraphName: h.plan.Name,
		Node: event.Node{
			GraphName: h.plan.Name,
			NodeName:  node.Name,
		},
		Sequence: h.runState.request.Sequence,
	})
	for _, edge := range node.Outgoing {
		h.resolveInbound(edge.ToIndex, false)
	}
}
