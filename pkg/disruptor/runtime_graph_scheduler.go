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
	"context"
	"sync"

	"github.com/photowey/disruptor.go/pkg/event"
	topology "github.com/photowey/disruptor.go/pkg/runtimegraph"
	"github.com/photowey/disruptor.go/pkg/runtimevars"
	"github.com/photowey/pool.go/pkg/pool"
)

// The scheduler alone mutates runState. Workers receive a request by value
// and return one result before the ring slot and variable bag can be reused.
type runtimeGraphEventHandler[T any] struct {
	plan           *topology.Plan[T]
	options        runtimeGraphOptions[T]
	executor       pool.Executor
	submissions    chan runtimeGraphNodeTask[T]
	dispatcher     sync.WaitGroup
	runtimeContext *runtimevars.Context[T]
	runState       runtimeGraphRunState[T]
}

func (h *runtimeGraphEventHandler[T]) OnEvent(request event.Request[T]) error {
	if h.executor != nil {
		ctx, cancel := context.WithCancel(request.Context)
		request.Context = ctx
		// Cancel first so blocked siblings and submissions can finish even
		// when a condition, metric sink or exception handler panics.
		defer func() {
			cancel()
			h.runState.drainInFlight()
		}()
	}
	if err := h.prepareRuntimeContext(request); err != nil {
		return err
	}
	request.Runtime = h.runtimeContext
	h.runState.reset(request)

	if err := h.routeEdges(event.Node{}, h.plan.Start); err != nil {
		return err
	}
	if err := h.schedule(); err != nil {
		return err
	}
	return h.finishEvent()
}

func (h *runtimeGraphEventHandler[T]) prepareRuntimeContext(request event.Request[T]) error {
	var variables runtimevars.Variables
	if h.options.provider != nil {
		var err error
		variables, err = h.options.provider.Variables(runtimevars.ProviderRequest[T]{
			Context:   request.Context,
			Event:     request.Event,
			Sequence:  request.Sequence,
			GraphName: h.plan.Name,
		})
		if err != nil {
			return err
		}
	}

	h.runtimeContext.Reset(runtimevars.Request[T]{
		Context:  request.Context,
		Event:    request.Event,
		Sequence: request.Sequence,
	}, h.plan.Name, variables, h.options.resolver)
	return nil
}

func (h *runtimeGraphEventHandler[T]) schedule() error {
	state := &h.runState
	for {
		// The owned pool rejects excess submissions. Keep the remaining
		// frontier local until a worker returns a result.
		for state.hasReady() && (h.submissions != nil || state.inFlight < h.options.workers) {
			if err := state.request.Context.Err(); err != nil {
				return err
			}
			if err := h.submitNode(state.popReady()); err != nil {
				return err
			}
		}
		if state.inFlight == 0 {
			return nil
		}
		if err := h.completeNode(<-state.results); err != nil {
			return err
		}
	}
}

func (h *runtimeGraphEventHandler[T]) completeNode(result runtimeGraphNodeResult[T]) error {
	state := &h.runState
	if h.executor != nil {
		state.inFlight--
	}
	if result.dispatchErr != nil {
		return h.rejectNode(result.index, result.dispatchErr)
	}

	node := &h.plan.NodesByIndex[result.index]
	if result.err != nil {
		switch h.handleNodeFailure(node, result) {
		case event.ExceptionActionContinue:
		case event.ExceptionActionRetry:
			state.pushReady(result.index)
			return nil
		default:
			return result.err
		}
	}
	resetNodeRetry(node.ExceptionHandler, result.request.Sequence)
	h.emitMetric(RuntimeGraphMetric{
		Kind:      metricNodeCompleted,
		GraphName: h.plan.Name,
		Node:      result.request.Node,
		Sequence:  result.request.Sequence,
		Duration:  result.duration,
	})
	return h.routeEdges(result.request.Node, node.Outgoing)
}

func (h *runtimeGraphEventHandler[T]) finishEvent() error {
	kind := metricComplete
	if !h.runState.endReached {
		if h.options.noRouteAction != RuntimeNoRouteActionComplete {
			return h.raiseRuntimeException(h.exception(RuntimeGraphExceptionKindNoRoute, topology.ErrNoRoute))
		}
		kind = metricNoRouteComplete
	}
	h.emitMetric(RuntimeGraphMetric{
		Kind:      kind,
		GraphName: h.plan.Name,
		Sequence:  h.runState.request.Sequence,
	})
	return nil
}
