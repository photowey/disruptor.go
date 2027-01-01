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

	"github.com/photowey/disruptor.go/pkg/event"
	topology "github.com/photowey/disruptor.go/pkg/runtimegraph"
	"github.com/photowey/disruptor.go/pkg/runtimevars"
)

// RuntimeGraphExceptionKind classifies runtime graph failures.
type RuntimeGraphExceptionKind uint8

const (
	// RuntimeGraphExceptionKindUnknown is the zero value.
	RuntimeGraphExceptionKindUnknown RuntimeGraphExceptionKind = iota
	// RuntimeGraphExceptionKindHandler reports a handler failure.
	RuntimeGraphExceptionKindHandler
	// RuntimeGraphExceptionKindCondition reports a condition failure.
	RuntimeGraphExceptionKindCondition
	// RuntimeGraphExceptionKindNoRoute reports a no-route outcome.
	RuntimeGraphExceptionKindNoRoute
	// RuntimeGraphExceptionKindPanic reports a recovered panic.
	RuntimeGraphExceptionKindPanic
	// RuntimeGraphExceptionKindExecutor reports an executor dispatch failure.
	RuntimeGraphExceptionKindExecutor
)

// RuntimeGraphExceptionRequest describes a failure in one event. Event and
// Runtime are borrowed for the duration of the callback. Entry conditions have
// no source node, so NodeName is empty and EdgeFrom identifies the entry.
type RuntimeGraphExceptionRequest[T any] struct {
	Context   context.Context
	Event     *T
	Sequence  int64
	GraphName string
	NodeName  string
	EdgeFrom  string
	EdgeTo    string
	Kind      RuntimeGraphExceptionKind
	Cause     error
	Runtime   runtimevars.ContextView
}

// RuntimeGraphExceptionHandler selects a failure action. Continue treats a
// failed condition as false, skips a rejected node, or accepts a handler error.
// Retry applies only to handler failures and recovered handler panics. Other
// failures halt unless the handler explicitly returns Continue.
type RuntimeGraphExceptionHandler[T any] interface {
	HandleRuntimeGraphException(request RuntimeGraphExceptionRequest[T]) event.ExceptionAction
}

// RuntimeGraphExceptionHandlerFunc adapts a function to RuntimeGraphExceptionHandler.
type RuntimeGraphExceptionHandlerFunc[T any] func(
	request RuntimeGraphExceptionRequest[T],
) event.ExceptionAction

// HandleRuntimeGraphException calls the wrapped function.
func (fn RuntimeGraphExceptionHandlerFunc[T]) HandleRuntimeGraphException(
	request RuntimeGraphExceptionRequest[T],
) event.ExceptionAction {
	if fn == nil {
		return event.ExceptionActionHalt
	}

	return fn(request)
}

// NewFatalRuntimeGraphExceptionHandler returns a handler that halts on every failure.
func NewFatalRuntimeGraphExceptionHandler[T any]() RuntimeGraphExceptionHandler[T] {
	return fatalRuntimeGraphExceptionHandler[T]{}
}

type fatalRuntimeGraphExceptionHandler[T any] struct{}

func (fatalRuntimeGraphExceptionHandler[T]) HandleRuntimeGraphException(
	RuntimeGraphExceptionRequest[T],
) event.ExceptionAction {
	return event.ExceptionActionHalt
}

func (h *runtimeGraphEventHandler[T]) handleRuntimeException(
	request RuntimeGraphExceptionRequest[T],
) event.ExceptionAction {
	h.emitMetric(RuntimeGraphMetric{
		Kind:      metricException,
		GraphName: request.GraphName,
		Node: event.Node{
			GraphName: request.GraphName,
			NodeName:  request.NodeName,
		},
		EdgeFrom: request.EdgeFrom,
		EdgeTo:   request.EdgeTo,
		Sequence: request.Sequence,
		Err:      request.Cause,
	})
	if h.options.exceptionHandler == nil {
		return event.ExceptionActionHalt
	}

	action := h.options.exceptionHandler.HandleRuntimeGraphException(request)
	if action == event.ExceptionActionUnknown {
		return event.ExceptionActionHalt
	}

	return action
}

func (h *runtimeGraphEventHandler[T]) raiseRuntimeException(
	request RuntimeGraphExceptionRequest[T],
) error {
	if h.handleRuntimeException(request) == event.ExceptionActionContinue {
		return nil
	}

	return request.Cause
}

func (h *runtimeGraphEventHandler[T]) exception(
	kind RuntimeGraphExceptionKind,
	cause error,
) RuntimeGraphExceptionRequest[T] {
	request := h.runState.request
	return RuntimeGraphExceptionRequest[T]{
		Context:   request.Context,
		Event:     request.Event,
		Sequence:  request.Sequence,
		GraphName: h.plan.Name,
		Kind:      kind,
		Cause:     cause,
		Runtime:   request.Runtime,
	}
}

func (h *runtimeGraphEventHandler[T]) handleNodeFailure(
	node *topology.PlanNode[T],
	result runtimeGraphNodeResult[T],
) event.ExceptionAction {
	if result.panicked || node.ExceptionHandler == nil {
		kind := RuntimeGraphExceptionKindHandler
		if result.panicked {
			kind = RuntimeGraphExceptionKindPanic
		}
		failure := h.exception(kind, result.err)
		failure.NodeName = node.Name
		return h.handleRuntimeException(failure)
	}

	request := result.request
	action := node.ExceptionHandler.HandleEventException(event.Exception[T]{
		Context:  request.Context,
		Event:    request.Event,
		Sequence: request.Sequence,
		Err:      result.err,
		Node:     request.Node,
	})
	h.emitMetric(RuntimeGraphMetric{
		Kind:      metricException,
		GraphName: h.plan.Name,
		Node:      request.Node,
		Sequence:  request.Sequence,
		Err:       result.err,
	})
	return action
}

type nodeRetryResetter interface {
	ResetRetry(sequence int64)
}

func resetNodeRetry[T any](handler event.ExceptionHandler[T], sequence int64) {
	resetter, ok := handler.(nodeRetryResetter)
	if !ok {
		return
	}

	resetter.ResetRetry(sequence)
}
