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

	topology "github.com/photowey/disruptor.go/pkg/runtimegraph"
	"github.com/photowey/disruptor.go/pkg/runtimevars"
	"github.com/photowey/pool.go/pkg/pool"
)

// RuntimeNoRouteAction determines how a no-route runtime graph outcome is handled.
type RuntimeNoRouteAction uint8

const (
	// RuntimeNoRouteActionHalt stops the processor and reports runtimegraph.ErrNoRoute.
	RuntimeNoRouteActionHalt RuntimeNoRouteAction = iota
	// RuntimeNoRouteActionComplete completes the event without error.
	RuntimeNoRouteActionComplete
)

// RuntimeGraphOption configures runtime graph registration.
type RuntimeGraphOption[T any] func(options *runtimeGraphOptions[T]) error

type runtimeGraphOptions[T any] struct {
	exceptionHandler RuntimeGraphExceptionHandler[T]
	noRouteAction    RuntimeNoRouteAction
	workers          int
	executor         pool.Executor
	provider         runtimevars.Provider[T]
	resolver         runtimevars.Resolver[T]
	metricsSink      RuntimeGraphMetricsSink
}

// WithRuntimeGraphExceptionHandler sets the runtime graph failure handler.
func WithRuntimeGraphExceptionHandler[T any](
	handler RuntimeGraphExceptionHandler[T],
) RuntimeGraphOption[T] {
	return func(options *runtimeGraphOptions[T]) error {
		if handler == nil {
			return fmt.Errorf("%w: runtime graph exception handler is nil", topology.ErrInvalid)
		}

		options.exceptionHandler = handler
		return nil
	}
}

// WithRuntimeGraphWorkers selects the graph-owned worker count. One worker
// runs inline. Supplying an executor as well fails registration.
func WithRuntimeGraphWorkers[T any](workers int) RuntimeGraphOption[T] {
	return func(options *runtimeGraphOptions[T]) error {
		if workers < 1 {
			return fmt.Errorf("%w: runtime graph workers must be positive", topology.ErrInvalid)
		}

		options.workers = workers
		return nil
	}
}

// WithRuntimeGraphExecutor delegates node work to a caller-owned executor.
// Execute must honor cancellation while blocked and complete every accepted
// task through Run or CancelQueued. The caller shuts down the executor after Wait.
func WithRuntimeGraphExecutor[T any](
	executor pool.Executor,
) RuntimeGraphOption[T] {
	return func(options *runtimeGraphOptions[T]) error {
		if executor == nil {
			return fmt.Errorf("%w: runtime graph executor is nil", topology.ErrInvalid)
		}

		options.executor = executor
		return nil
	}
}

// WithRuntimeGraphNoRouteAction configures the runtime graph no-route action.
func WithRuntimeGraphNoRouteAction[T any](
	action RuntimeNoRouteAction,
) RuntimeGraphOption[T] {
	return func(options *runtimeGraphOptions[T]) error {
		switch action {
		case RuntimeNoRouteActionHalt, RuntimeNoRouteActionComplete:
			options.noRouteAction = action
			return nil
		default:
			return fmt.Errorf("%w: invalid runtime graph no-route action", topology.ErrInvalid)
		}
	}
}

// WithRuntimeGraphVariablesProvider supplies variables once per event, before
// evaluating the entry edges. A provider error terminates the scheduler.
func WithRuntimeGraphVariablesProvider[T any](
	provider runtimevars.Provider[T],
) RuntimeGraphOption[T] {
	return func(options *runtimeGraphOptions[T]) error {
		options.provider = provider
		return nil
	}
}

// WithRuntimeGraphEventValueResolver sets the event value resolver.
func WithRuntimeGraphEventValueResolver[T any](
	resolver runtimevars.Resolver[T],
) RuntimeGraphOption[T] {
	return func(options *runtimeGraphOptions[T]) error {
		options.resolver = resolver
		return nil
	}
}

// WithRuntimeGraphMetricsSink overrides the ring buffer sink for graph metrics.
// When nil, the scheduler uses the ring sink if it implements RuntimeGraphMetricsSink.
func WithRuntimeGraphMetricsSink[T any](
	sink RuntimeGraphMetricsSink,
) RuntimeGraphOption[T] {
	return func(options *runtimeGraphOptions[T]) error {
		options.metricsSink = sink
		return nil
	}
}

func resolveRuntimeGraphOptions[T any](opts []RuntimeGraphOption[T]) (runtimeGraphOptions[T], error) {
	options := runtimeGraphOptions[T]{
		exceptionHandler: NewFatalRuntimeGraphExceptionHandler[T](),
		noRouteAction:    RuntimeNoRouteActionHalt,
		resolver:         runtimevars.NewReflectionResolver[T](),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&options); err != nil {
			return options, fmt.Errorf("applying runtime graph option: %w", err)
		}
	}
	// Only explicit worker counts conflict with a caller-owned executor.
	if options.workers > 0 && options.executor != nil {
		return options, fmt.Errorf(
			"%w: runtime graph workers and executor cannot both be configured",
			topology.ErrInvalid,
		)
	}
	if options.workers == 0 {
		options.workers = 1
	}
	return options, nil
}
