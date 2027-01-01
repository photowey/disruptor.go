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

package event

import (
	"context"
)

// ExceptionAction defines how a processor should react to a failure.
type ExceptionAction uint8

const (
	// ExceptionActionUnknown is the zero value and should not be returned.
	ExceptionActionUnknown ExceptionAction = iota
	// ExceptionActionHalt stops the processor and reports the error.
	ExceptionActionHalt
	// ExceptionActionContinue advances past the failed sequence.
	ExceptionActionContinue
	// ExceptionActionRetry retries the same sequence without advancing.
	ExceptionActionRetry
)

// ExceptionHandler selects an action for each failed callback. Batch start
// and processor start both call HandleStartException. Custom policies shared
// by processors must synchronize any mutable state they hold.
type ExceptionHandler[T any] interface {
	HandleEventException(request Exception[T]) ExceptionAction
	HandleStartException(request LifecycleException) ExceptionAction
	HandleShutdownException(request LifecycleException) ExceptionAction
}

// Exception reports a failed delivery. Event is the borrowed ring slot
// associated with Sequence and is valid only during the callback.
type Exception[T any] struct {
	Context  context.Context
	Event    *T
	Sequence int64
	Err      error
	Node     Node
}

// LifecycleException reports a processor start, batch start or shutdown failure.
type LifecycleException struct {
	Context context.Context
	Err     error
	Node    Node
}

// NewFatalExceptionHandler returns a handler that halts on every failure.
func NewFatalExceptionHandler[T any]() ExceptionHandler[T] {
	return fixedExceptionHandler[T](ExceptionActionHalt)
}

// NewIgnoreExceptionHandler returns a handler that continues after failures.
func NewIgnoreExceptionHandler[T any]() ExceptionHandler[T] {
	return fixedExceptionHandler[T](ExceptionActionContinue)
}

type fixedExceptionHandler[T any] ExceptionAction

func (h fixedExceptionHandler[T]) HandleEventException(Exception[T]) ExceptionAction {
	return ExceptionAction(h)
}

func (h fixedExceptionHandler[T]) HandleStartException(LifecycleException) ExceptionAction {
	return ExceptionAction(h)
}

func (h fixedExceptionHandler[T]) HandleShutdownException(LifecycleException) ExceptionAction {
	return ExceptionAction(h)
}
