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
	"errors"
	"sync"
)

// RetryExceptionHandler tracks a retry budget per sequence. Methods are safe
// for concurrent use, but consumers sharing an instance share attempt counts.
// Use Clone for independent consumers of the same sequence.
type RetryExceptionHandler[T any] struct {
	mu              sync.Mutex
	maxRetries      int
	exhaustedAction ExceptionAction
	attempts        map[int64]int
}

// NewRetryExceptionHandler permits maxRetries attempts after the initial
// delivery. The exhausted action must be ExceptionActionHalt or
// ExceptionActionContinue. Lifecycle failures always halt.
func NewRetryExceptionHandler[T any](
	maxRetries int,
	exhaustedAction ExceptionAction,
) (*RetryExceptionHandler[T], error) {
	if maxRetries < 0 {
		return nil, errors.New("event: max retries must be non-negative")
	}
	if exhaustedAction != ExceptionActionHalt && exhaustedAction != ExceptionActionContinue {
		return nil, errors.New("event: invalid exhausted retry action")
	}

	return &RetryExceptionHandler[T]{
		maxRetries:      maxRetries,
		exhaustedAction: exhaustedAction,
	}, nil
}

// Clone returns the same retry policy with an independent attempt budget.
func (h *RetryExceptionHandler[T]) Clone() *RetryExceptionHandler[T] {
	return &RetryExceptionHandler[T]{
		maxRetries:      h.maxRetries,
		exhaustedAction: h.exhaustedAction,
	}
}

// HandleEventException returns retry until the configured retry budget is exhausted.
func (h *RetryExceptionHandler[T]) HandleEventException(
	request Exception[T],
) ExceptionAction {
	h.mu.Lock()
	defer h.mu.Unlock()

	attempts := h.attempts[request.Sequence]
	if attempts < h.maxRetries {
		if h.attempts == nil {
			h.attempts = make(map[int64]int)
		}
		h.attempts[request.Sequence] = attempts + 1
		return ExceptionActionRetry
	}

	delete(h.attempts, request.Sequence)
	return h.exhaustedAction
}

// HandleStartException halts processors when lifecycle start fails.
func (h *RetryExceptionHandler[T]) HandleStartException(
	LifecycleException,
) ExceptionAction {
	return ExceptionActionHalt
}

// HandleShutdownException halts processors when lifecycle shutdown fails.
func (h *RetryExceptionHandler[T]) HandleShutdownException(
	LifecycleException,
) ExceptionAction {
	return ExceptionActionHalt
}

// ResetRetry clears retry state after a sequence succeeds.
func (h *RetryExceptionHandler[T]) ResetRetry(sequence int64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	delete(h.attempts, sequence)
}
