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
	"fmt"
	"sync/atomic"
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/pool.go/pkg/pool"
)

type runtimeGraphNodeResult[T any] struct {
	index       int
	request     event.Request[T]
	duration    time.Duration
	err         error
	dispatchErr error
	panicked    bool
}

// An executor may panic after handing the task to a worker. Only the first
// of Run, CancelQueued or dispatch failure may take ownership of the event.
type externalSubmission[T any] struct {
	task    runtimeGraphNodeTask[T]
	claimed atomic.Bool
}

func (s *externalSubmission[T]) execute(executor pool.Executor) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.reject(fmt.Errorf("disruptor: executor panic: %v", recovered))
		}
	}()
	if err := executor.Execute(pool.ExecuteRequest{
		Context: s.task.request.Context,
		Task:    s,
		Name:    s.task.request.Node.NodeName,
	}); err != nil {
		s.reject(err)
	}
}

func (s *externalSubmission[T]) reject(err error) {
	if s.claimed.CompareAndSwap(false, true) {
		s.task.results <- runtimeGraphNodeResult[T]{
			index:       s.task.index,
			dispatchErr: err,
		}
	}
}

func (s *externalSubmission[T]) Run(ctx context.Context) {
	if s.claimed.CompareAndSwap(false, true) {
		s.task.Run(ctx)
	}
}

func (s *externalSubmission[T]) CancelQueued(err error) {
	if s.claimed.CompareAndSwap(false, true) {
		s.task.CancelQueued(err)
	}
}

type runtimeGraphNodeTask[T any] struct {
	index   int
	handler event.Handler[T]
	request event.Request[T]
	results chan<- runtimeGraphNodeResult[T]
}

func (t runtimeGraphNodeTask[T]) Run(context.Context) {
	t.results <- t.execute()
}

func (t runtimeGraphNodeTask[T]) execute() runtimeGraphNodeResult[T] {
	started := time.Now()
	err, panicked := invokeRuntimeGraphHandler(t.handler, t.request)
	return runtimeGraphNodeResult[T]{
		index:    t.index,
		request:  t.request,
		duration: time.Since(started),
		err:      err,
		panicked: panicked,
	}
}

func (t runtimeGraphNodeTask[T]) CancelQueued(cause error) {
	t.results <- runtimeGraphNodeResult[T]{
		index:   t.index,
		request: t.request,
		err:     cause,
	}
}

func invokeRuntimeGraphHandler[T any](
	handler event.Handler[T],
	request event.Request[T],
) (err error, panicked bool) {
	defer recoverRuntimeGraphHandlerPanic(&err, &panicked)

	return handler.OnEvent(request), false
}

func recoverRuntimeGraphHandlerPanic(err *error, panicked *bool) {
	if recovered := recover(); recovered != nil {
		*err = fmt.Errorf("disruptor: runtime graph handler panic: %v", recovered)
		*panicked = true
	}
}
