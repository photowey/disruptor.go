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
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/pool.go/pkg/pool"
)

const runtimeExecutorShutdownTimeout = time.Second

func (h *runtimeGraphEventHandler[T]) OnStart(context.Context) error {
	if h.options.executor != nil {
		h.executor = h.options.executor
		// Execute may block. Dispatch separately so the scheduler can
		// observe a sibling failure and cancel the pending submission.
		h.submissions = make(chan runtimeGraphNodeTask[T])
		h.dispatcher.Go(func() {
			for task := range h.submissions {
				submission := &externalSubmission[T]{
					task: task,
				}
				submission.execute(h.executor)
			}
		})
	} else if h.options.workers > 1 {
		executor, err := pool.NewFixed(
			h.options.workers,
			pool.WithQueueSize(h.options.workers),
			pool.WithRejectPolicy(pool.RejectPolicyReject),
			pool.WithName(h.plan.Name),
		)
		if err != nil {
			return err
		}
		h.executor = executor
	}
	if h.executor != nil {
		h.runState.results = make(chan runtimeGraphNodeResult[T], len(h.plan.NodesByIndex))
	}
	return nil
}

func (h *runtimeGraphEventHandler[T]) OnShutdown(context.Context) error {
	if h.submissions != nil {
		close(h.submissions)
		h.dispatcher.Wait()
		return nil
	}
	if h.executor == nil {
		return nil
	}
	// The processor context may already be canceled when shutdown starts.
	ctx, cancel := context.WithTimeout(context.Background(), runtimeExecutorShutdownTimeout)
	defer cancel()
	return h.executor.Shutdown(ctx)
}

func (h *runtimeGraphEventHandler[T]) submitNode(index int) error {
	node := &h.plan.NodesByIndex[index]
	request := h.runState.request
	request.Node = event.Node{
		GraphName: h.plan.Name,
		NodeName:  node.Name,
		NodeLabel: node.Label,
	}
	h.emitMetric(RuntimeGraphMetric{
		Kind:      metricNodeScheduled,
		GraphName: h.plan.Name,
		Node:      request.Node,
		Sequence:  request.Sequence,
	})
	task := runtimeGraphNodeTask[T]{
		index:   index,
		handler: node.Handler,
		request: request,
		results: h.runState.results,
	}
	if h.executor == nil {
		return h.completeNode(task.execute())
	}
	if h.submissions != nil {
		return h.submitExternal(task)
	}
	if err := h.executor.Execute(pool.ExecuteRequest{
		Context: request.Context,
		Task:    task,
		Name:    node.Name,
	}); err != nil {
		return h.rejectNode(index, err)
	}
	h.runState.inFlight++
	return nil
}

func (h *runtimeGraphEventHandler[T]) submitExternal(task runtimeGraphNodeTask[T]) error {
	for {
		select {
		case h.submissions <- task:
			// Count pending submissions too. Each reports exactly one result,
			// including rejected and canceled tasks.
			h.runState.inFlight++
			return nil
		case result := <-h.runState.results:
			if err := h.completeNode(result); err != nil {
				return err
			}
		case <-task.request.Context.Done():
			return task.request.Context.Err()
		}
	}
}

func (h *runtimeGraphEventHandler[T]) rejectNode(index int, err error) error {
	node := &h.plan.NodesByIndex[index]
	resetNodeRetry(node.ExceptionHandler, h.runState.request.Sequence)
	failure := h.exception(RuntimeGraphExceptionKindExecutor, err)
	failure.NodeName = node.Name
	if err := h.raiseRuntimeException(failure); err != nil {
		return err
	}
	h.skipNode(index)
	return nil
}
