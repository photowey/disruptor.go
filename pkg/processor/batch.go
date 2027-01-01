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

package processor

import (
	"context"
	"errors"
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/runtimevars"
)

type retryResetter interface {
	ResetRetry(sequence int64)
}

func (p *BatchEventProcessor[T]) processEvents(ctx context.Context) {
	next := p.sequence.Value() + 1
	for {
		available, err := p.barrier.WaitFor(ctx, next)
		if err != nil {
			if !p.stopped.Load() && !errors.Is(err, context.Canceled) && !errors.Is(err, ringbuffer.ErrAlerted) {
				p.storeTerminalErr(err)
			}
			return
		}

		size := available - next + 1
		batch := event.BatchStartRequest{
			Context:    ctx,
			BatchSize:  size,
			QueueDepth: size,
			Node:       p.node,
		}
		if !p.notifyBatchStart(batch) {
			return
		}
		p.batchStartMetric(batch)
		for next <= available {
			if !p.processEvent(ctx, next, available) {
				return
			}
			p.storeSequence(next)
			next++
		}
	}
}

// Only successful and explicitly continued events reach the caller's commit.
// A retry retains the same slot and rechecks cancellation before each attempt.
func (p *BatchEventProcessor[T]) processEvent(ctx context.Context, next, available int64) bool {
	for {
		if err := ctx.Err(); err != nil {
			if !p.stopped.Load() && !errors.Is(err, context.Canceled) {
				p.storeTerminalErr(err)
			}
			return false
		}
		request := event.Request[T]{
			Context:    ctx,
			Event:      p.ringBuffer.Get(next),
			Sequence:   next,
			EndOfBatch: next == available,
			Node:       p.node,
			Runtime:    runtimevars.NoopContext{},
		}
		var started time.Time
		if p.ringBuffer.Metrics() != nil {
			started = time.Now()
		}
		err := p.invokeHandler(request)
		p.eventHandledMetric(next, started, err)
		if err == nil {
			p.resetRetryState(next)
			return true
		}
		action := p.exceptionHandler.HandleEventException(event.Exception[T]{
			Context:  ctx,
			Event:    request.Event,
			Sequence: next,
			Err:      err,
			Node:     p.node,
		})
		switch action {
		case event.ExceptionActionContinue:
			return true
		case event.ExceptionActionRetry:
			continue
		default:
			if p.haltAdvances {
				p.storeSequence(next)
			}
			p.storeTerminalErr(err)
			return false
		}
	}
}

func (p *BatchEventProcessor[T]) invokeHandler(request event.Request[T]) (err error) {
	defer recoverHandlerPanic(phaseEvent, &err)

	return p.handler.OnEvent(request)
}

func (p *BatchEventProcessor[T]) resetRetryState(sequenceValue int64) {
	resetter, ok := p.exceptionHandler.(retryResetter)
	if !ok {
		return
	}

	resetter.ResetRetry(sequenceValue)
}
