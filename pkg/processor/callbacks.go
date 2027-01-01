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
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
)

type callbackPhase string

const (
	phaseEvent      callbackPhase = "handler"
	phaseBatchStart callbackPhase = "batch start"
	phaseStart      callbackPhase = "lifecycle start"
	phaseShutdown   callbackPhase = "lifecycle shutdown"
)

type lifecycleCallback = func() error

func (p *BatchEventProcessor[T]) notifyLifecycleStart(ctx context.Context) bool {
	handler, ok := p.handler.(event.LifecycleHandler)
	if !ok {
		return true
	}
	return p.notifyLifecycle(ctx, phaseStart, func() error {
		return handler.OnStart(ctx)
	})
}

func (p *BatchEventProcessor[T]) notifyLifecycleShutdown(ctx context.Context) {
	handler, ok := p.handler.(event.LifecycleHandler)
	if !ok {
		return
	}
	p.notifyLifecycle(ctx, phaseShutdown, func() error {
		return handler.OnShutdown(ctx)
	})
}

func (p *BatchEventProcessor[T]) notifyBatchStart(request event.BatchStartRequest) bool {
	handler, ok := p.handler.(event.BatchStartHandler)
	if !ok {
		return true
	}
	return p.notifyLifecycle(request.Context, phaseBatchStart, func() error {
		return handler.OnBatchStart(request)
	})
}

func (p *BatchEventProcessor[T]) notifyLifecycle(
	ctx context.Context,
	phase callbackPhase,
	invoke lifecycleCallback,
) bool {
	for {
		err := invokeLifecycle(phase, invoke)
		if err == nil {
			return true
		}
		failure := event.LifecycleException{
			Context: ctx,
			Err:     err,
			Node:    p.node,
		}
		var action event.ExceptionAction
		if phase == phaseShutdown {
			action = p.exceptionHandler.HandleShutdownException(failure)
		} else {
			action = p.exceptionHandler.HandleStartException(failure)
		}
		switch action {
		case event.ExceptionActionContinue:
			return true
		case event.ExceptionActionRetry:
			if ctx.Err() == nil {
				continue
			}
			// Cancellation interrupts startup. During shutdown the last
			// failed cleanup attempt still belongs in the terminal error.
			if phase != phaseShutdown {
				return false
			}
		}
		p.storeTerminalErr(err)
		return false
	}
}

func invokeLifecycle(phase callbackPhase, invoke lifecycleCallback) (err error) {
	defer recoverHandlerPanic(phase, &err)
	return invoke()
}

func recoverHandlerPanic(phase callbackPhase, err *error) {
	if recovered := recover(); recovered != nil {
		*err = fmt.Errorf("processor: %s panic: %v", phase, recovered)
	}
}
