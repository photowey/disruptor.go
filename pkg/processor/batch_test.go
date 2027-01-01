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

package processor_test

import (
	"context"
	"errors"
	"testing"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/processor"
)

func TestBatchEventProcessorContinuesWhenExceptionHandlerRequestsContinue(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 8)
	handlerErr := errors.New("handler failed")
	done := make(chan struct{})

	handler := event.HandlerFunc[longEvent](func(request event.Request[longEvent]) error {
		if request.Sequence == 0 {
			return handlerErr
		}
		if request.Sequence == 1 {
			close(done)
		}

		return nil
	})

	exceptions := make(chan event.Exception[longEvent], 1)
	processor, err := processor.NewBatchEventProcessor(
		rb,
		rb.NewBarrier(),
		handler,
		processor.WithExceptionHandler[longEvent](continueExceptionHandler[longEvent]{
			events: exceptions,
		}),
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	defer processor.Stop()

	publishValues(t, rb, 10, 20)
	waitForSignal(t, done)

	processor.Stop()
	if err := processor.Wait(); err != nil {
		t.Fatalf("wait processor: %v", err)
	}
	if got := processor.Sequence().Value(); got != 1 {
		t.Fatalf("processor sequence = %d, want 1", got)
	}

	select {
	case exception := <-exceptions:
		if !errors.Is(exception.Err, handlerErr) {
			t.Fatalf("exception error = %v, want handler error", exception.Err)
		}
		if exception.Sequence != 0 {
			t.Fatalf("exception sequence = %d, want 0", exception.Sequence)
		}
	default:
		t.Fatal("expected event exception")
	}
}

func TestBatchEventProcessorDefaultHandlerHaltsOnError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 4)
	handlerErr := errors.New("handler failed")
	handler := event.HandlerFunc[longEvent](func(request event.Request[longEvent]) error {
		return handlerErr
	})

	processor, err := processor.NewBatchEventProcessor(rb, rb.NewBarrier(), handler)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}

	publishValues(t, rb, 99)

	if err := processor.Wait(); !errors.Is(err, handlerErr) {
		t.Fatalf("wait error = %v, want handler error", err)
	}
	if got := processor.Sequence().Value(); got != 0 {
		t.Fatalf("processor sequence = %d, want failed sequence stored", got)
	}
}

func TestRetryExceptionHandlerRetriesUntilSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 4)
	handlerErr := errors.New("handler failed")
	done := make(chan struct{})

	var attempts int
	handler := event.HandlerFunc[longEvent](func(request event.Request[longEvent]) error {
		attempts++
		if attempts <= 2 {
			return handlerErr
		}

		close(done)
		return nil
	})

	retryHandler, err := event.NewRetryExceptionHandler[longEvent](2, event.ExceptionActionHalt)
	if err != nil {
		t.Fatalf("new retry exception handler: %v", err)
	}
	processor, err := processor.NewBatchEventProcessor(
		rb,
		rb.NewBarrier(),
		handler,
		processor.WithExceptionHandler[longEvent](retryHandler),
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	defer processor.Stop()

	publishValues(t, rb, 1)
	waitForSignal(t, done)

	processor.Stop()
	if err := processor.Wait(); err != nil {
		t.Fatalf("wait processor: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestRetryExceptionHandlerHaltsAfterMaxRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 4)
	handlerErr := errors.New("handler failed")

	var attempts int
	handler := event.HandlerFunc[longEvent](func(request event.Request[longEvent]) error {
		attempts++
		return handlerErr
	})

	retryHandler, err := event.NewRetryExceptionHandler[longEvent](1, event.ExceptionActionHalt)
	if err != nil {
		t.Fatalf("new retry exception handler: %v", err)
	}
	processor, err := processor.NewBatchEventProcessor(
		rb,
		rb.NewBarrier(),
		handler,
		processor.WithExceptionHandler[longEvent](retryHandler),
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}

	publishValues(t, rb, 1)
	if err := processor.Wait(); !errors.Is(err, handlerErr) {
		t.Fatalf("wait error = %v, want handler error", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
}

type continueExceptionHandler[T any] struct {
	events chan<- event.Exception[T]
}

func (h continueExceptionHandler[T]) HandleEventException(
	request event.Exception[T],
) event.ExceptionAction {
	h.events <- request
	return event.ExceptionActionContinue
}

func (h continueExceptionHandler[T]) HandleStartException(
	request event.LifecycleException,
) event.ExceptionAction {
	return event.ExceptionActionHalt
}

func (h continueExceptionHandler[T]) HandleShutdownException(
	request event.LifecycleException,
) event.ExceptionAction {
	return event.ExceptionActionHalt
}
