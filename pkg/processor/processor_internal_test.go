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
	"testing"
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

func TestBatchEventProcessorReportsNodeContext(t *testing.T) {
	rb := newInternalProcessorRingBuffer(t, 4)
	requests := make(chan event.Request[internalProcessorEvent], 1)
	handler := internalProcessorHandler{
		handle: func(request event.Request[internalProcessorEvent]) error {
			requests <- request
			return nil
		},
	}

	processor, err := NewBatchEventProcessorWithConfig(
		rb,
		rb.NewBarrier(),
		handler,
		BatchConfig[internalProcessorEvent]{
			ExceptionHandler: event.NewFatalExceptionHandler[internalProcessorEvent](),
			ProducerGating:   true,
			HaltAdvances:     true,
			Node: event.Node{
				GraphName: "orders",
				NodeName:  "persist",
				NodeLabel: "Persist",
			},
		},
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	defer processor.Stop()

	publishInternalProcessorValue(t, rb, 7)

	select {
	case request := <-requests:
		if request.Node.GraphName != "orders" {
			t.Fatalf("graph name = %q, want orders", request.Node.GraphName)
		}
		if request.Node.NodeName != "persist" {
			t.Fatalf("node name = %q, want persist", request.Node.NodeName)
		}
		if request.Node.NodeLabel != "Persist" {
			t.Fatalf("node label = %q, want Persist", request.Node.NodeLabel)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for event request")
	}
}

func TestBatchEventProcessorReportsNodeContextForBatchStartException(t *testing.T) {
	rb := newInternalProcessorRingBuffer(t, 4)
	exceptions := make(chan event.LifecycleException, 1)
	handler := internalProcessorBatchStartHandler{
		batchStart: func(request event.BatchStartRequest) error {
			return errInternalProcessorBatchStartHandler
		},
		handle: func(request event.Request[internalProcessorEvent]) error {
			return nil
		},
	}

	processor, err := NewBatchEventProcessorWithConfig(
		rb,
		rb.NewBarrier(),
		handler,
		BatchConfig[internalProcessorEvent]{
			ExceptionHandler: internalProcessorExceptionHandler{
				handleEvent: func(request event.Exception[internalProcessorEvent]) event.ExceptionAction {
					return event.ExceptionActionHalt
				},
				handleStart: func(request event.LifecycleException) event.ExceptionAction {
					exceptions <- request
					return event.ExceptionActionContinue
				},
				handleShutdown: func(request event.LifecycleException) event.ExceptionAction {
					return event.ExceptionActionHalt
				},
			},
			ProducerGating: true,
			HaltAdvances:   true,
			Node: event.Node{
				GraphName: "orders",
				NodeName:  "validate",
				NodeLabel: "Validate",
			},
		},
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	defer processor.Stop()

	publishInternalProcessorValue(t, rb, 9)

	select {
	case request := <-exceptions:
		if request.Node.GraphName != "orders" {
			t.Fatalf("graph name = %q, want orders", request.Node.GraphName)
		}
		if request.Node.NodeName != "validate" {
			t.Fatalf("node name = %q, want validate", request.Node.NodeName)
		}
		if request.Node.NodeLabel != "Validate" {
			t.Fatalf("node label = %q, want Validate", request.Node.NodeLabel)
		}
		if !errors.Is(request.Err, errInternalProcessorBatchStartHandler) {
			t.Fatalf("request err = %v, want batch start handler error", request.Err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for batch start exception")
	}
}

func TestBatchEventProcessorCanSkipProducerGating(t *testing.T) {
	rb := newInternalProcessorRingBuffer(t, 1)
	_, err := NewBatchEventProcessorWithConfig(
		rb,
		rb.NewBarrier(),
		internalProcessorHandler{},
		BatchConfig[internalProcessorEvent]{
			ExceptionHandler: event.NewFatalExceptionHandler[internalProcessorEvent](),
			ProducerGating:   false,
			HaltAdvances:     true,
		},
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	if _, err := rb.TryNext(); err != nil {
		t.Fatalf("first try next: %v", err)
	}
	rb.Publish(0)
	if _, err := rb.TryNext(); err != nil {
		t.Fatalf("second try next should not be gated: %v", err)
	}
}

func TestBatchEventProcessorGraphHaltDoesNotAdvanceFailedSequence(t *testing.T) {
	rb := newInternalProcessorRingBuffer(t, 4)
	handlerErr := errInternalProcessorHandler
	processor, err := NewBatchEventProcessorWithConfig(
		rb,
		rb.NewBarrier(),
		internalProcessorHandler{
			handle: func(request event.Request[internalProcessorEvent]) error {
				return handlerErr
			},
		},
		BatchConfig[internalProcessorEvent]{
			ExceptionHandler: event.NewFatalExceptionHandler[internalProcessorEvent](),
			ProducerGating:   false,
			HaltAdvances:     false,
		},
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	if err := processor.Start(context.Background()); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	publishInternalProcessorValue(t, rb, 9)

	if err := processor.Wait(); !errors.Is(err, handlerErr) {
		t.Fatalf("wait error = %v, want handler error", err)
	}
	if got := processor.Sequence().Value(); got != sequence.InitialValue {
		t.Fatalf("sequence = %d, want initial value", got)
	}
}

func TestBatchEventProcessorPublicConstructorKeepsV1HaltAdvance(t *testing.T) {
	rb := newInternalProcessorRingBuffer(t, 4)
	handlerErr := errInternalProcessorHandler
	processor, err := NewBatchEventProcessor(
		rb,
		rb.NewBarrier(),
		internalProcessorHandler{
			handle: func(request event.Request[internalProcessorEvent]) error {
				return handlerErr
			},
		},
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	if err := processor.Start(context.Background()); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	publishInternalProcessorValue(t, rb, 11)

	if err := processor.Wait(); !errors.Is(err, handlerErr) {
		t.Fatalf("wait error = %v, want handler error", err)
	}
	if got := processor.Sequence().Value(); got != 0 {
		t.Fatalf("sequence = %d, want failed sequence to advance", got)
	}
}

type internalProcessorBatchStartHandler struct {
	batchStart func(event.BatchStartRequest) error
	handle     func(event.Request[internalProcessorEvent]) error
}

func (h internalProcessorBatchStartHandler) OnBatchStart(
	request event.BatchStartRequest,
) error {
	if h.batchStart == nil {
		return nil
	}

	return h.batchStart(request)
}

func (h internalProcessorBatchStartHandler) OnEvent(
	request event.Request[internalProcessorEvent],
) error {
	if h.handle == nil {
		return nil
	}

	return h.handle(request)
}

func newInternalProcessorRingBuffer(
	t *testing.T,
	size int,
) *ringbuffer.RingBuffer[internalProcessorEvent] {
	t.Helper()

	rb, err := ringbuffer.New(
		event.FactoryFunc[internalProcessorEvent](func() internalProcessorEvent {
			return internalProcessorEvent{}
		}),
		size,
	)
	if err != nil {
		t.Fatalf("new ring buffer: %v", err)
	}

	return rb
}

func publishInternalProcessorValue(
	t *testing.T,
	rb *ringbuffer.RingBuffer[internalProcessorEvent],
	value int64,
) {
	t.Helper()

	err := rb.PublishEvent(
		context.Background(),
		event.TranslatorFunc[internalProcessorEvent](func(
			request event.TranslateRequest[internalProcessorEvent],
		) {
			request.Event.Value = value
		}),
	)
	if err != nil {
		t.Fatalf("publish event: %v", err)
	}
}

type internalProcessorEvent struct {
	Value int64
}

type internalProcessorHandler struct {
	handle func(event.Request[internalProcessorEvent]) error
}

func (h internalProcessorHandler) OnEvent(
	request event.Request[internalProcessorEvent],
) error {
	if h.handle == nil {
		return nil
	}

	return h.handle(request)
}

type internalProcessorExceptionHandler struct {
	handleEvent    func(event.Exception[internalProcessorEvent]) event.ExceptionAction
	handleStart    func(event.LifecycleException) event.ExceptionAction
	handleShutdown func(event.LifecycleException) event.ExceptionAction
}

func (h internalProcessorExceptionHandler) HandleEventException(
	request event.Exception[internalProcessorEvent],
) event.ExceptionAction {
	if h.handleEvent == nil {
		return event.ExceptionActionHalt
	}

	return h.handleEvent(request)
}

func (h internalProcessorExceptionHandler) HandleStartException(
	request event.LifecycleException,
) event.ExceptionAction {
	if h.handleStart == nil {
		return event.ExceptionActionHalt
	}

	return h.handleStart(request)
}

func (h internalProcessorExceptionHandler) HandleShutdownException(
	request event.LifecycleException,
) event.ExceptionAction {
	if h.handleShutdown == nil {
		return event.ExceptionActionHalt
	}

	return h.handleShutdown(request)
}

var errInternalProcessorHandler = errors.New("internal processor handler failed")

var errInternalProcessorBatchStartHandler = errors.New("internal processor batch start failed")
