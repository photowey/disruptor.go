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
	"sync"
	"testing"
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/processor"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
)

func TestBatchEventProcessorHandlesPublishedEventsAndAdvancesSequence(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 8)
	done := make(chan struct{})

	var mu sync.Mutex
	handled := make([]int64, 0, 3)
	handler := event.HandlerFunc[longEvent](func(request event.Request[longEvent]) error {
		mu.Lock()
		handled = append(handled, request.Event.Value)
		if request.Sequence == 2 {
			close(done)
		}
		mu.Unlock()

		return nil
	})

	processor, err := processor.NewBatchEventProcessor(
		rb,
		rb.NewBarrier(),
		handler,
	)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	defer processor.Stop()

	publishValues(t, rb, 1, 2, 3)
	waitForSignal(t, done)

	processor.Stop()
	if err := processor.Wait(); err != nil {
		t.Fatalf("wait processor: %v", err)
	}
	if got := processor.Sequence().Value(); got != 2 {
		t.Fatalf("processor sequence = %d, want 2", got)
	}

	mu.Lock()
	defer mu.Unlock()
	expected := []int64{1, 2, 3}
	if len(handled) != len(expected) {
		t.Fatalf("handled length = %d, want %d", len(handled), len(expected))
	}
	for i, value := range expected {
		if handled[i] != value {
			t.Fatalf("handled[%d] = %d, want %d", i, handled[i], value)
		}
	}
}

func TestBatchEventProcessorRemovesGatingSequenceOnExit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 1)
	handler := event.HandlerFunc[longEvent](func(request event.Request[longEvent]) error {
		return nil
	})

	processor, err := processor.NewBatchEventProcessor(rb, rb.NewBarrier(), handler)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}

	processor.Stop()
	if err := processor.Wait(); err != nil {
		t.Fatalf("wait processor: %v", err)
	}

	sequence, err := rb.TryNext()
	if err != nil {
		t.Fatalf("first try next after processor stop: %v", err)
	}
	rb.Publish(sequence)

	if _, err := rb.TryNext(); err != nil {
		t.Fatalf("second try next after processor stop should not be gated: %v", err)
	}
}

func TestBatchEventProcessorSignalsCapacityWaitersAfterAdvancing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 1)
	entered := make(chan struct{})
	release := make(chan struct{})
	handler := event.HandlerFunc[longEvent](func(
		request event.Request[longEvent],
	) error {
		close(entered)
		<-release
		return nil
	})
	processor, err := processor.NewBatchEventProcessor(rb, rb.NewBarrier(), handler)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	defer processor.Stop()

	publishValues(t, rb, 1)
	waitForSignal(t, entered)

	nextResult := make(chan error, 1)
	go func() {
		_, err := rb.Next(ctx)
		nextResult <- err
	}()

	select {
	case err := <-nextResult:
		t.Fatalf("next returned before consumer advanced: %v", err)
	case <-time.After(10 * time.Millisecond):
	}

	close(release)

	select {
	case err := <-nextResult:
		if err != nil {
			t.Fatalf("next after consumer advance: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for capacity waiter")
	}
}

func publishValues(t *testing.T, rb *ringbuffer.RingBuffer[longEvent], values ...int64) {
	t.Helper()

	ctx := context.Background()
	for _, value := range values {
		err := rb.PublishEvent(ctx, event.TranslatorFunc[longEvent](func(request event.TranslateRequest[longEvent]) {
			request.Event.Value = value
		}))
		if err != nil {
			t.Fatalf("publish event: %v", err)
		}
	}
}

func waitForSignal(t *testing.T, done <-chan struct{}) {
	t.Helper()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for signal")
	}
}

type longEvent struct {
	Value int64
}

func newTestRingBuffer(t *testing.T, size int) *ringbuffer.RingBuffer[longEvent] {
	t.Helper()

	rb, err := ringbuffer.New(
		event.FactoryFunc[longEvent](func() longEvent {
			return longEvent{}
		}),
		size,
	)
	if err != nil {
		t.Fatalf("new ring buffer: %v", err)
	}

	return rb
}
