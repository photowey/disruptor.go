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

package ringbuffer_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

type longEvent struct {
	Value int64
}

func TestBarrierOwnsDependenciesAndTracksTheirProgress(t *testing.T) {
	rb := newTestRingBuffer(t, 4)
	first := sequence.New(0)
	second := sequence.New(1)
	dependencies := []*sequence.Sequence{nil, first, second}
	barrier := rb.NewBarrier(dependencies...)
	dependencies[1] = nil
	if _, err := rb.TryNextN(3); err != nil {
		t.Fatal(err)
	}
	rb.PublishRange(0, 2)
	if got := barrier.Cursor(); got != 0 {
		t.Fatalf("slowest dependency = %d, want 0", got)
	}
	first.Store(4)
	if got := barrier.Cursor(); got != 1 {
		t.Fatalf("next dependency = %d, want 1", got)
	}
	second.Store(4)
	if got := barrier.Cursor(); got != 2 {
		t.Fatalf("publication bound = %d, want 2", got)
	}
}

func TestNewRingBufferRejectsInvalidSizes(t *testing.T) {
	tests := []struct {
		name string
		size int
	}{
		{
			name: "zero",
			size: 0,
		},
		{
			name: "negative",
			size: -1,
		},
		{
			name: "not power of two",
			size: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ringbuffer.New(
				event.FactoryFunc[longEvent](func() longEvent {
					return longEvent{}
				}),
				tt.size,
			)
			if !errors.Is(err, ringbuffer.ErrInvalidBufferSize) {
				t.Fatalf("error = %v, want ErrInvalidBufferSize", err)
			}
		})
	}
}

func TestRingBufferPreallocatesValueSlotsAndReturnsPointers(t *testing.T) {
	var nextValue int64
	rb, err := ringbuffer.New(
		event.FactoryFunc[longEvent](func() longEvent {
			nextValue++
			return longEvent{
				Value: nextValue,
			}
		}),
		4,
	)
	if err != nil {
		t.Fatalf("new ring buffer: %v", err)
	}

	if got := rb.Get(0).Value; got != 1 {
		t.Fatalf("slot 0 value = %d, want 1", got)
	}
	if got := rb.Get(3).Value; got != 4 {
		t.Fatalf("slot 3 value = %d, want 4", got)
	}

	rb.Get(0).Value = 42
	if got := rb.Get(4).Value; got != 42 {
		t.Fatalf("wrapped slot value = %d, want 42", got)
	}
}

func TestNextNReturnsHighSequenceAndPublishRangeAdvancesBarrier(t *testing.T) {
	ctx := context.Background()
	rb := newTestRingBuffer(t, 8)

	hi, err := rb.NextN(ctx, 4)
	if err != nil {
		t.Fatalf("next batch: %v", err)
	}
	if hi != 3 {
		t.Fatalf("high sequence = %d, want 3", hi)
	}

	lo := hi - 4 + 1
	for sequence := lo; sequence <= hi; sequence++ {
		rb.Get(sequence).Value = sequence
	}
	rb.PublishRange(lo, hi)

	barrier := rb.NewBarrier()
	available, err := barrier.WaitFor(ctx, hi)
	if err != nil {
		t.Fatalf("wait for published range: %v", err)
	}
	if available != hi {
		t.Fatalf("available sequence = %d, want %d", available, hi)
	}
}

func TestRingBufferSingleProducerOptionPublishesEvents(t *testing.T) {
	ctx := context.Background()
	rb, err := ringbuffer.New(
		event.FactoryFunc[longEvent](func() longEvent {
			return longEvent{}
		}),
		8,
		ringbuffer.WithProducerType(ringbuffer.ProducerTypeSingle),
	)
	if err != nil {
		t.Fatalf("new ring buffer: %v", err)
	}

	sequence, err := rb.Next(ctx)
	if err != nil {
		t.Fatalf("next: %v", err)
	}
	rb.Get(sequence).Value = 42
	rb.Publish(sequence)

	barrier := rb.NewBarrier()
	available, err := barrier.WaitFor(ctx, sequence)
	if err != nil {
		t.Fatalf("wait for published sequence: %v", err)
	}
	if available != sequence {
		t.Fatalf("available sequence = %d, want %d", available, sequence)
	}
	if got := rb.Get(sequence).Value; got != 42 {
		t.Fatalf("event value = %d, want 42", got)
	}
}

func TestNewRingBufferRejectsInvalidProducerType(t *testing.T) {
	tests := []struct {
		name         string
		producerType ringbuffer.ProducerType
	}{
		{
			name:         "unknown",
			producerType: ringbuffer.ProducerTypeUnknown,
		},
		{
			name:         "out of range",
			producerType: ringbuffer.ProducerType(99),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ringbuffer.New(
				event.FactoryFunc[longEvent](func() longEvent {
					return longEvent{}
				}),
				8,
				ringbuffer.WithProducerType(tt.producerType),
			)
			if !errors.Is(err, ringbuffer.ErrInvalidSequence) {
				t.Fatalf("error = %v, want ErrInvalidSequence", err)
			}
		})
	}
}

func TestPublishEventPublishesClaimedSequenceWhenTranslatorPanics(t *testing.T) {
	ctx := context.Background()
	rb := newTestRingBuffer(t, 4)

	defer expectTranslatorPanicPublished(t, ctx, rb)

	_ = rb.PublishEvent(ctx, event.TranslatorFunc[longEvent](func(request event.TranslateRequest[longEvent]) {
		request.Event.Value = 7
		panic("translator failed")
	}))
}

func TestTryNextReturnsInsufficientCapacityWhenGatingSequenceBlocks(t *testing.T) {
	rb := newTestRingBuffer(t, 2)
	gating := sequence.New(sequence.InitialValue)
	rb.AddGatingSequences(gating)

	if _, err := rb.TryNext(); err != nil {
		t.Fatalf("first try next: %v", err)
	}
	if _, err := rb.TryNext(); err != nil {
		t.Fatalf("second try next: %v", err)
	}
	if _, err := rb.TryNext(); !errors.Is(err, ringbuffer.ErrInsufficientCapacity) {
		t.Fatalf("third try next error = %v, want ErrInsufficientCapacity", err)
	}

	rb.PublishRange(0, 1)
	gating.Store(0)
	if _, err := rb.TryNext(); err != nil {
		t.Fatalf("try next after gating advances: %v", err)
	}
}

func TestNextReturnsContextErrorWhenCapacityWaitIsCancelled(t *testing.T) {
	rb := newTestRingBuffer(t, 1)
	gating := sequence.New(sequence.InitialValue)
	rb.AddGatingSequences(gating)

	if _, err := rb.Next(context.Background()); err != nil {
		t.Fatalf("first next: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := rb.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled next error = %v, want context.Canceled", err)
	}
}

func TestRemoveGatingSequence(t *testing.T) {
	rb := newTestRingBuffer(t, 1)
	gating := sequence.New(sequence.InitialValue)
	rb.AddGatingSequences(gating)

	if removed := rb.RemoveGatingSequence(gating); !removed {
		t.Fatal("remove gating sequence should return true")
	}
	if removed := rb.RemoveGatingSequence(gating); removed {
		t.Fatal("removing missing gating sequence should return false")
	}

	if _, err := rb.Next(context.Background()); err != nil {
		t.Fatalf("next without gating sequence: %v", err)
	}
	rb.Publish(0)
	if _, err := rb.Next(context.Background()); err != nil {
		t.Fatalf("second next without gating sequence: %v", err)
	}
}

func TestNextUnblocksWhenGatingSequenceIsRemoved(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 1)
	gating := sequence.New(sequence.InitialValue)
	rb.AddGatingSequences(gating)

	if _, err := rb.Next(ctx); err != nil {
		t.Fatalf("first next: %v", err)
	}
	rb.Publish(0)

	result := make(chan error, 1)
	task := ringBufferNextTask{
		ctx:    ctx,
		buffer: rb,
		result: result,
	}
	go task.run()

	select {
	case err := <-result:
		t.Fatalf("next returned before gating sequence was removed: %v", err)
	case <-time.After(10 * time.Millisecond):
	}

	if removed := rb.RemoveGatingSequence(gating); !removed {
		t.Fatal("remove gating sequence should return true")
	}

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("next after gating sequence removal: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for next after gating sequence removal")
	}
}

func newTestRingBuffer(t *testing.T, size int) *ringbuffer.RingBuffer[longEvent] {
	t.Helper()

	return newTestRingBufferWithOptions(t, size)
}

func newTestRingBufferWithOptions(
	t *testing.T,
	size int,
	opts ...ringbuffer.Option,
) *ringbuffer.RingBuffer[longEvent] {
	t.Helper()

	rb, err := ringbuffer.New(
		event.FactoryFunc[longEvent](func() longEvent {
			return longEvent{}
		}),
		size,
		opts...,
	)
	if err != nil {
		t.Fatalf("new ring buffer: %v", err)
	}

	return rb
}

func expectTranslatorPanicPublished(
	t *testing.T,
	ctx context.Context,
	rb *ringbuffer.RingBuffer[longEvent],
) {
	t.Helper()
	recovered := recover()
	if recovered == nil {
		t.Fatal("expected translator panic")
	}

	barrier := rb.NewBarrier()
	available, err := barrier.WaitFor(ctx, 0)
	if err != nil {
		t.Fatalf("wait for panic-published sequence: %v", err)
	}
	if available != 0 {
		t.Fatalf("available sequence = %d, want 0", available)
	}
}

type ringBufferNextTask struct {
	ctx    context.Context
	buffer *ringbuffer.RingBuffer[longEvent]
	result chan<- error
}

func (task ringBufferNextTask) run() {
	_, err := task.buffer.Next(task.ctx)
	task.result <- err
}
