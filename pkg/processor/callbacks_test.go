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
	"testing"
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/processor"
)

func TestBatchEventProcessorInvokesBatchStartHandler(t *testing.T) {
	rb := newTestRingBuffer(t, 8)
	handler := &batchStartRecordingHandler{
		batches: make(chan event.BatchStartRequest, 1),
		events:  make(chan int64, 3),
	}
	processor, err := processor.NewBatchEventProcessor(rb, rb.NewBarrier(), handler)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}

	const batchSize int64 = 3
	hi, err := rb.NextN(context.Background(), batchSize)
	if err != nil {
		t.Fatalf("next batch: %v", err)
	}
	lo := hi - batchSize + 1
	for sequence := lo; sequence <= hi; sequence++ {
		rb.Get(sequence).Value = sequence
	}
	rb.PublishRange(lo, hi)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}
	defer processor.Stop()

	select {
	case request := <-handler.batches:
		if request.Context == nil {
			t.Fatal("batch start context should be set")
		}
		if request.BatchSize != batchSize {
			t.Fatalf("batch size = %d, want %d", request.BatchSize, batchSize)
		}
		if request.QueueDepth != batchSize {
			t.Fatalf("queue depth = %d, want %d", request.QueueDepth, batchSize)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for batch start")
	}
}

func TestBatchEventProcessorInvokesLifecycleHandler(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rb := newTestRingBuffer(t, 4)
	handler := &lifecycleRecordingHandler{
		started:  make(chan struct{}, 1),
		shutdown: make(chan struct{}, 1),
	}
	processor, err := processor.NewBatchEventProcessor(rb, rb.NewBarrier(), handler)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	if err := processor.Start(ctx); err != nil {
		t.Fatalf("start processor: %v", err)
	}

	waitForSignal(t, handler.started)
	processor.Stop()
	if err := processor.Wait(); err != nil {
		t.Fatalf("wait processor: %v", err)
	}
	waitForSignal(t, handler.shutdown)
}

type batchStartRecordingHandler struct {
	batches chan event.BatchStartRequest
	events  chan int64
}

func (h *batchStartRecordingHandler) OnBatchStart(
	request event.BatchStartRequest,
) error {
	h.batches <- request
	return nil
}

func (h *batchStartRecordingHandler) OnEvent(
	request event.Request[longEvent],
) error {
	h.events <- request.Event.Value
	return nil
}

type lifecycleRecordingHandler struct {
	started  chan struct{}
	shutdown chan struct{}
}

func (h *lifecycleRecordingHandler) OnStart(ctx context.Context) error {
	h.started <- struct{}{}
	return nil
}

func (h *lifecycleRecordingHandler) OnShutdown(ctx context.Context) error {
	h.shutdown <- struct{}{}
	return nil
}

func (h *lifecycleRecordingHandler) OnEvent(
	request event.Request[longEvent],
) error {
	return nil
}
