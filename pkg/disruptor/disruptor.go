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
	"fmt"
	"sync"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/processor"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
)

// Disruptor owns a ring buffer and its registered processors. Use New to
// construct it. Register either independent handlers or graphs before Start.
type Disruptor[T any] struct {
	mu sync.Mutex

	ringBuffer *ringbuffer.RingBuffer[T]
	processors []processor.EventProcessor
	mode       consumerMode
	startDone  chan struct{}
}

type consumerMode uint8

const (
	consumerModeUnset consumerMode = iota
	consumerModeFanOut
	consumerModeGraph
)

// New creates a high-level Disruptor facade backed by a ring buffer.
func New[T any](
	factory event.Factory[T],
	size int,
	opts ...ringbuffer.Option,
) (*Disruptor[T], error) {
	ringBuffer, err := ringbuffer.New(factory, size, opts...)
	if err != nil {
		return nil, err
	}

	return &Disruptor[T]{
		ringBuffer: ringBuffer,
	}, nil
}

// RingBuffer returns the underlying ring buffer.
func (d *Disruptor[T]) RingBuffer() *ringbuffer.RingBuffer[T] {
	return d.ringBuffer
}

// HandleEventsWith registers handlers that each receive every event.
func (d *Disruptor[T]) HandleEventsWith(
	handlers ...event.Handler[T],
) ([]processor.EventProcessor, error) {
	return d.HandleEventsWithOptions(handlers)
}

// HandleEventsWithOptions registers one processor per handler. Options apply
// to every processor. Registration rolls back producer gates on failure.
func (d *Disruptor[T]) HandleEventsWithOptions(
	handlers []event.Handler[T],
	opts ...processor.Option[T],
) ([]processor.EventProcessor, error) {
	if len(handlers) == 0 {
		return nil, fmt.Errorf("disruptor: no event handlers")
	}
	for _, handler := range handlers {
		if handler == nil {
			return nil, fmt.Errorf("disruptor: event handler is nil")
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.startDone != nil {
		return nil, ErrClosed
	}
	if d.mode == consumerModeGraph {
		return nil, fmt.Errorf(
			"%w: HandleEventsWith cannot be used after HandleGraph",
			ErrConsumerModeConflict,
		)
	}

	processors := make([]processor.EventProcessor, 0, len(handlers))
	for _, handler := range handlers {
		eventProcessor, err := processor.NewBatchEventProcessor(
			d.ringBuffer,
			d.ringBuffer.NewBarrier(),
			handler,
			opts...,
		)
		if err != nil {
			for _, created := range processors {
				if batchProcessor, ok := created.(*processor.BatchEventProcessor[T]); ok {
					batchProcessor.RemoveGatingSequence()
				}
			}
			return nil, fmt.Errorf("creating batch event processor: %w", err)
		}

		processors = append(processors, eventProcessor)
	}
	d.mode = consumerModeFanOut
	d.processors = append(d.processors, processors...)

	return processors, nil
}

// Both graph variants can share a ring. Validate the mode under d.mu before
// building a plan, as building freezes the caller's graph.
func (d *Disruptor[T]) checkGraphRegistration(method string) error {
	if d.startDone != nil {
		return ErrClosed
	}
	if d.mode == consumerModeFanOut {
		return fmt.Errorf("%w: %s cannot be used after HandleEventsWith", ErrConsumerModeConflict, method)
	}
	return nil
}
