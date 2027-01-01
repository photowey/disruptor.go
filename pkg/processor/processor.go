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
	"sync"
	"sync/atomic"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

// EventProcessor controls a processor lifecycle and exposes its sequence.
type EventProcessor interface {
	Start(ctx context.Context) error
	Stop()
	Wait() error
	Sequence() *sequence.Sequence
}

// HaltNotifier receives the first terminal error signal during processing.
// A notifier that also implements NotifyExit() receives one callback after
// handler shutdown, including when the processor stopped before startup.
type HaltNotifier interface {
	NotifyHalt()
}

// BatchEventProcessor waits for published events and dispatches batches.
type BatchEventProcessor[T any] struct {
	ringBuffer       *ringbuffer.RingBuffer[T]
	barrier          ringbuffer.Barrier
	handler          event.Handler[T]
	exceptionHandler event.ExceptionHandler[T]
	node             event.Node
	producerGating   bool
	haltAdvances     bool
	haltNotifier     HaltNotifier

	sequence *sequence.Sequence

	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	stopped atomic.Bool

	// Written by run and read only after done closes.
	terminalErr error
}

// NewBatchEventProcessor creates a producer gate for one handler. By default,
// a handler error advances past the failed sequence and stops the processor.
func NewBatchEventProcessor[T any](
	ringBuffer *ringbuffer.RingBuffer[T],
	barrier ringbuffer.Barrier,
	handler event.Handler[T],
	opts ...Option[T],
) (*BatchEventProcessor[T], error) {
	return NewBatchEventProcessorWithConfig(
		ringBuffer,
		barrier,
		handler,
		BatchConfig[T]{
			ProducerGating: true,
			HaltAdvances:   true,
		},
		opts...,
	)
}

// NewBatchEventProcessorWithConfig builds a processor with explicit gate and
// halt behavior. Options override the configured exception handler. A nil
// policy defaults to halting on the first failure.
func NewBatchEventProcessorWithConfig[T any](
	ringBuffer *ringbuffer.RingBuffer[T],
	barrier ringbuffer.Barrier,
	handler event.Handler[T],
	config BatchConfig[T],
	opts ...Option[T],
) (*BatchEventProcessor[T], error) {
	if ringBuffer == nil {
		return nil, fmt.Errorf("processor: ring buffer is nil")
	}
	if barrier == nil {
		return nil, fmt.Errorf("processor: barrier is nil")
	}
	if handler == nil {
		return nil, fmt.Errorf("processor: event handler is nil")
	}

	exceptionHandler, err := resolveExceptionHandler(config.ExceptionHandler, opts)
	if err != nil {
		return nil, err
	}

	processor := &BatchEventProcessor[T]{
		ringBuffer:       ringBuffer,
		barrier:          barrier,
		handler:          handler,
		exceptionHandler: exceptionHandler,
		node:             config.Node,
		producerGating:   config.ProducerGating,
		haltAdvances:     config.HaltAdvances,
		haltNotifier:     config.HaltNotifier,
		sequence:         sequence.New(sequence.InitialValue),
	}
	if processor.producerGating {
		ringBuffer.AddGatingSequences(processor.sequence)
	}

	return processor, nil
}

// Sequence returns the processor's current consumer sequence.
func (p *BatchEventProcessor[T]) Sequence() *sequence.Sequence {
	return p.sequence
}

// RemoveGatingSequence unregisters the processor sequence from producer backpressure.
func (p *BatchEventProcessor[T]) RemoveGatingSequence() {
	if p.ringBuffer == nil || !p.producerGating {
		return
	}
	// The ring wakes producers when a gate is removed.
	p.ringBuffer.RemoveGatingSequence(p.sequence)
}

func (p *BatchEventProcessor[T]) storeSequence(sequenceValue int64) {
	p.sequence.Store(sequenceValue)
	p.signalWaiters()
}

func (p *BatchEventProcessor[T]) signalWaiters() {
	if p.ringBuffer == nil {
		return
	}

	p.ringBuffer.SignalAll()
}
