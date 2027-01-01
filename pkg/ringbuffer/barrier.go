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

package ringbuffer

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/photowey/disruptor.go/pkg/metrics"
	"github.com/photowey/disruptor.go/pkg/sequence"
	"github.com/photowey/disruptor.go/pkg/wait"
)

// Barrier waits for available sequences and supports cooperative alerts.
type Barrier interface {
	WaitFor(ctx context.Context, sequence int64) (int64, error)
	Cursor() int64
	Alert()
	ClearAlert()
	CheckAlert() error
	Alerted() bool
}

type processingBarrier struct {
	cursor            *sequence.Sequence
	dependentSequence sequence.Reader
	waitStrategy      wait.Strategy
	metrics           metrics.Sink
	alerted           atomic.Bool
}

func newProcessingBarrier(
	cursor *sequence.Sequence,
	waitStrategy wait.Strategy,
	metrics metrics.Sink,
	dependencies ...*sequence.Sequence,
) *processingBarrier {
	return &processingBarrier{
		cursor:            cursor,
		dependentSequence: sequence.NewMinimumReader(dependencies...),
		waitStrategy:      waitStrategy,
		metrics:           metrics,
	}
}

func (b *processingBarrier) WaitFor(ctx context.Context, sequenceValue int64) (int64, error) {
	for {
		if err := ctx.Err(); err != nil {
			return sequence.InitialValue, err
		}
		if err := b.CheckAlert(); err != nil {
			return sequence.InitialValue, err
		}

		available := b.Cursor()
		if available >= sequenceValue {
			return available, nil
		}

		var started time.Time
		if b.metrics != nil {
			started = time.Now()
		}
		available, err := b.waitStrategy.WaitFor(wait.Request{
			Context:           ctx,
			RequestedSequence: sequenceValue,
			CursorSequence:    b.cursor,
			DependentSequence: b.dependentSequence,
			Barrier:           b,
		})
		b.waitMetric(sequenceValue, available, started, err)
		if err != nil {
			return sequence.InitialValue, err
		}
	}
}

func (b *processingBarrier) Cursor() int64 {
	published := b.cursor.Value()
	if b.dependentSequence == nil {
		return published
	}
	return min(published, b.dependentSequence.Value())
}

func (b *processingBarrier) Alert() {
	b.alerted.Store(true)
	b.waitStrategy.SignalAll()
}

func (b *processingBarrier) ClearAlert() {
	b.alerted.Store(false)
}

func (b *processingBarrier) CheckAlert() error {
	if b.Alerted() {
		return ErrAlerted
	}

	return nil
}

func (b *processingBarrier) Alerted() bool {
	return b.alerted.Load()
}

func (b *processingBarrier) waitMetric(
	requestedSequence int64,
	availableSequence int64,
	started time.Time,
	err error,
) {
	if b.metrics == nil {
		return
	}

	b.metrics.OnWait(metrics.WaitMetric{
		RequestedSequence: requestedSequence,
		AvailableSequence: availableSequence,
		Duration:          time.Since(started),
		Strategy:          "wait",
		Err:               err,
	})
}
