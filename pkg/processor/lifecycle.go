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

	"github.com/photowey/disruptor.go/pkg/sequence"
)

type exitNotifier interface {
	NotifyExit()
}

// Start launches the processor once. A prior Stop still permits a single
// launch for cleanup but prevents delivery and lifecycle callbacks.
func (p *BatchEventProcessor[T]) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.done != nil {
		p.mu.Unlock()
		return ErrClosed
	}

	processorCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	p.done = make(chan struct{})
	p.sequence.Store(sequence.InitialValue)
	// An earlier graph node can halt while the facade is still starting peers.
	if p.stopped.Load() {
		cancel()
	}
	p.mu.Unlock()
	p.processorStateMetric(processorRunning, nil)
	go p.run(processorCtx)

	return nil
}

// Stop requests the processor to halt and wakes any blocked waits.
func (p *BatchEventProcessor[T]) Stop() {
	if p.stopped.Swap(true) {
		return
	}

	p.mu.Lock()
	cancel := p.cancel
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if p.barrier != nil {
		p.barrier.Alert()
	}
	p.signalWaiters()
}

// Wait blocks through shutdown and gate release. Before Start it returns nil.
// Repeated calls report the same joined processing and shutdown errors.
func (p *BatchEventProcessor[T]) Wait() error {
	p.mu.Lock()
	done := p.done
	p.mu.Unlock()
	if done == nil {
		return nil
	}
	<-done
	return p.terminalErr
}

func (p *BatchEventProcessor[T]) run(ctx context.Context) {
	defer close(p.done)
	defer p.cancel()
	defer p.RemoveGatingSequence()
	if notifier, ok := p.haltNotifier.(exitNotifier); ok {
		defer notifier.NotifyExit()
	}
	defer func() {
		p.processorStateMetric(processorStopped, p.terminalErr)
	}()

	if p.stopped.Load() || !p.notifyLifecycleStart(ctx) {
		return
	}
	defer p.notifyLifecycleShutdown(ctx)

	p.processEvents(ctx)
}

func (p *BatchEventProcessor[T]) storeTerminalErr(err error) {
	if err == nil {
		return
	}

	if p.terminalErr != nil {
		p.terminalErr = errors.Join(p.terminalErr, err)
		return
	}
	p.terminalErr = err
	if p.haltNotifier != nil {
		p.haltNotifier.NotifyHalt()
	}
}
