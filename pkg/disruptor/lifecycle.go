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
	"context"
	"errors"
	"fmt"
)

// Start closes registration and launches each processor once. It returns
// without waiting for handler startup hooks. Wait reports hook failures.
// A launch failure stops peers and still runs cleanup for unstarted gates.
func (d *Disruptor[T]) Start(ctx context.Context) error {
	d.mu.Lock()
	if d.startDone != nil {
		d.mu.Unlock()
		return ErrClosed
	}

	d.startDone = make(chan struct{})
	defer close(d.startDone)
	processors := d.processors
	d.mu.Unlock()

	var startErr error
	for _, processor := range processors {
		if err := processor.Start(ctx); err != nil && startErr == nil {
			// The remaining stopped processors still need to run their exit
			// cleanup so every registered graph can release its gates.
			d.Stop()
			startErr = fmt.Errorf("starting event processor: %w", err)
		}
	}

	return startErr
}

// Stop requests cancellation of all currently registered processors.
// It is safe to repeat. Call Wait to observe completion and cleanup.
func (d *Disruptor[T]) Stop() {
	d.mu.Lock()
	processors := d.processors
	d.mu.Unlock()

	for _, processor := range processors {
		processor.Stop()
	}
}

// Wait waits for any in-progress Start and joins terminal errors from all
// registered processors. The first observed failure stops remaining peers.
func (d *Disruptor[T]) Wait() error {
	d.mu.Lock()
	startDone := d.startDone
	processors := d.processors
	d.mu.Unlock()
	if startDone != nil {
		<-startDone
	}
	if len(processors) == 0 {
		return nil
	}

	if len(processors) == 1 {
		err := processors[0].Wait()
		if err != nil {
			d.Stop()
		}
		return errors.Join(err)
	}

	// Wait concurrently so a blocked peer cannot conceal another's failure.
	results := make(chan error, len(processors))
	for _, p := range processors {
		go func() {
			results <- p.Wait()
		}()
	}
	var failures []error
	for range processors {
		if err := <-results; err != nil {
			if len(failures) == 0 {
				d.Stop()
			}
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}
