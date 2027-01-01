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
	"testing/synctest"

	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

func TestMultiProducerProtectsUnpublishedSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rb := newTestRingBuffer(t, 2)
		hi, err := rb.TryNextN(2)
		if err != nil {
			t.Fatal(err)
		}
		rb.Publish(hi)
		if _, err := rb.TryNext(); !errors.Is(err, ringbuffer.ErrInsufficientCapacity) {
			t.Fatalf("wrapped over unpublished slot: %v", err)
		}
		gate := sequence.New(hi)
		rb.AddGatingSequences(gate)
		if _, err := rb.TryNextN(2); !errors.Is(err, ringbuffer.ErrInsufficientCapacity) {
			t.Fatalf("advanced gate bypassed publication gap: %v", err)
		}
		rb.RemoveGatingSequence(gate)
		result := make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			_, err := rb.Next(ctx)
			result <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked claim: %v", err)
		}
		go func() {
			end, err := rb.NextN(t.Context(), 2)
			if err == nil {
				rb.PublishRange(end-1, end)
			}
			result <- err
		}()
		synctest.Wait()
		rb.Publish(hi - 1)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		if cursor := rb.NewBarrier().Cursor(); cursor != 3 {
			t.Fatalf("cursor = %d, want 3", cursor)
		}
	})
}
