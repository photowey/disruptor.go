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

package wait

import (
	"context"
	"sync"

	"github.com/photowey/disruptor.go/pkg/sequence"
)

// BlockingStrategy uses a condition variable to block waiters.
type BlockingStrategy struct {
	once       sync.Once
	mu         sync.Mutex
	cond       *sync.Cond
	generation uint64
}

// NewBlockingStrategy constructs a blocking wait strategy.
func NewBlockingStrategy() Strategy {
	strategy := &BlockingStrategy{}
	strategy.init()

	return strategy
}

// WaitFor waits until the requested sequence is available.
func (s *BlockingStrategy) WaitFor(request Request) (int64, error) {
	s.init()
	if request.Context.Done() != nil {
		stopContextSignal := context.AfterFunc(request.Context, s.SignalAll)
		defer stopContextSignal()
	}

	for {
		generation := s.generationValue()
		if err := request.check(); err != nil {
			return sequence.InitialValue, err
		}

		available := readAvailableSequence(request)
		if available >= request.RequestedSequence {
			return available, nil
		}

		s.waitForSignal(generation, request.Context)
	}
}

// WaitForCapacity waits until a producer can safely claim capacity.
func (s *BlockingStrategy) WaitForCapacity(request CapacityRequest) error {
	s.init()
	if request.Context.Done() != nil {
		stopContextSignal := context.AfterFunc(request.Context, s.SignalAll)
		defer stopContextSignal()
	}

	if err := request.Context.Err(); err != nil {
		return err
	}

	generation := s.generationValue()
	if capacityAvailable(request) {
		return nil
	}

	s.waitForSignal(generation, request.Context)
	return request.Context.Err()
}

// SignalAll wakes blocked waiters.
func (s *BlockingStrategy) SignalAll() {
	s.init()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.generation++
	s.cond.Broadcast()
}

func (s *BlockingStrategy) init() {
	s.once.Do(s.initializeCond)
}

func (s *BlockingStrategy) initializeCond() {
	s.cond = sync.NewCond(&s.mu)
}

func (s *BlockingStrategy) generationValue() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.generation
}

// Compare the generation sampled before checking progress. A signal that
// races the check must prevent this goroutine from parking.
func (s *BlockingStrategy) waitForSignal(
	generation uint64,
	ctx context.Context,
) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for generation == s.generation && ctx.Err() == nil {
		s.cond.Wait()
	}
}

func capacityAvailable(request CapacityRequest) bool {
	if request.GatingSequence == nil {
		return true
	}

	return request.WrapPoint <= request.GatingSequence.Value()
}
