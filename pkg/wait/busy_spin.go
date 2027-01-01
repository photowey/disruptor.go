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
	"runtime"

	"github.com/photowey/disruptor.go/pkg/sequence"
)

// BusySpinStrategy polls for progress and yields the processor.
type BusySpinStrategy struct{}

// NewBusySpinStrategy constructs a busy-spin wait strategy.
func NewBusySpinStrategy() Strategy {
	return BusySpinStrategy{}
}

// WaitFor polls once for sequence availability.
func (s BusySpinStrategy) WaitFor(request Request) (int64, error) {
	if err := request.check(); err != nil {
		return sequence.InitialValue, err
	}

	runtime.Gosched()
	return readAvailableSequence(request), nil
}

// WaitForCapacity polls once for producer capacity.
func (s BusySpinStrategy) WaitForCapacity(request CapacityRequest) error {
	if err := request.Context.Err(); err != nil {
		return err
	}

	runtime.Gosched()
	return nil
}

// SignalAll is a no-op for busy-spin waiting.
func (s BusySpinStrategy) SignalAll() {}
