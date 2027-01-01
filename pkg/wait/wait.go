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

	"github.com/photowey/disruptor.go/internal/sequencer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

// Barrier exposes alert state used while waiting for sequence availability.
type Barrier interface {
	CheckAlert() error
}

// Strategy waits for sequence availability and producer capacity.
type Strategy interface {
	WaitFor(request Request) (int64, error)
	WaitForCapacity(request CapacityRequest) error
	SignalAll()
}

// Request carries all state needed to wait for a consumer sequence.
type Request struct {
	Context           context.Context
	RequestedSequence int64
	CursorSequence    sequence.Reader
	DependentSequence sequence.Reader
	Barrier           Barrier
}

// CapacityRequest carries all state needed to wait for producer capacity.
type CapacityRequest = sequencer.CapacityWaitRequest

func (request Request) check() error {
	if err := request.Context.Err(); err != nil {
		return err
	}
	if request.Barrier != nil {
		return request.Barrier.CheckAlert()
	}
	return nil
}

func readAvailableSequence(request Request) int64 {
	if request.CursorSequence == nil {
		return sequence.InitialValue
	}

	available := request.CursorSequence.Value()
	if request.DependentSequence == nil {
		return available
	}

	return min(available, request.DependentSequence.Value())
}
