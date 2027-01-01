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
	"slices"

	"github.com/photowey/disruptor.go/pkg/event"
)

type runtimeGraphRunState[T any] struct {
	request    event.Request[T]
	nodes      []runtimeGraphNodeState
	ready      []int
	readyHead  int
	results    chan runtimeGraphNodeResult[T]
	inFlight   int
	endReached bool
}

type runtimeGraphNodeState struct {
	resolved int
	selected bool
}

func newRuntimeGraphRunState[T any](size int) runtimeGraphRunState[T] {
	return runtimeGraphRunState[T]{
		nodes: make([]runtimeGraphNodeState, size),
		ready: make([]int, 0, size),
	}
}

// All submitted tasks have reported a result before the next event starts.
// The plan, node count and worker configuration stay fixed for this processor.
func (s *runtimeGraphRunState[T]) reset(request event.Request[T]) {
	s.request = request
	s.endReached = false
	s.ready = s.ready[:0]
	s.readyHead = 0
	clear(s.nodes)
}

func (s *runtimeGraphRunState[T]) drainInFlight() {
	for s.inFlight > 0 {
		<-s.results
		s.inFlight--
	}
}

func (s *runtimeGraphRunState[T]) hasReady() bool {
	return s.readyHead < len(s.ready)
}

func (s *runtimeGraphRunState[T]) popReady() int {
	index := s.ready[s.readyHead]
	s.readyHead++
	return index
}

// Plan indexes are ordered by node name. Keep only the pending suffix sorted
// and reclaim consumed entries when retries need more space.
func (s *runtimeGraphRunState[T]) pushReady(index int) {
	if s.readyHead > 0 && len(s.ready) == cap(s.ready) {
		s.ready = slices.Delete(s.ready, 0, s.readyHead)
		s.readyHead = 0
	}
	offset, _ := slices.BinarySearch(s.ready[s.readyHead:], index)
	s.ready = slices.Insert(s.ready, s.readyHead+offset, index)
}
