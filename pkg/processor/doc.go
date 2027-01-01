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

// Package processor runs event handlers against a ring buffer barrier.
//
// A BatchEventProcessor owns one goroutine and delivers available sequences
// in order. Start launches it once. Stop requests cancellation and wakes the
// barrier. Wait observes cleanup and returns any terminal delivery and
// shutdown errors. Handlers must cooperate with cancellation to let Wait finish.
//
// NewBatchEventProcessor gates producers until the processor exits. Use
// NewBatchEventProcessorWithConfig when a graph controls gate ownership or
// must leave a failed sequence uncommitted. The default exception policy
// halts processing. A retry keeps the current slot until the next attempt.
package processor
