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

// Package disruptor coordinates a preallocated ring buffer and its consumers.
//
// Register independent handlers with Disruptor.HandleEventsWith, or register
// static and runtime graphs with Disruptor.HandleGraph and
// Disruptor.HandleRuntimeGraph. A static graph uses one processor per node.
// A runtime graph evaluates routes per event and can dispatch independent
// nodes concurrently. All consumers borrow event slots from the ring.
//
// Start closes registration and launches the processors. Publish through
// Disruptor.RingBuffer. Stop requests cancellation, and Wait waits for
// processors to release their gates and reports terminal errors. Callers own
// external executors and must keep them available until Wait returns.
package disruptor
