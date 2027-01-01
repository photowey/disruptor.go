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

// Package ringbuffer owns preallocated slots and the sequence protocol that
// transfers them from producers to consumers. Choose a power-of-two capacity.
// The default multi-producer sequencer exposes only contiguous publications.
// Single-producer mode requires one publisher that publishes in claim order.
//
// Claim before writing. Publish every claim and finish reading before advancing
// the corresponding consumer gate. A barrier limits reads to the publication
// cursor and its dependencies. A gate limits reuse by producers. Low-level
// consumers register their own gates and signal waiters after making progress.
package ringbuffer
