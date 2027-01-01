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

// Package benchmarks measures publication, delivery and latency in disruptor.go.
//
// Ring-only scenarios end at publication. End-to-end scenarios include the
// slowest consumer or graph leaf, and count a published event once even when
// several handlers consume it. The latency series samples publication through
// handler entry. Each scenario owns its processors and verifies completion.
package benchmarks
