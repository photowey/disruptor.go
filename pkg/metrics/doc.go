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

// Package metrics defines synchronous observations of publication, waiting,
// batches, handler execution and processor state. A sink can be called by
// producers and processors concurrently. Keep callbacks short and synchronize
// any shared state. Use SinkFunc to subscribe to selected observations.
//
// Metrics describe operations after they occur. They do not acknowledge
// consumption or control backpressure. Runtime graph routing observations
// use the separate RuntimeGraphMetricsSink interface in package disruptor.
package metrics
