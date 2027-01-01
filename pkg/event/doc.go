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

// Package event defines the callbacks used to populate and consume a ring.
//
// A Factory initializes slots once. A Translator writes a claimed slot for
// each publication. Handlers borrow the same event pointer until delivery
// completes. A producer can then reuse the slot, so callbacks must copy any
// data needed later and coordinate concurrent access to shared state.
//
// Batch processors recognize BatchStartHandler and LifecycleHandler in
// addition to Handler. ExceptionHandler controls whether a failed delivery
// advances, retries the same sequence, or halts. Use a RetryExceptionHandler
// to bound retries separately for each consumer.
package event
