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

// Package wait defines how consumers wait for publication or dependencies,
// and how producers wait for free slots. The ring shares one Strategy across
// goroutines. Implementations must tolerate concurrent waits and signals.
//
// BlockingStrategy sleeps until progress, an alert or cancellation. The
// polling BusySpinStrategy yields once per call. A wake-up grants no ownership
// of a slot. The caller rechecks the relevant bound before proceeding.
package wait
