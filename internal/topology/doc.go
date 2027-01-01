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

// Package topology checks the directed graphs shared by the static and runtime
// builders. Callers register real nodes, check endpoints with [CheckEdge], and
// use [Inspect] to derive a deterministic [Layout] under the builder's lock.
//
// [Layout.Validate] checks the structure independently of handlers and routing
// conditions. Builders wrap its diagnostics with their own graph name and error.
package topology
