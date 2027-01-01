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

// Package graph builds static dependency graphs for event handlers.
//
// Register each handler with [Graph.Node] before adding its edges. Connect
// [StartNode] to every source and every leaf to [EndNode]. [Graph.Join]
// connects each named source to every target in a group.
//
// [Graph.Validate] checks the topology while leaving the builder mutable.
// A successful [Graph.BuildPlan] freezes it and returns the processing order
// and upstream dependencies. [Graph.Snapshot] includes the virtual terminals
// and returns copies of node metadata for inspection or export.
package graph
