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

// Package runtimegraph builds event routes with per-edge conditions.
//
// Connect START to every source and every leaf to END using the virtual
// terminals defined by package graph. [WhenExpression] compiles a condition
// during edge registration. [WhenCondition] accepts a typed callback.
// Edges without a condition always match.
//
// [RuntimeGraph.Validate] checks the topology independently of event values.
// A successful [RuntimeGraph.BuildPlan] freezes the builder and indexes the
// real nodes by name. [PlanEdge.Evaluate] uses the current event's variables
// to decide whether an expression selects that route.
package runtimegraph
