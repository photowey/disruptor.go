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

// Package runtimevars stores and resolves event-scoped variables for runtime
// graph handlers and expressions.
//
// [Context.Lookup] reads the local [Bag]. [Context.Variables] exposes a merged
// [View] that tries the bag, provider, and event resolver in that order.
// [TypedVariables] and [TypedResolver] let evaluators read scalar values without
// boxing them as any.
//
// Runtime processors call [Context.Reset] before each event. A handler may
// use the context and its views only during the current callback. [Bag] supports
// concurrent access. Reset requires exclusive ownership of the context.
package runtimevars
