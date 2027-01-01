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

// Package expression compiles boolean routing expressions for runtime graphs.
//
// [Compiler.Compile] parses literals, ${path} references, comparisons, bitwise
// operations and short-circuit logic. A compiled [BoolExpression] can evaluate
// multiple [Request] values. Logical operands must be booleans. Final integer
// results use zero as false, and final strings follow strconv.ParseBool.
//
// Built-in scalars take precedence over custom [ValueConverter] implementations.
// [NumberAdapter] extends conversion, comparison and final boolean conversion
// for application-defined number types.
package expression
