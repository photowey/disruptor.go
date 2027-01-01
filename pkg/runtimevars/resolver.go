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

package runtimevars

import "context"

// Resolver resolves expression paths from an event value.
type Resolver[T any] interface {
	Resolve(request ResolveRequest[T]) (any, bool, error)
}

// ResolverFunc adapts a function to Resolver.
type ResolverFunc[T any] func(request ResolveRequest[T]) (any, bool, error)

// Resolve calls the wrapped resolver function.
func (fn ResolverFunc[T]) Resolve(request ResolveRequest[T]) (any, bool, error) {
	if fn == nil {
		return nil, false, nil
	}

	return fn(request)
}

// ResolveRequest describes an event field lookup.
type ResolveRequest[T any] struct {
	Context   context.Context
	Event     *T
	Sequence  int64
	GraphName string
	Path      string
}
