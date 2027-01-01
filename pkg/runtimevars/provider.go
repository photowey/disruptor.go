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

// Provider supplies read-only variables for one runtime event.
type Provider[T any] interface {
	Variables(request ProviderRequest[T]) (Variables, error)
}

// ProviderFunc adapts a function to Provider.
type ProviderFunc[T any] func(request ProviderRequest[T]) (Variables, error)

// Variables calls the wrapped provider function.
func (fn ProviderFunc[T]) Variables(request ProviderRequest[T]) (Variables, error) {
	if fn == nil {
		return nil, nil
	}

	return fn(request)
}

// ProviderRequest describes a runtime variable provider request.
type ProviderRequest[T any] struct {
	Context   context.Context
	Event     *T
	Sequence  int64
	GraphName string
}
