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

// View merges runtime bag, provider, and event resolver values.
type View[T any] struct {
	Bag       Variables
	Provider  Variables
	Resolver  Resolver[T]
	Context   context.Context
	Event     *T
	Sequence  int64
	GraphName string
}

// Lookup resolves a variable path with bag, provider, then event resolver order.
func (v View[T]) Lookup(path string) (any, bool) {
	if v.Bag != nil {
		if value, ok := v.Bag.Lookup(path); ok {
			return value, true
		}
	}
	if v.Provider != nil {
		if value, ok := v.Provider.Lookup(path); ok {
			return value, true
		}
	}
	if v.Resolver != nil {
		value, ok, err := v.Resolver.Resolve(v.resolveRequest(path))
		if err == nil && ok {
			return value, true
		}
	}

	return nil, false
}

// LookupValue resolves a runtime variable as a typed value.
func (v View[T]) LookupValue(path string) (TypedValue, bool, error) {
	if v.Bag != nil {
		if typed, ok, err := lookupTypedValue(v.Bag, path); err != nil || ok {
			return typed, ok, err
		}
	}
	if v.Provider != nil {
		if typed, ok, err := lookupTypedValue(v.Provider, path); err != nil || ok {
			return typed, ok, err
		}
	}
	if v.Resolver != nil {
		if typed, ok, err := resolveTypedValue(v, path); err != nil || ok {
			return typed, ok, err
		}
	}

	return TypedValue{}, false, nil
}

func (v View[T]) resolveRequest(path string) ResolveRequest[T] {
	return ResolveRequest[T]{
		Context:   v.Context,
		Event:     v.Event,
		Sequence:  v.Sequence,
		GraphName: v.GraphName,
		Path:      path,
	}
}

func lookupTypedValue(source Variables, path string) (TypedValue, bool, error) {
	if typed, ok := source.(TypedVariables); ok {
		value, found, err := typed.LookupValue(path)
		if err != nil || found {
			return value, found, err
		}
	}
	value, ok := source.Lookup(path)
	if !ok {
		return TypedValue{}, false, nil
	}

	return typedValueFromAny(value), true, nil
}

func resolveTypedValue[T any](view View[T], path string) (TypedValue, bool, error) {
	request := view.resolveRequest(path)
	if resolver, ok := view.Resolver.(TypedResolver[T]); ok {
		return resolver.ResolveValue(request)
	}

	value, ok, err := view.Resolver.Resolve(request)
	if err != nil || !ok {
		return TypedValue{}, ok, err
	}

	return typedValueFromAny(value), true, nil
}
