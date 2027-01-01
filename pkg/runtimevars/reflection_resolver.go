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

import (
	"reflect"
	"strings"
	"sync"
)

// NewReflectionResolver creates a resolver that reads fields, JSON tags, and string maps.
func NewReflectionResolver[T any]() Resolver[T] {
	return &reflectionResolver[T]{}
}

type reflectionResolver[T any] struct {
	paths sync.Map
}

func (r *reflectionResolver[T]) Resolve(request ResolveRequest[T]) (any, bool, error) {
	value, ok, err := r.ResolveValue(request)
	if err != nil || !ok {
		return nil, ok, err
	}

	return value.any(), true, nil
}

func (r *reflectionResolver[T]) ResolveValue(
	request ResolveRequest[T],
) (TypedValue, bool, error) {
	if request.Event == nil {
		return TypedValue{}, false, nil
	}

	path, err := r.path(request.Path)
	if err != nil {
		return TypedValue{}, false, err
	}
	return resolveReflectPath(reflect.ValueOf(request.Event), path)
}

func (r *reflectionResolver[T]) path(path string) (compiledPath, error) {
	if r == nil {
		return compilePath(path)
	}
	if cached, ok := r.paths.Load(path); ok {
		return cached.(compiledPath), nil
	}

	compiled, err := compilePath(path)
	if err != nil {
		return compiledPath{}, err
	}
	cached, _ := r.paths.LoadOrStore(path, compiled)
	return cached.(compiledPath), nil
}

func resolveReflectPath(value reflect.Value, path compiledPath) (TypedValue, bool, error) {
	value = indirectReflectValue(value)
	for index := range path.Len() {
		segment := path.At(index)
		switch value.Kind() {
		case reflect.Map:
			key := reflect.ValueOf(segment)
			if !key.Type().AssignableTo(value.Type().Key()) {
				return TypedValue{}, false, nil
			}
			value = value.MapIndex(key)
		case reflect.Struct:
			value = findStructField(value, segment)
		default:
			return TypedValue{}, false, nil
		}

		value = indirectReflectValue(value)
		if !value.IsValid() {
			return TypedValue{}, false, nil
		}
	}

	return reflectTypedValue(value)
}

func reflectTypedValue(value reflect.Value) (TypedValue, bool, error) {
	switch value.Kind() {
	case reflect.Bool:
		return TypedValue{
			Kind: TypedValueBool,
			Bool: value.Bool(),
		}, true, nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return TypedValue{
			Kind: TypedValueInt,
			Int:  value.Int(),
		}, true, nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return TypedValue{
			Kind: TypedValueUint,
			Uint: value.Uint(),
		}, true, nil
	case reflect.Float32, reflect.Float64:
		return TypedValue{
			Kind:  TypedValueFloat,
			Float: value.Float(),
		}, true, nil
	case reflect.String:
		return TypedValue{
			Kind:   TypedValueString,
			String: value.String(),
		}, true, nil
	default:
		if value.CanInterface() {
			return TypedValue{
				Kind:  TypedValueObject,
				Value: value.Interface(),
			}, true, nil
		}

		return TypedValue{}, false, nil
	}
}

func indirectReflectValue(value reflect.Value) reflect.Value {
	for value.IsValid() && (value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface) {
		if value.IsNil() {
			return reflect.Value{}
		}
		value = value.Elem()
	}

	return value
}

func findStructField(value reflect.Value, name string) reflect.Value {
	valueType := value.Type()
	for i := 0; i < value.NumField(); i++ {
		fieldType := valueType.Field(i)
		if fieldType.PkgPath != "" {
			continue
		}
		if fieldType.Name == name || strings.EqualFold(fieldType.Name, name) {
			return value.Field(i)
		}
		if tagName, _, _ := strings.Cut(fieldType.Tag.Get("json"), ","); tagName == name {
			return value.Field(i)
		}
	}

	return reflect.Value{}
}
