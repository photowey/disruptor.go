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

package expression

import (
	"fmt"

	"github.com/photowey/disruptor.go/pkg/runtimevars"
)

// ValueConvertRequest describes a converter request.
type ValueConvertRequest struct {
	Value any
}

// ValueConverter converts raw values into expression values.
type ValueConverter interface {
	Convert(request ValueConvertRequest) (Value, bool, error)
}

// ValueConverterFunc adapts a function to ValueConverter.
type ValueConverterFunc func(
	request ValueConvertRequest,
) (Value, bool, error)

// Convert calls the wrapped converter function.
func (fn ValueConverterFunc) Convert(
	request ValueConvertRequest,
) (Value, bool, error) {
	if fn == nil {
		return Value{}, false, nil
	}

	return fn(request)
}

// WithValueConverter adds a custom expression value converter.
func WithValueConverter(
	converter ValueConverter,
) CompilerOption {
	return func(config *compilerConfig) error {
		if converter == nil {
			return fmt.Errorf("%w: expression value converter is nil", ErrInvalid)
		}

		config.converters = append(config.converters, converter)
		return nil
	}
}

// Built-in scalars take precedence over converters and number adapters.
func builtinValue(raw any) (Value, bool) {
	switch value := raw.(type) {
	case nil:
		return Value{
			Kind: ValueNil,
		}, true
	case bool:
		return Value{
			Kind: ValueBool,
			Bool: value,
		}, true
	case int:
		return Value{
			Kind: ValueInt,
			Int:  int64(value),
		}, true
	case int8:
		return Value{
			Kind: ValueInt,
			Int:  int64(value),
		}, true
	case int16:
		return Value{
			Kind: ValueInt,
			Int:  int64(value),
		}, true
	case int32:
		return Value{
			Kind: ValueInt,
			Int:  int64(value),
		}, true
	case int64:
		return Value{
			Kind: ValueInt,
			Int:  value,
		}, true
	case uint:
		return Value{
			Kind: ValueUint,
			Uint: uint64(value),
		}, true
	case uint8:
		return Value{
			Kind: ValueUint,
			Uint: uint64(value),
		}, true
	case uint16:
		return Value{
			Kind: ValueUint,
			Uint: uint64(value),
		}, true
	case uint32:
		return Value{
			Kind: ValueUint,
			Uint: uint64(value),
		}, true
	case uint64:
		return Value{
			Kind: ValueUint,
			Uint: value,
		}, true
	case uintptr:
		return Value{
			Kind: ValueUint,
			Uint: uint64(value),
		}, true
	case float32:
		return Value{
			Kind:  ValueFloat,
			Float: float64(value),
		}, true
	case float64:
		return Value{
			Kind:  ValueFloat,
			Float: value,
		}, true
	case string:
		return Value{
			Kind:   ValueString,
			String: value,
		}, true
	default:
		return Value{}, false
	}
}

func expressionValueFromTypedValue(value runtimevars.TypedValue) Value {
	switch value.Kind {
	case runtimevars.TypedValueBool:
		return Value{
			Kind: ValueBool,
			Bool: value.Bool,
		}
	case runtimevars.TypedValueInt:
		return Value{
			Kind: ValueInt,
			Int:  value.Int,
		}
	case runtimevars.TypedValueUint:
		return Value{
			Kind: ValueUint,
			Uint: value.Uint,
		}
	case runtimevars.TypedValueFloat:
		return Value{
			Kind:  ValueFloat,
			Float: value.Float,
		}
	case runtimevars.TypedValueString:
		return Value{
			Kind:   ValueString,
			String: value.String,
		}
	case runtimevars.TypedValueNil:
		return Value{
			Kind: ValueNil,
		}
	default:
		return Value{
			Kind:  ValueObject,
			Value: value.Value,
		}
	}
}
