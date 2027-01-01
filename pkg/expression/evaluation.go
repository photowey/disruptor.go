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

import "github.com/photowey/disruptor.go/pkg/runtimevars"

type compiledExpression struct {
	root     runtimeExpressionNode
	compiler runtimeCompiler
}

func (e compiledExpression) EvaluateBool(request Request) (bool, error) {
	value, err := e.root.evaluate(runtimeExpressionEvalContext{
		request:  request,
		compiler: e.compiler,
	})
	if err != nil {
		return false, err
	}

	return expressionValueToBool(value, e.compiler.numberAdapters)
}

type runtimeExpressionEvalContext struct {
	request  Request
	compiler runtimeCompiler
}

func (c runtimeExpressionEvalContext) lookup(path string) (Value, bool, error) {
	if c.request.Variables == nil {
		return Value{}, false, nil
	}

	if typed, ok := c.request.Variables.(runtimevars.TypedVariables); ok {
		value, found, err := typed.LookupValue(path)
		if err != nil {
			return Value{}, false, err
		}
		if found {
			converted, err := c.convertTypedValue(value)
			return converted, true, err
		}
	}

	value, ok := c.request.Variables.Lookup(path)
	if !ok {
		return Value{}, false, nil
	}

	converted, err := c.convert(value)
	return converted, true, err
}

func (c runtimeExpressionEvalContext) convert(value any) (Value, error) {
	if converted, ok := builtinValue(value); ok {
		return converted, nil
	}

	for _, converter := range c.compiler.converters {
		converted, handled, err := converter.Convert(ValueConvertRequest{
			Value: value,
		})
		if err != nil {
			return Value{}, err
		}
		if handled {
			return converted, nil
		}
	}

	return Value{
		Kind:  ValueObject,
		Value: value,
	}, nil
}

func (c runtimeExpressionEvalContext) convertTypedValue(
	value runtimevars.TypedValue,
) (Value, error) {
	converted := expressionValueFromTypedValue(value)
	if converted.Kind != ValueObject {
		return converted, nil
	}

	return c.convert(converted.Value)
}

func (c runtimeExpressionEvalContext) compareNumber(
	left Value,
	right Value,
) (int, bool, error) {
	for _, comparator := range c.compiler.numberAdapters {
		result, handled, err := comparator.CompareNumber(NumberCompareRequest{
			Left:  left,
			Right: right,
		})
		if err != nil {
			return 0, handled, err
		}
		if handled {
			return result, true, nil
		}
	}

	return 0, false, nil
}
