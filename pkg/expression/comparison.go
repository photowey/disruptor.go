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
	"cmp"
	"fmt"
)

func evaluateRuntimeComparison(
	context runtimeExpressionEvalContext,
	op string,
	left Value,
	right Value,
) (Value, error) {
	if left.Kind == ValueNil || right.Kind == ValueNil {
		result := left.Kind == right.Kind
		if op == "!=" {
			result = !result
		} else if op != "==" {
			return Value{}, fmt.Errorf(
				"%w: nil only supports == and !=",
				ErrInvalid,
			)
		}

		return Value{
			Kind: ValueBool,
			Bool: result,
		}, nil
	}
	if isExpressionNumeric(left) && isExpressionNumeric(right) {
		result := compareRuntimeNumeric(op, left, right)
		return Value{
			Kind: ValueBool,
			Bool: result,
		}, nil
	}
	if left.Kind == ValueString && right.Kind == ValueString {
		result := compareOrdered(op, expressionString(left), expressionString(right))
		return Value{
			Kind: ValueBool,
			Bool: result,
		}, nil
	}
	if left.Kind == ValueBool && right.Kind == ValueBool {
		result, err := compareRuntimeBool(op, expressionBool(left), expressionBool(right))
		if err != nil {
			return Value{}, err
		}

		return Value{
			Kind: ValueBool,
			Bool: result,
		}, nil
	}
	comparison, handled, err := context.compareNumber(left, right)
	if err != nil {
		return Value{}, err
	}
	if handled {
		return Value{
			Kind: ValueBool,
			Bool: compareOrdered(op, comparison, 0),
		}, nil
	}

	return Value{}, fmt.Errorf(
		"%w: cannot compare %v and %v",
		ErrInvalid,
		left.Kind,
		right.Kind,
	)
}

func isExpressionNumeric(value Value) bool {
	return value.Kind == ValueInt ||
		value.Kind == ValueUint ||
		value.Kind == ValueFloat
}

func compareRuntimeNumeric(op string, left Value, right Value) bool {
	if left.Kind == ValueFloat || right.Kind == ValueFloat {
		return compareOrdered(op, expressionNumericFloat(left), expressionNumericFloat(right))
	}
	if left.Kind == ValueInt && right.Kind == ValueInt {
		return compareOrdered(op, expressionInt(left), expressionInt(right))
	}
	if left.Kind == ValueUint && right.Kind == ValueUint {
		return compareOrdered(op, expressionUint(left), expressionUint(right))
	}

	// Compare negative signed values before conversion to uint64. Neither
	// integer operand may round through float64 for mixed integer comparisons.
	if left.Kind == ValueInt {
		signed := expressionInt(left)
		if signed < 0 {
			return compareOrdered(op, -1, 0)
		}
		return compareOrdered(op, uint64(signed), expressionUint(right))
	}

	signed := expressionInt(right)
	if signed < 0 {
		return compareOrdered(op, 1, 0)
	}
	return compareOrdered(op, expressionUint(left), uint64(signed))
}

// Use the operators directly to preserve IEEE comparisons with NaN.
func compareOrdered[T cmp.Ordered](op string, left, right T) bool {
	switch op {
	case "==":
		return left == right
	case "!=":
		return left != right
	case ">":
		return left > right
	case ">=":
		return left >= right
	case "<":
		return left < right
	case "<=":
		return left <= right
	default:
		return false
	}
}

func compareRuntimeBool(op string, left bool, right bool) (bool, error) {
	switch op {
	case "==":
		return left == right, nil
	case "!=":
		return left != right, nil
	default:
		return false, fmt.Errorf(
			"%w: bool only supports == and !=",
			ErrInvalid,
		)
	}
}
