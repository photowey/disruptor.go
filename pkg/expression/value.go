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
	"strconv"
)

func expressionValueToBool(
	value Value,
	adapters []NumberAdapter,
) (bool, error) {
	switch value.Kind {
	case ValueBool:
		return expressionBool(value), nil
	case ValueInt:
		return expressionInt(value) != 0, nil
	case ValueUint:
		return expressionUint(value) != 0, nil
	case ValueString:
		raw := expressionString(value)
		boolean, err := strconv.ParseBool(raw)
		if err != nil {
			return false, fmt.Errorf(
				"%w: cannot convert string %q to bool",
				ErrInvalid,
				raw,
			)
		}

		return boolean, nil
	default:
		for _, converter := range adapters {
			boolean, handled, err := converter.ConvertNumberToBool(NumberBoolRequest{
				Value: value,
			})
			if err != nil {
				return false, err
			}
			if handled {
				return boolean, nil
			}
		}
	}

	return false, fmt.Errorf(
		"%w: cannot convert %v to bool",
		ErrInvalid,
		value.Kind,
	)
}

func requireExpressionBool(value Value) (bool, error) {
	if value.Kind != ValueBool {
		return false, fmt.Errorf(
			"%w: logical operand must be bool, got %v",
			ErrInvalid,
			value.Kind,
		)
	}

	return expressionBool(value), nil
}

func expressionNumericFloat(value Value) float64 {
	switch value.Kind {
	case ValueInt:
		return float64(expressionInt(value))
	case ValueUint:
		return float64(expressionUint(value))
	case ValueFloat:
		return expressionFloat(value)
	default:
		return 0
	}
}

func expressionIntegerUint(value Value) (uint64, bool, bool) {
	switch value.Kind {
	case ValueInt:
		integer := expressionInt(value)
		if integer < 0 {
			return 0, true, false
		}

		return uint64(integer), true, true
	case ValueUint:
		return expressionUint(value), false, true
	default:
		return 0, false, false
	}
}

func expressionBool(value Value) bool {
	if value.Value != nil {
		return value.Value.(bool)
	}

	return value.Bool
}

func expressionInt(value Value) int64 {
	if value.Value != nil {
		return value.Value.(int64)
	}

	return value.Int
}

func expressionUint(value Value) uint64 {
	if value.Value != nil {
		return value.Value.(uint64)
	}

	return value.Uint
}

func expressionFloat(value Value) float64 {
	if value.Value != nil {
		return value.Value.(float64)
	}

	return value.Float
}

func expressionString(value Value) string {
	if value.Value != nil {
		return value.Value.(string)
	}

	return value.String
}
