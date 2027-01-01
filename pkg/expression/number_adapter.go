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
	"slices"
)

// NumberKind identifies a custom extension number type.
type NumberKind string

// Number is implemented by custom expression number values.
type Number interface {
	NumberKind() NumberKind
}

// NumericComparator compares extension number values.
type NumericComparator interface {
	CompareNumber(request NumberCompareRequest) (result int, handled bool, err error)
}

// NumberCompareRequest describes a custom number comparison request.
type NumberCompareRequest struct {
	Left  Value
	Right Value
}

// NumberBoolConverter converts an extension number final result to bool.
type NumberBoolConverter interface {
	ConvertNumberToBool(request NumberBoolRequest) (value bool, handled bool, err error)
}

// NumberBoolRequest describes a custom number-to-bool conversion request.
type NumberBoolRequest struct {
	Value Value
}

// NumberAdapter groups the extension hooks needed for custom number semantics.
type NumberAdapter interface {
	ValueConverter
	NumericComparator
	NumberBoolConverter
}

// DefaultNumberAdapterOrder is used by adapters that do not define Order.
const DefaultNumberAdapterOrder = 0

// OrderedNumberAdapter can run before or after other number adapters.
type OrderedNumberAdapter interface {
	NumberAdapter
	Order() int
}

type numberAdapterRegistration struct {
	adapter NumberAdapter
	order   int
}

// WithNumberAdapter registers an adapter after the ordinary value converters.
// Lower orders run first. Equal orders retain their registration order.
func WithNumberAdapter(
	adapter NumberAdapter,
) CompilerOption {
	return func(config *compilerConfig) error {
		if adapter == nil {
			return fmt.Errorf("%w: expression number adapter is nil", ErrInvalid)
		}
		config.numberAdapters = append(config.numberAdapters, numberAdapterRegistration{
			adapter: adapter,
			order:   numberAdapterOrder(adapter),
		})
		return nil
	}
}

func numberAdapterOrder(adapter NumberAdapter) int {
	ordered, ok := adapter.(OrderedNumberAdapter)
	if !ok {
		return DefaultNumberAdapterOrder
	}

	return ordered.Order()
}

func (config *compilerConfig) finalizeNumberAdapters() []NumberAdapter {
	slices.SortStableFunc(config.numberAdapters, func(left, right numberAdapterRegistration) int {
		return cmp.Compare(left.order, right.order)
	})

	adapters := make([]NumberAdapter, len(config.numberAdapters))
	for i, registration := range config.numberAdapters {
		config.converters = append(config.converters, registration.adapter)
		adapters[i] = registration.adapter
	}

	return adapters
}
