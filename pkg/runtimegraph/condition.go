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

package runtimegraph

import (
	"context"
	"fmt"

	"github.com/photowey/disruptor.go/pkg/runtimevars"
)

// EdgeCondition decides whether one runtime graph edge is selected.
type EdgeCondition[T any] interface {
	Evaluate(request EdgeConditionRequest[T]) (bool, error)
}

// EdgeConditionFunc adapts a function to EdgeCondition.
type EdgeConditionFunc[T any] func(EdgeConditionRequest[T]) (bool, error)

// Evaluate calls the wrapped edge condition function.
func (fn EdgeConditionFunc[T]) Evaluate(
	request EdgeConditionRequest[T],
) (bool, error) {
	if fn == nil {
		return false, fmt.Errorf("%w: edge condition is nil", ErrInvalid)
	}

	return fn(request)
}

// EdgeConditionRequest describes one runtime edge condition evaluation.
type EdgeConditionRequest[T any] struct {
	Context   context.Context
	Event     *T
	Sequence  int64
	GraphName string
	From      string
	To        string
	Runtime   runtimevars.ContextView
}

type runtimeTrueCondition[T any] struct{}

func (runtimeTrueCondition[T]) Evaluate(
	request EdgeConditionRequest[T],
) (bool, error) {
	return true, nil
}
