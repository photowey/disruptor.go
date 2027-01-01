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

package disruptor

import (
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
	topology "github.com/photowey/disruptor.go/pkg/graph"
)

// GraphOption configures graph processor registration.
type GraphOption[T any] func(options *graphOptions[T]) error

type graphOptions[T any] struct {
	exceptionHandler event.ExceptionHandler[T]
}

// WithGraphExceptionHandler sets the default exception handler for graph nodes.
func WithGraphExceptionHandler[T any](handler event.ExceptionHandler[T]) GraphOption[T] {
	return func(options *graphOptions[T]) error {
		if handler == nil {
			return fmt.Errorf("%w: graph exception handler is nil", topology.ErrInvalid)
		}

		options.exceptionHandler = handler
		return nil
	}
}

func resolveGraphOptions[T any](opts []GraphOption[T]) (graphOptions[T], error) {
	options := graphOptions[T]{
		exceptionHandler: event.NewFatalExceptionHandler[T](),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&options); err != nil {
			return options, fmt.Errorf("applying graph option: %w", err)
		}
	}
	return options, nil
}
