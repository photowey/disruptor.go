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

package processor

import (
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
)

// BatchConfig specifies how a processor participates in a consumer graph.
// ProducerGating registers the sequence with the ring until exit. HaltAdvances
// commits a failed event before stopping. Graphs leave it false so dependent
// consumers cannot observe a failed sequence.
type BatchConfig[T any] struct {
	ExceptionHandler event.ExceptionHandler[T]
	ProducerGating   bool
	HaltAdvances     bool
	Node             event.Node
	HaltNotifier     HaltNotifier
}

// Option configures a batch event processor.
type Option[T any] func(config *options[T]) error

type options[T any] struct {
	exceptionHandler event.ExceptionHandler[T]
}

// WithExceptionHandler overrides the configured failure policy. Each
// processor clones a built-in retry handler to keep its own attempt budget.
func WithExceptionHandler[T any](handler event.ExceptionHandler[T]) Option[T] {
	return func(config *options[T]) error {
		if handler == nil {
			return fmt.Errorf("processor: exception handler is nil")
		}

		config.exceptionHandler = handler
		return nil
	}
}

func resolveExceptionHandler[T any](
	handler event.ExceptionHandler[T],
	opts []Option[T],
) (event.ExceptionHandler[T], error) {
	if handler == nil {
		handler = event.NewFatalExceptionHandler[T]()
	}
	config := options[T]{
		exceptionHandler: handler,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&config); err != nil {
			return nil, fmt.Errorf("applying processor option: %w", err)
		}
	}
	if retry, ok := config.exceptionHandler.(*event.RetryExceptionHandler[T]); ok {
		return retry.Clone(), nil
	}
	return config.exceptionHandler, nil
}
