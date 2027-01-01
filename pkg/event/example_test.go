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

package event_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
)

func Example() {
	ctx := context.Background()
	translate := event.TranslatorFunc[int](func(request event.TranslateRequest[int]) {
		*request.Event = 42
	})
	handle := event.HandlerFunc[int](func(request event.Request[int]) error {
		fmt.Printf("sequence=%d value=%d\n", request.Sequence, *request.Event)
		return nil
	})

	var slot int
	translate.Translate(event.TranslateRequest[int]{
		Context:  ctx,
		Event:    &slot,
		Sequence: 7,
	})
	if err := handle.OnEvent(event.Request[int]{
		Context:  ctx,
		Event:    &slot,
		Sequence: 7,
	}); err != nil {
		panic(err)
	}
	// Output:
	// sequence=7 value=42
}

func ExampleRetryExceptionHandler_Clone() {
	policy, err := event.NewRetryExceptionHandler[int](1, event.ExceptionActionHalt)
	if err != nil {
		panic(err)
	}

	failure := event.Exception[int]{
		Context:  context.Background(),
		Sequence: 7,
		Err:      errors.New("temporary failure"),
	}
	fmt.Println(policy.HandleEventException(failure) == event.ExceptionActionRetry)
	// A second consumer starts with a fresh budget for the same sequence.
	peer := policy.Clone()
	fmt.Println(peer.HandleEventException(failure) == event.ExceptionActionRetry)
	fmt.Println(policy.HandleEventException(failure) == event.ExceptionActionHalt)
	// Output:
	// true
	// true
	// true
}
