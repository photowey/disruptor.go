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

package runtimevars_test

import (
	"context"
	"fmt"

	"github.com/photowey/disruptor.go/pkg/runtimevars"
)

func ExampleContext_Variables() {
	type order struct {
		Region string
	}

	request := runtimevars.Request[order]{
		Context: context.Background(),
		Event: &order{
			Region: "east",
		},
	}
	variables := runtimevars.NewContext(request, "orders", nil, runtimevars.NewReflectionResolver[order]())
	fmt.Println(variables.Variables().Lookup("region"))

	if err := variables.Set("region", "west"); err != nil {
		panic(err)
	}
	fmt.Println(variables.Variables().Lookup("region"))
	if err := variables.Delete("region"); err != nil {
		panic(err)
	}
	fmt.Println(variables.Variables().Lookup("region"))
	// Output:
	// east true
	// west true
	// east true
}
