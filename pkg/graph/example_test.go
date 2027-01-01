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

package graph_test

import (
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/graph"
)

func ExampleGraph_Join() {
	handler := event.HandlerFunc[string](func(event.Request[string]) error {
		return nil
	})
	orders := graph.Must[string]("orders").
		MustNode("validate", handler).
		MustNode("price", handler).
		MustNode("save", handler).
		MustEdge(graph.StartNode, "validate").
		MustEdge(graph.StartNode, "price").
		MustEdge("save", graph.EndNode)
	orders.Join("validate", "price").MustTo("save")

	plan, err := orders.BuildPlan()
	if err != nil {
		panic(err)
	}
	fmt.Println(plan.Upstream["save"])
	fmt.Println(plan.Order)
	// Output:
	// [price validate]
	// [price validate save]
}
