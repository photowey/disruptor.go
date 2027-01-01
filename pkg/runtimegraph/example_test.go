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

package runtimegraph_test

import (
	"context"
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/runtimegraph"
	"github.com/photowey/disruptor.go/pkg/runtimevars"
)

func ExampleWhenExpression() {
	dispatch := event.HandlerFunc[string](func(event.Request[string]) error {
		return nil
	})
	routes := runtimegraph.MustRuntimeGraph[string]("orders").
		MustNode("dispatch", dispatch).
		MustEdge(graph.StartNode, "dispatch", runtimegraph.WhenExpression[string](`${order.paid}`)).
		MustEdge("dispatch", graph.EndNode)

	plan, err := routes.BuildPlan()
	if err != nil {
		panic(err)
	}
	variables := runtimevars.NewBag()
	if err := variables.Set("order.paid", true); err != nil {
		panic(err)
	}

	edge := plan.Start[0]
	selected, err := edge.Evaluate(runtimegraph.EdgeConditionRequest[string]{
		Context: context.Background(),
		Runtime: variables,
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(edge.To, selected)
	// Output: dispatch true
}
