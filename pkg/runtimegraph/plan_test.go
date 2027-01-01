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
	"errors"
	"testing"

	"github.com/photowey/disruptor.go/pkg/graph"
)

func TestBuildPlanOrdersRoutesAfterValidationFailure(t *testing.T) {
	g := MustRuntimeGraph[runtimeGraphTestEvent]("routes")
	for _, name := range []string{"route", "audit", "save", "notify"} {
		g.MustNode(name, runtimeGraphNoopHandler{})
	}
	g.MustEdge(graph.StartNode, "route").
		MustEdge(graph.StartNode, "audit").
		MustEdge("route", "save").
		MustEdge("route", "notify").
		MustEdge("audit", "save").
		MustEdge("save", graph.EndNode)

	_, err := g.BuildPlan()
	if !errors.Is(err, ErrInvalid) || errors.Is(err, graph.ErrInvalid) {
		t.Fatalf("expected a runtime graph validation error, got %v", err)
	}

	g.MustEdge("notify", graph.EndNode)
	plan, err := g.BuildPlan()
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Start) != 2 || plan.Start[0].To != "audit" || plan.Start[1].To != "route" {
		t.Fatalf("unexpected entry order: %+v", plan.Start)
	}
	outgoing := plan.Nodes["route"].Outgoing
	if len(outgoing) != 2 || outgoing[0].To != "notify" || outgoing[1].To != "save" {
		t.Fatalf("unexpected route order: %+v", outgoing)
	}
	if got := plan.Nodes["save"].Incoming; got != 2 {
		t.Fatalf("save incoming = %d, want 2", got)
	}
}
