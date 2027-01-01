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

package graph

import "testing"

func TestBuildPlanSeparatesProcessingAndExportData(t *testing.T) {
	g := Must[longEvent]("orders").
		MustNode("save", graphNoopHandler{}, WithNodeMetadata[longEvent]("role", "storage")).
		MustEdge(StartNode, "save").
		MustEdge("save", EndNode)

	plan, err := g.BuildPlan()
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Processing.Frozen || len(plan.Processing.Nodes) != 1 || len(plan.Processing.Edges) != 0 {
		t.Fatalf("unexpected processing snapshot: %+v", plan.Processing)
	}

	plan.Snapshot.Nodes[1].Metadata["role"] = "exported"
	plan.Snapshot.Sources[0] = "changed"
	if got := plan.Processing.Nodes[0].Metadata["role"]; got != "storage" {
		t.Fatalf("processing metadata = %q, want storage", got)
	}
	if got := plan.Processing.Sources[0]; got != "save" {
		t.Fatalf("processing source = %q, want save", got)
	}

	plan.Processing.Nodes[0].Metadata["role"] = "processed"
	if got := plan.Nodes["save"].Metadata["role"]; got != "storage" {
		t.Fatalf("plan metadata = %q, want storage", got)
	}
}
