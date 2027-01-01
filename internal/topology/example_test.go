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

package topology_test

import (
	"fmt"

	"github.com/photowey/disruptor.go/internal/topology"
)

func ExampleInspect() {
	nodes := map[string]bool{
		"parse": true,
		"save":  true,
	}
	edges := map[topology.Edge]bool{
		{
			From: topology.StartNode,
			To:   "parse",
		}: true,
		{
			From: "parse",
			To:   "save",
		}: true,
		{
			From: "save",
			To:   topology.EndNode,
		}: true,
	}
	for edge := range edges {
		if err := topology.CheckEdge(nodes, edge); err != nil {
			panic(err)
		}
	}

	layout := topology.Inspect(nodes, edges)
	if err := layout.Validate(); err != nil {
		panic(err)
	}
	fmt.Println(layout.Entries, layout.Exits)
	fmt.Println(layout.ProcessingEdges())
	// Output:
	// [parse] [save]
	// [{parse save}]
}
