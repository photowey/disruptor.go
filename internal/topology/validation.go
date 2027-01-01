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

package topology

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Validate checks the structure produced by [Inspect]. Every node of a finite
// DAG lies on a source-to-leaf path, so matching the explicit terminals to the
// complete source and leaf sets also proves reachability in both directions.
func (l Layout) Validate() error {
	if len(l.Nodes) == 0 {
		return errors.New("no nodes")
	}
	if cycle := l.findCycle(); len(cycle) > 0 {
		return fmt.Errorf("cycle detected: %s", strings.Join(cycle, " -> "))
	}
	if len(l.Entries) == 0 {
		return errors.New("no explicit entry edges")
	}
	if len(l.Exits) == 0 {
		return errors.New("no explicit exit edges")
	}
	if !slices.Equal(l.Entries, l.Sources) {
		return fmt.Errorf("entries must match sources: entries=%v sources=%v", l.Entries, l.Sources)
	}
	if !slices.Equal(l.Exits, l.Leaves) {
		return fmt.Errorf("exits must match leaves: exits=%v leaves=%v", l.Exits, l.Leaves)
	}

	return nil
}

type visitState uint8

const (
	unvisited visitState = iota
	visiting
	visited
)

type cycleFinder struct {
	adjacency map[string][]string
	state     map[string]visitState
	stack     []string
}

func (l Layout) findCycle() []string {
	finder := cycleFinder{
		adjacency: make(map[string][]string, len(l.Nodes)),
		state:     make(map[string]visitState, len(l.Nodes)),
		stack:     make([]string, 0, len(l.Nodes)),
	}
	// Both roots and successors follow the layout's lexical order, including
	// when several disjoint cycles would be valid diagnostics.
	for _, edge := range l.ProcessingEdges() {
		finder.adjacency[edge.From] = append(finder.adjacency[edge.From], edge.To)
	}
	for _, name := range l.Nodes {
		if finder.state[name] == unvisited {
			if cycle := finder.visit(name); len(cycle) > 0 {
				return cycle
			}
		}
	}

	return nil
}

func (f *cycleFinder) visit(name string) []string {
	f.state[name] = visiting
	f.stack = append(f.stack, name)
	for _, next := range f.adjacency[name] {
		switch f.state[next] {
		case unvisited:
			if cycle := f.visit(next); len(cycle) > 0 {
				return cycle
			}
		case visiting:
			start := slices.Index(f.stack, next)
			return append(f.stack[start:], next)
		}
	}
	f.stack = f.stack[:len(f.stack)-1]
	f.state[name] = visited
	return nil
}
