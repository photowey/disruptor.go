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
	"fmt"
	"strings"
	"unicode"
)

const (
	// StartNode is the virtual source of explicit entry edges.
	StartNode = "START"
	// EndNode is the virtual destination of explicit exit edges.
	EndNode = "END"
)

// Edge identifies a directed dependency by its endpoints.
type Edge struct {
	From string
	To   string
}

// NormalizeName trims names and preserves the builder's invalid-input error.
func NormalizeName(kind, name string, invalid error) (string, error) {
	normalized := strings.TrimSpace(name)
	if normalized == "" {
		return "", fmt.Errorf("%w: %s name is empty", invalid, kind)
	}
	for _, ch := range normalized {
		if unicode.IsControl(ch) {
			return "", fmt.Errorf("%w: %s name %q contains a control character", invalid, kind, normalized)
		}
	}

	return normalized, nil
}

// CheckEdge checks normalized endpoints against the registered real nodes.
func CheckEdge[N any](nodes map[string]N, edge Edge) error {
	from, to := edge.From, edge.To
	if from == EndNode || to == StartNode || (from == StartNode && to == EndNode) {
		return fmt.Errorf("invalid terminal edge %s -> %s", from, to)
	}
	if from == to {
		return fmt.Errorf("self edge %s -> %s", from, to)
	}
	if _, ok := nodes[from]; from != StartNode && !ok {
		return fmt.Errorf("edge %s -> %s references unknown node %s", from, to, from)
	}
	if _, ok := nodes[to]; to != EndNode && !ok {
		return fmt.Errorf("edge %s -> %s references unknown node %s", from, to, to)
	}

	return nil
}
