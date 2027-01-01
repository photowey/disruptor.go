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
	"strconv"
	"strings"
)

// Diagram contains the ordered display data for a graph export.
type Diagram struct {
	Name  string
	Nodes []NodeLabel
	Edges []Link
}

// NodeLabel separates the stable node name from its display text.
type NodeLabel struct {
	Name  string
	Label string
}

// Link has a condition label only for runtime routes.
type Link struct {
	From      string
	To        string
	Condition string
}

func (d Diagram) nodeIDs() map[string]string {
	ids := make(map[string]string, len(d.Nodes))
	for i, node := range d.Nodes {
		ids[node.Name] = "n" + strconv.Itoa(i)
	}

	return ids
}

func (n NodeLabel) text() string {
	if n.Label != "" {
		return n.Label
	}

	return n.Name
}

// Mermaid renders a flowchart using generated IDs and escaped labels.
func (d Diagram) Mermaid() string {
	ids := d.nodeIDs()
	var builder strings.Builder
	builder.WriteString("flowchart LR\n")
	for _, node := range d.Nodes {
		builder.WriteString("    ")
		builder.WriteString(ids[node.Name])
		builder.WriteString("[\"")
		builder.WriteString(escapeMermaidLabel(node.text()))
		builder.WriteString("\"]\n")
	}
	for _, edge := range d.Edges {
		builder.WriteString("    ")
		builder.WriteString(ids[edge.From])
		builder.WriteString(" -->")
		if edge.Condition != "" {
			builder.WriteString("|")
			builder.WriteString(escapeMermaidLabel(edge.Condition))
			builder.WriteString("|")
		}
		builder.WriteString(" ")
		builder.WriteString(ids[edge.To])
		builder.WriteString("\n")
	}

	return builder.String()
}

func escapeMermaidLabel(label string) string {
	label = strings.ReplaceAll(label, `\`, `\\`)
	label = strings.ReplaceAll(label, `"`, `\"`)
	label = strings.ReplaceAll(label, `[`, `\[`)
	label = strings.ReplaceAll(label, `]`, `\]`)
	label = strings.ReplaceAll(label, "\n", `\n`)

	return label
}

// DOT renders a Graphviz directed graph using quoted labels.
func (d Diagram) DOT() string {
	ids := d.nodeIDs()
	var builder strings.Builder
	builder.WriteString("digraph ")
	builder.WriteString(strconv.Quote(d.Name))
	builder.WriteString(" {\n")
	for _, node := range d.Nodes {
		builder.WriteString("    ")
		builder.WriteString(ids[node.Name])
		builder.WriteString(" [label=")
		builder.WriteString(strconv.Quote(node.text()))
		builder.WriteString("];\n")
	}
	for _, edge := range d.Edges {
		builder.WriteString("    ")
		builder.WriteString(ids[edge.From])
		builder.WriteString(" -> ")
		builder.WriteString(ids[edge.To])
		if edge.Condition != "" {
			builder.WriteString(" [label=")
			builder.WriteString(strconv.Quote(edge.Condition))
			builder.WriteString("]")
		}
		builder.WriteString(";\n")
	}
	builder.WriteString("}\n")

	return builder.String()
}
