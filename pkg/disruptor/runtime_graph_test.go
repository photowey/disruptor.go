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

package disruptor_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/photowey/disruptor.go/pkg/disruptor"
	"github.com/photowey/disruptor.go/pkg/event"
	topology "github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/runtimegraph"
)

func TestRuntimeGraphSnapshotAndValidationUseExplicitTerminals(t *testing.T) {
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime").
		MustNode("A", runtimeRecordingHandler{}).
		MustNode("B", runtimeRecordingHandler{}).
		MustEdge(topology.StartNode, "A").
		MustEdge("A", "B", runtimegraph.WhenExpression[longEvent](`${enabled}`)).
		MustEdge("B", topology.EndNode)

	if err := graph.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	snapshot := graph.Snapshot()
	if got := snapshot.Entries; len(got) != 1 || got[0] != "A" {
		t.Fatalf("entries = %v, want [A]", got)
	}
	if got := snapshot.Exits; len(got) != 1 || got[0] != "B" {
		t.Fatalf("exits = %v, want [B]", got)
	}
	if got := snapshot.Edges[1].Condition; got != `${enabled}` {
		t.Fatalf("condition = %q, want expression", got)
	}
}

func TestDisruptorHandleRuntimeGraphRoutesExpressionPaths(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handled := make(chan string, 4)
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-route").
		MustNode("validate", runtimeRecordingHandler{
			name:    "validate",
			handled: handled,
			set: map[string]any{
				"route.even": true,
				"route.odd":  false,
			},
		}).
		MustNode("even", runtimeRecordingHandler{
			name:    "even",
			handled: handled,
		}).
		MustNode("odd", runtimeRecordingHandler{
			name:    "odd",
			handled: handled,
		}).
		MustEdge(topology.StartNode, "validate").
		MustEdge("validate", "even", runtimegraph.WhenExpression[longEvent](`${route.even}`)).
		MustEdge("validate", "odd", runtimegraph.WhenExpression[longEvent](`${route.odd}`)).
		MustEdge("even", topology.EndNode).
		MustEdge("odd", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	if _, err := d.HandleRuntimeGraph(graph); err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer d.Stop()

	publishValues(t, d.RingBuffer(), 2)
	wantRuntimeHandlers(t, handled, []string{"validate", "even"})
	assertNoRuntimeHandler(t, handled, "odd")
}

func TestRuntimeGraphActiveJoinExecutesNodeOnceWhenOneInboundSelected(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	handled := make(chan string, 4)
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-join").
		MustNode("A", runtimeRecordingHandler{
			name:    "A",
			handled: handled,
		}).
		MustNode("B", runtimeRecordingHandler{
			name:    "B",
			handled: handled,
		}).
		MustNode("C", runtimeRecordingHandler{
			name:    "C",
			handled: handled,
		}).
		MustEdge(topology.StartNode, "A", runtimegraph.WhenCondition[longEvent](runtimeBoolCondition(true))).
		MustEdge(topology.StartNode, "B", runtimegraph.WhenCondition[longEvent](runtimeBoolCondition(false))).
		MustEdge("A", "C").
		MustEdge("B", "C").
		MustEdge("C", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	if _, err := d.HandleRuntimeGraph(graph); err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer d.Stop()

	publishValues(t, d.RingBuffer(), 1)
	wantRuntimeHandlers(t, handled, []string{"A", "C"})
	assertNoRuntimeHandler(t, handled, "B")
}

func TestRuntimeGraphNoRouteDefaultHalts(t *testing.T) {
	handled := make(chan string, 1)
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-no-route").
		MustNode("A", runtimeRecordingHandler{
			name:    "A",
			handled: handled,
		}).
		MustEdge(topology.StartNode, "A", runtimegraph.WhenCondition[longEvent](runtimeBoolCondition(false))).
		MustEdge("A", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	if _, err := d.HandleRuntimeGraph(graph); err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	publishValues(t, d.RingBuffer(), 1)
	err := d.Wait()
	if !errors.Is(err, runtimegraph.ErrNoRoute) {
		t.Fatalf("wait error = %v, want runtimegraph.ErrNoRoute", err)
	}
}

func TestRuntimeGraphNoRouteCompleteAdvancesSequence(t *testing.T) {
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-no-route-complete").
		MustNode("A", runtimeRecordingHandler{
			name: "A",
		}).
		MustEdge(topology.StartNode, "A", runtimegraph.WhenCondition[longEvent](runtimeBoolCondition(false))).
		MustEdge("A", topology.EndNode)

	d := newGraphTestDisruptor(t, 1)
	processors, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphNoRouteAction[longEvent](
			disruptor.RuntimeNoRouteActionComplete,
		),
	)
	if err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer d.Stop()

	publishValues(t, d.RingBuffer(), 1)
	waitForSequenceValue(t, processors.Sequence(), 0)
	d.Stop()
	if err := d.Wait(); err != nil {
		t.Fatalf("wait after no-route complete: %v", err)
	}
}

func wantRuntimeHandlers(t *testing.T, handled <-chan string, want []string) {
	t.Helper()

	for _, name := range want {
		select {
		case got := <-handled:
			if got != name {
				t.Fatalf("handler = %q, want %q", got, name)
			}
		case <-time.After(300 * time.Millisecond):
			t.Fatalf("timed out waiting for handler %q", name)
		}
	}
}

func assertNoRuntimeHandler(t *testing.T, handled <-chan string, name string) {
	t.Helper()

	select {
	case got := <-handled:
		if got == name {
			t.Fatalf("handler %q should have been skipped", name)
		}
		t.Fatalf("unexpected handler %q while checking %q", got, name)
	case <-time.After(50 * time.Millisecond):
	}
}

type runtimeRecordingHandler struct {
	name    string
	handled chan<- string
	set     map[string]any
	err     error
}

func (h runtimeRecordingHandler) OnEvent(request event.Request[longEvent]) error {
	if h.err != nil {
		return h.err
	}
	for path, value := range h.set {
		if err := request.Runtime.Set(path, value); err != nil {
			return err
		}
	}
	if h.handled != nil {
		h.handled <- h.name
	}

	return nil
}

type runtimeBoolCondition bool

func (c runtimeBoolCondition) Evaluate(
	request runtimegraph.EdgeConditionRequest[longEvent],
) (bool, error) {
	return bool(c), nil
}
