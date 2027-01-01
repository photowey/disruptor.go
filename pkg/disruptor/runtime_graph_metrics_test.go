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
	"sync"
	"testing"

	"github.com/photowey/disruptor.go/pkg/disruptor"
	topology "github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/runtimegraph"
)

func TestRuntimeGraphMetricsSinkReceivesRoutingSignals(t *testing.T) {
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-metrics").
		MustNode("A", runtimeRecordingHandler{}).
		MustEdge(topology.StartNode, "A").
		MustEdge("A", topology.EndNode)

	sink := newRuntimeGraphMetricRecorder()
	d := newGraphTestDisruptor(t, 8)
	processors, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphMetricsSink[longEvent](sink),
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

	for _, kind := range []string{"edge_selected", "node_scheduled", "node_completed", "complete"} {
		if !sink.has(kind) {
			t.Fatalf("missing runtime metric kind %q; got %v", kind, sink.kinds())
		}
	}
}

type runtimeGraphMetricRecorder struct {
	mu      sync.Mutex
	metrics []disruptor.RuntimeGraphMetric
}

func newRuntimeGraphMetricRecorder() *runtimeGraphMetricRecorder {
	return &runtimeGraphMetricRecorder{}
}

func (r *runtimeGraphMetricRecorder) OnRuntimeGraph(
	request disruptor.RuntimeGraphMetric,
) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.metrics = append(r.metrics, request)
}

func (r *runtimeGraphMetricRecorder) has(kind string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, metric := range r.metrics {
		if metric.Kind == kind {
			return true
		}
	}

	return false
}

func (r *runtimeGraphMetricRecorder) kinds() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	kinds := make([]string, 0, len(r.metrics))
	for _, metric := range r.metrics {
		kinds = append(kinds, metric.Kind)
	}

	return kinds
}
