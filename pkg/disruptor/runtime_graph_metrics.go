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

package disruptor

import (
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
)

const (
	metricNodeScheduled   = "node_scheduled"
	metricNodeCompleted   = "node_completed"
	metricNodeSkipped     = "node_skipped"
	metricEdgeSelected    = "edge_selected"
	metricEdgeSkipped     = "edge_skipped"
	metricException       = "exception"
	metricComplete        = "complete"
	metricNoRouteComplete = "no_route_complete"
)

// RuntimeGraphMetricsSink receives optional runtime graph metrics.
type RuntimeGraphMetricsSink interface {
	OnRuntimeGraph(request RuntimeGraphMetric)
}

// RuntimeGraphMetric describes a runtime graph telemetry event.
type RuntimeGraphMetric struct {
	Kind      string
	GraphName string
	Node      event.Node
	EdgeFrom  string
	EdgeTo    string
	Sequence  int64
	Duration  time.Duration
	Err       error
	Selected  bool
}

func (h *runtimeGraphEventHandler[T]) emitMetric(metric RuntimeGraphMetric) {
	if h.options.metricsSink == nil {
		return
	}

	h.options.metricsSink.OnRuntimeGraph(metric)
}

func runtimeGraphEdgeMetricKind(selected bool) string {
	if selected {
		return metricEdgeSelected
	}

	return metricEdgeSkipped
}
