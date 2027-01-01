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

package processor

import (
	"time"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/metrics"
)

const (
	processorRunning = "running"
	processorStopped = "stopped"
)

func (p *BatchEventProcessor[T]) batchStartMetric(request event.BatchStartRequest) {
	sink := p.ringBuffer.Metrics()
	if sink == nil {
		return
	}

	sink.OnBatchStart(metrics.BatchMetric{
		BatchSize:  request.BatchSize,
		QueueDepth: request.QueueDepth,
		Node:       p.node,
	})
}

func (p *BatchEventProcessor[T]) eventHandledMetric(sequenceValue int64, started time.Time, err error) {
	sink := p.ringBuffer.Metrics()
	if sink == nil {
		return
	}

	sink.OnEventHandled(metrics.EventMetric{
		Sequence: sequenceValue,
		Duration: time.Since(started),
		Err:      err,
		Node:     p.node,
	})
}

func (p *BatchEventProcessor[T]) processorStateMetric(state string, err error) {
	sink := p.ringBuffer.Metrics()
	if sink == nil {
		return
	}

	sink.OnProcessorState(metrics.ProcessorMetric{
		State: state,
		Err:   err,
		Node:  p.node,
	})
}
