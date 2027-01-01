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
	"fmt"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/processor"
	topology "github.com/photowey/disruptor.go/pkg/runtimegraph"
	"github.com/photowey/disruptor.go/pkg/runtimevars"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

const runtimeSchedulerNode = "scheduler"

// RuntimeGraphProcessors exposes one scheduler for the registered graph.
// Sequence advances after each routed event finishes. Snapshot returns a copy.
type RuntimeGraphProcessors interface {
	Processor() processor.EventProcessor
	Sequence() *sequence.Sequence
	Snapshot() topology.RuntimeGraphSnapshot
}

type handledRuntimeGraphProcessors struct {
	processor processor.EventProcessor
	snapshot  topology.RuntimeGraphSnapshot
}

func (p *handledRuntimeGraphProcessors) Processor() processor.EventProcessor {
	return p.processor
}

func (p *handledRuntimeGraphProcessors) Sequence() *sequence.Sequence {
	if p == nil || p.processor == nil {
		return nil
	}

	return p.processor.Sequence()
}

func (p *handledRuntimeGraphProcessors) Snapshot() topology.RuntimeGraphSnapshot {
	return p.snapshot.Copy()
}

// HandleRuntimeGraph freezes the graph and registers one scheduler before Start.
// Nodes run inline by default. WithRuntimeGraphWorkers and WithRuntimeGraphExecutor
// select parallel execution within an event. Subsequent events wait for all
// accepted tasks, including siblings canceled on an error.
func (d *Disruptor[T]) HandleRuntimeGraph(
	runtimeGraph *topology.RuntimeGraph[T],
	opts ...RuntimeGraphOption[T],
) (RuntimeGraphProcessors, error) {
	if runtimeGraph == nil {
		return nil, fmt.Errorf("%w: runtime graph is nil", topology.ErrInvalid)
	}

	options, err := resolveRuntimeGraphOptions(opts)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.checkGraphRegistration("HandleRuntimeGraph"); err != nil {
		return nil, err
	}

	plan, err := runtimeGraph.BuildPlan()
	if err != nil {
		return nil, err
	}

	if options.metricsSink == nil {
		options.metricsSink, _ = d.ringBuffer.Metrics().(RuntimeGraphMetricsSink)
	}
	handler := &runtimeGraphEventHandler[T]{
		plan:           plan,
		options:        options,
		runtimeContext: runtimevars.NewReusableContext[T](),
		runState:       newRuntimeGraphRunState[T](len(plan.NodesByIndex)),
	}

	haltNotifier := &runtimeGraphHaltNotifier[T]{}

	eventProcessor, err := processor.NewBatchEventProcessorWithConfig(
		d.ringBuffer,
		d.ringBuffer.NewBarrier(),
		handler,
		processor.BatchConfig[T]{
			ProducerGating: true,
			Node: event.Node{
				GraphName: plan.Name,
				NodeName:  runtimeSchedulerNode,
				NodeLabel: plan.Name,
			},
			HaltNotifier: haltNotifier,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("creating runtime graph processor: %w", err)
	}
	haltNotifier.processor = eventProcessor

	d.mode = consumerModeGraph
	d.processors = append(d.processors, eventProcessor)

	return &handledRuntimeGraphProcessors{
		processor: eventProcessor,
		snapshot:  plan.Snapshot,
	}, nil
}

// A terminal scheduler failure cancels the processor context before shutdown.
// The processor handles concurrent Stop requests idempotently.
type runtimeGraphHaltNotifier[T any] struct {
	processor *processor.BatchEventProcessor[T]
}

func (notifier *runtimeGraphHaltNotifier[T]) NotifyHalt() {
	notifier.processor.Stop()
}
