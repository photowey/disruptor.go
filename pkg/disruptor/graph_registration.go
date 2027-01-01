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
	"sync"
	"sync/atomic"

	"github.com/photowey/disruptor.go/pkg/event"
	topology "github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/processor"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

// HandleGraph freezes a dependency graph and registers one processor per node.
// Only leaf sequences gate producers. A node failure stops the entire graph
// before releasing gates, so upstream readers retain their event slots.
func (d *Disruptor[T]) HandleGraph(
	topologyGraph *topology.Graph[T],
	opts ...GraphOption[T],
) (GraphProcessors, error) {
	if topologyGraph == nil {
		return nil, fmt.Errorf("%w: graph is nil", topology.ErrInvalid)
	}

	options, err := resolveGraphOptions(opts)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.checkGraphRegistration("HandleGraph"); err != nil {
		return nil, err
	}

	plan, err := topologyGraph.BuildPlan()
	if err != nil {
		return nil, err
	}

	group := &graphProcessorHaltNotifier[T]{
		ringBuffer: d.ringBuffer,
		processors: make([]processor.EventProcessor, 0, len(plan.Order)),
		leaves:     make([]*sequence.Sequence, 0, len(plan.Leaves)),
	}
	group.remaining.Store(int64(len(plan.Order)))
	processorByName := make(map[string]processor.EventProcessor, len(plan.Order))
	for _, name := range plan.Order {
		node := plan.Nodes[name]
		dependencies := make([]*sequence.Sequence, 0, len(plan.Upstream[name]))
		for _, upstreamName := range plan.Upstream[name] {
			eventProcessor, ok := processorByName[upstreamName]
			if !ok {
				return nil, fmt.Errorf(
					"%w: graph %s: missing upstream processor %s",
					topology.ErrInvalid,
					plan.Name,
					upstreamName,
				)
			}
			dependencies = append(dependencies, eventProcessor.Sequence())
		}

		exceptionHandler := node.ExceptionHandler
		if exceptionHandler == nil {
			exceptionHandler = options.exceptionHandler
		}

		eventProcessor, err := processor.NewBatchEventProcessorWithConfig(
			d.ringBuffer,
			d.ringBuffer.NewBarrier(dependencies...),
			node.Handler,
			processor.BatchConfig[T]{
				ExceptionHandler: exceptionHandler,
				ProducerGating:   false,
				HaltAdvances:     false,
				Node: event.Node{
					GraphName: plan.Name,
					NodeName:  node.Name,
					NodeLabel: node.Label,
				},
				HaltNotifier: group,
			},
		)
		if err != nil {
			return nil, fmt.Errorf("creating graph processor %s: %w", name, err)
		}

		processorByName[name] = eventProcessor
		group.processors = append(group.processors, eventProcessor)
		if plan.Leaves[name] {
			group.leaves = append(group.leaves, eventProcessor.Sequence())
		}
	}

	d.ringBuffer.AddGatingSequences(group.leaves...)
	d.mode = consumerModeGraph
	d.processors = append(d.processors, group.processors...)

	return newHandledGraphProcessors(plan.Snapshot, processorByName), nil
}

// The group owns all leaf gates. Registration finishes populating both slices
// before a processor can start, so exit callbacks only read them.
type graphProcessorHaltNotifier[T any] struct {
	once       sync.Once
	remaining  atomic.Int64
	ringBuffer *ringbuffer.RingBuffer[T]
	processors []processor.EventProcessor
	leaves     []*sequence.Sequence
}

// A leaf can exit before its upstream handlers release their event pointers.
// Keep every gate until the whole graph has stopped touching the ring.
func (notifier *graphProcessorHaltNotifier[T]) NotifyExit() {
	notifier.NotifyHalt()
	if notifier.remaining.Add(-1) != 0 {
		return
	}
	for _, leaf := range notifier.leaves {
		notifier.ringBuffer.RemoveGatingSequence(leaf)
	}
}

func (notifier *graphProcessorHaltNotifier[T]) NotifyHalt() {
	notifier.once.Do(func() {
		for _, p := range notifier.processors {
			p.Stop()
		}
	})
}
