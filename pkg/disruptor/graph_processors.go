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
	"sort"

	topology "github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/processor"
	"github.com/photowey/disruptor.go/pkg/sequence"
)

// GraphProcessors looks up the processors in a registered graph. Names and
// Processors return independent slices in node-name order. Snapshot returns
// a copy of the frozen topology.
type GraphProcessors interface {
	Names() []string
	Processors() []processor.EventProcessor
	Processor(name string) (processor.EventProcessor, bool)
	Sequence(name string) (*sequence.Sequence, bool)
	Snapshot() topology.Snapshot
}

type handledGraphProcessors struct {
	names      []string
	processors map[string]processor.EventProcessor
	snapshot   topology.Snapshot
}

func newHandledGraphProcessors(
	snapshot topology.Snapshot,
	processors map[string]processor.EventProcessor,
) *handledGraphProcessors {
	names := make([]string, 0, len(processors))
	for name := range processors {
		names = append(names, name)
	}
	sort.Strings(names)

	return &handledGraphProcessors{
		names:      names,
		processors: processors,
		snapshot:   snapshot,
	}
}

func (p *handledGraphProcessors) Names() []string {
	return append([]string(nil), p.names...)
}

func (p *handledGraphProcessors) Processors() []processor.EventProcessor {
	processors := make([]processor.EventProcessor, 0, len(p.names))
	for _, name := range p.names {
		processors = append(processors, p.processors[name])
	}

	return processors
}

func (p *handledGraphProcessors) Processor(name string) (processor.EventProcessor, bool) {
	eventProcessor, ok := p.processors[name]
	return eventProcessor, ok
}

func (p *handledGraphProcessors) Sequence(name string) (*sequence.Sequence, bool) {
	eventProcessor, ok := p.processors[name]
	if !ok {
		return nil, false
	}

	return eventProcessor.Sequence(), true
}

func (p *handledGraphProcessors) Snapshot() topology.Snapshot {
	return p.snapshot.Copy()
}
