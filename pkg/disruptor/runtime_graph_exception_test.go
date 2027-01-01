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
	"sync"
	"testing"
	"time"

	"github.com/photowey/disruptor.go/pkg/disruptor"
	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/expression"
	topology "github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/runtimegraph"
)

func TestRuntimeGraphExceptionHandlerReceivesFailures(t *testing.T) {
	t.Run("handler", func(t *testing.T) {
		handlerErr := errors.New("runtime handler failed")
		recorder := newRuntimeExceptionRecorder()
		graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-handler-error").
			MustNode("A", runtimeRecordingHandler{
				err: handlerErr,
			}).
			MustEdge(topology.StartNode, "A").
			MustEdge("A", topology.EndNode)

		d := newGraphTestDisruptor(t, 8)
		if _, err := d.HandleRuntimeGraph(
			graph,
			disruptor.WithRuntimeGraphExceptionHandler[longEvent](recorder),
		); err != nil {
			t.Fatalf("handle runtime graph: %v", err)
		}
		if err := d.Start(context.Background()); err != nil {
			t.Fatalf("start: %v", err)
		}

		publishValues(t, d.RingBuffer(), 1)
		if err := d.Wait(); !errors.Is(err, handlerErr) {
			t.Fatalf("wait error = %v, want handler error", err)
		}
		got := recorder.wait(t)
		if got.Kind != disruptor.RuntimeGraphExceptionKindHandler {
			t.Fatalf("exception kind = %v, want handler", got.Kind)
		}
		if got.NodeName != "A" {
			t.Fatalf("exception node = %q, want A", got.NodeName)
		}
	})

	t.Run("condition", func(t *testing.T) {
		conditionErr := errors.New("runtime condition failed")
		recorder := newRuntimeExceptionRecorder()
		graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-condition-error").
			MustNode("A", runtimeRecordingHandler{}).
			MustNode("B", runtimeRecordingHandler{}).
			MustEdge(topology.StartNode, "A").
			MustEdge("A", "B", runtimegraph.WhenCondition[longEvent](
				runtimeErrorCondition{
					err: conditionErr,
				},
			)).
			MustEdge("B", topology.EndNode)

		d := newGraphTestDisruptor(t, 8)
		if _, err := d.HandleRuntimeGraph(
			graph,
			disruptor.WithRuntimeGraphExceptionHandler[longEvent](recorder),
		); err != nil {
			t.Fatalf("handle runtime graph: %v", err)
		}
		if err := d.Start(context.Background()); err != nil {
			t.Fatalf("start: %v", err)
		}

		publishValues(t, d.RingBuffer(), 1)
		if err := d.Wait(); !errors.Is(err, conditionErr) {
			t.Fatalf("wait error = %v, want condition error", err)
		}
		got := recorder.wait(t)
		if got.Kind != disruptor.RuntimeGraphExceptionKindCondition {
			t.Fatalf("exception kind = %v, want condition", got.Kind)
		}
		if got.EdgeFrom != "A" || got.EdgeTo != "B" {
			t.Fatalf("exception edge = %s -> %s, want A -> B", got.EdgeFrom, got.EdgeTo)
		}
	})
}

func TestRuntimeGraphNodeExceptionHandlerOverridesRuntimeHandlerForHandlerErrors(t *testing.T) {
	retryHandler, err := event.NewRetryExceptionHandler[longEvent](
		1,
		event.ExceptionActionHalt,
	)
	if err != nil {
		t.Fatalf("new retry handler: %v", err)
	}

	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-node-handler-override").
		MustNode(
			"A",
			&runtimeFailOnceHandler{
				err: errors.New("ignored once"),
			},
			runtimegraph.WithNodeExceptionHandler[longEvent](retryHandler),
		).
		MustEdge(topology.StartNode, "A").
		MustEdge("A", topology.EndNode)

	recorder := newRuntimeExceptionRecorder()
	d := newGraphTestDisruptor(t, 8)
	processors, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphExceptionHandler[longEvent](recorder),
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
		t.Fatalf("wait after node-level retry: %v", err)
	}
	recorder.assertNoRequest(t)
}

func TestRuntimeGraphReportsNumberAdapterConditionErrors(t *testing.T) {
	conditionErr := errors.New("runtime decimal compare failed")
	compiler := expression.NewCompiler(
		expression.WithNumberAdapter(runtimeDecimalAdapter{
			err: conditionErr,
		}),
	)
	recorder := newRuntimeExceptionRecorder()
	graph := runtimegraph.MustRuntimeGraph[longEvent](
		"runtime-number-adapter-error",
		runtimegraph.WithExpressionCompiler(compiler),
	).
		MustNode("A", runtimeRecordingHandler{
			set: map[string]any{
				"amount": runtimeDecimalRaw{
					cents: 1125,
				},
			},
		}).
		MustNode("B", runtimeRecordingHandler{}).
		MustEdge(topology.StartNode, "A").
		MustEdge("A", "B", runtimegraph.WhenExpression[longEvent](`${amount} > "bad"`)).
		MustEdge("B", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	if _, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphExceptionHandler[longEvent](recorder),
	); err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	publishValues(t, d.RingBuffer(), 1)
	if err := d.Wait(); !errors.Is(err, conditionErr) {
		t.Fatalf("wait error = %v, want condition error", err)
	}
	got := recorder.wait(t)
	if got.Kind != disruptor.RuntimeGraphExceptionKindCondition {
		t.Fatalf("exception kind = %v, want condition", got.Kind)
	}
	if got.EdgeFrom != "A" || got.EdgeTo != "B" {
		t.Fatalf("exception edge = %s -> %s, want A -> B", got.EdgeFrom, got.EdgeTo)
	}
}

func TestRuntimeGraphReportsPanicKind(t *testing.T) {
	recorder := newRuntimeExceptionRecorder()
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-panic-kind").
		MustNode("A", runtimePanicHandler{}).
		MustEdge(topology.StartNode, "A").
		MustEdge("A", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	if _, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphExceptionHandler[longEvent](recorder),
	); err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	publishValues(t, d.RingBuffer(), 1)
	if err := d.Wait(); err == nil {
		t.Fatal("wait error is nil, want panic error")
	}
	got := recorder.wait(t)
	if got.Kind != disruptor.RuntimeGraphExceptionKindPanic {
		t.Fatalf("exception kind = %v, want panic", got.Kind)
	}
}

func TestRuntimeGraphContinueSkipsFailedConditions(t *testing.T) {
	conditionErr := errors.New("condition failed")
	condition := runtimegraph.WhenCondition[longEvent](runtimeErrorCondition{
		err: conditionErr,
	})
	var failures []disruptor.RuntimeGraphExceptionRequest[longEvent]
	handleFailure := func(request disruptor.RuntimeGraphExceptionRequest[longEvent]) event.ExceptionAction {
		failures = append(failures, request)
		return event.ExceptionActionContinue
	}
	unexpected := errors.New("skipped branch ran")
	graph := runtimegraph.MustRuntimeGraph[longEvent]("conditions").
		MustNode("A", runtimeRecordingHandler{
			err: unexpected,
		}).
		MustNode("B", runtimeRecordingHandler{}).
		MustNode("C", runtimeRecordingHandler{
			err: unexpected,
		}).
		MustNode("D", runtimeRecordingHandler{}).
		MustEdge(topology.StartNode, "A", condition).
		MustEdge(topology.StartNode, "B").
		MustEdge("A", "D").
		MustEdge("B", "C", condition).
		MustEdge("B", "D").
		MustEdge("C", "D").
		MustEdge("D", topology.EndNode)

	d, processors := startRecoveryGraph(t, graph, disruptor.WithRuntimeGraphExceptionHandler[longEvent](
		disruptor.RuntimeGraphExceptionHandlerFunc[longEvent](handleFailure),
	))
	waitForSequenceValue(t, processors.Sequence(), 0)
	d.Stop()
	if err := d.Wait(); err != nil {
		t.Fatal(err)
	}
	if len(failures) != 2 {
		t.Fatalf("failures = %v, want only the two condition failures", failures)
	}
	for _, failure := range failures {
		if failure.Kind != disruptor.RuntimeGraphExceptionKindCondition || !errors.Is(failure.Cause, conditionErr) {
			t.Fatalf("unexpected failure = %+v", failure)
		}
	}
	if first := failures[0]; first.NodeName != "" || first.EdgeFrom != topology.StartNode || first.EdgeTo != "A" {
		t.Fatalf("entry failure = %+v", first)
	}
	if second := failures[1]; second.NodeName != "B" || second.EdgeFrom != "B" || second.EdgeTo != "C" {
		t.Fatalf("node failure = %+v", second)
	}
}

type runtimeErrorCondition struct {
	err error
}

func (c runtimeErrorCondition) Evaluate(
	request runtimegraph.EdgeConditionRequest[longEvent],
) (bool, error) {
	return false, c.err
}

type runtimeFailOnceHandler struct {
	err  error
	once sync.Once
}

func (h *runtimeFailOnceHandler) OnEvent(request event.Request[longEvent]) error {
	var err error
	h.once.Do(func() {
		err = h.err
	})

	return err
}

type runtimePanicHandler struct{}

func (runtimePanicHandler) OnEvent(request event.Request[longEvent]) error {
	panic("runtime graph panic")
}

type runtimeDecimalRaw struct {
	cents int64
}

type runtimeDecimalNumber struct {
	cents int64
}

func (n runtimeDecimalNumber) NumberKind() expression.NumberKind {
	return "runtime.decimal"
}

type runtimeDecimalAdapter struct {
	err error
}

func (a runtimeDecimalAdapter) Convert(
	request expression.ValueConvertRequest,
) (expression.Value, bool, error) {
	value, ok := request.Value.(runtimeDecimalRaw)
	if !ok {
		return expression.Value{}, false, nil
	}

	return expression.Value{
		Kind:   expression.ValueNumber,
		Number: runtimeDecimalNumber(value),
	}, true, nil
}

func (a runtimeDecimalAdapter) CompareNumber(
	request expression.NumberCompareRequest,
) (int, bool, error) {
	if _, ok := request.Left.Number.(runtimeDecimalNumber); !ok {
		return 0, false, nil
	}

	return 0, true, a.err
}

func (a runtimeDecimalAdapter) ConvertNumberToBool(
	request expression.NumberBoolRequest,
) (bool, bool, error) {
	return false, false, nil
}

type runtimeExceptionRecorder struct {
	requests chan disruptor.RuntimeGraphExceptionRequest[longEvent]
}

func newRuntimeExceptionRecorder() runtimeExceptionRecorder {
	return runtimeExceptionRecorder{
		requests: make(chan disruptor.RuntimeGraphExceptionRequest[longEvent], 1),
	}
}

func (r runtimeExceptionRecorder) HandleRuntimeGraphException(
	request disruptor.RuntimeGraphExceptionRequest[longEvent],
) event.ExceptionAction {
	r.requests <- request

	return event.ExceptionActionHalt
}

func (r runtimeExceptionRecorder) wait(
	t *testing.T,
) disruptor.RuntimeGraphExceptionRequest[longEvent] {
	t.Helper()

	select {
	case request := <-r.requests:
		return request
	case <-time.After(300 * time.Millisecond):
		t.Fatal("timed out waiting for runtime graph exception")
	}

	return disruptor.RuntimeGraphExceptionRequest[longEvent]{}
}

func (r runtimeExceptionRecorder) assertNoRequest(t *testing.T) {
	t.Helper()

	select {
	case request := <-r.requests:
		t.Fatalf("unexpected runtime graph exception: %#v", request)
	case <-time.After(50 * time.Millisecond):
	}
}
