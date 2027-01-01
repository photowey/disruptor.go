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
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/photowey/disruptor.go/pkg/disruptor"
	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
	"github.com/photowey/disruptor.go/pkg/runtimegraph"
	"github.com/photowey/pool.go/pkg/pool"
)

func startRecoveryGraph(
	t *testing.T,
	g *runtimegraph.RuntimeGraph[longEvent],
	opts ...disruptor.RuntimeGraphOption[longEvent],
) (*disruptor.Disruptor[longEvent], disruptor.RuntimeGraphProcessors) {
	t.Helper()
	d := newGraphTestDisruptor(t, 1)
	ps, err := d.HandleRuntimeGraph(g, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	publishValues(t, d.RingBuffer(), 11)
	return d, ps
}

func TestRuntimeGraphWideFrontier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		work := event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			calls.Add(1)
			<-release
			return nil
		})
		g := runtimegraph.MustRuntimeGraph[longEvent]("wide")
		for _, name := range []string{"A", "B", "C", "D", "E"} {
			g.MustNode(name, work).
				MustEdge(graph.StartNode, name).
				MustEdge(name, graph.EndNode)
		}
		d, ps := startRecoveryGraph(t, g, disruptor.WithRuntimeGraphWorkers[longEvent](2))
		synctest.Wait()
		if calls.Load() != 2 {
			t.Errorf("running = %d, want 2", calls.Load())
		}
		close(release)
		synctest.Wait()
		d.Stop()
		if err := d.Wait(); err != nil || calls.Load() != 5 || ps.Sequence().Value() != 0 {
			t.Fatalf("wide frontier: calls=%d seq=%d err=%v", calls.Load(), ps.Sequence().Value(), err)
		}
	})
}

type rejectFirstBranch struct{}

func (rejectFirstBranch) Execute(r pool.ExecuteRequest) error {
	if r.Name == "A" {
		return pool.ErrSaturated
	}
	r.Task.Run(r.Context)
	return nil
}

func (rejectFirstBranch) Shutdown(context.Context) error {
	return nil
}

func TestRuntimeGraphRejectedBranchResolvesJoin(t *testing.T) {
	var joined int
	join := event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
		joined++
		return nil
	})
	g := runtimegraph.MustRuntimeGraph[longEvent]("partial").
		MustNode("A", runtimeRecordingHandler{}).
		MustNode("B", runtimeRecordingHandler{}).
		MustNode("C", join).
		MustNode("D", runtimeRecordingHandler{}).
		MustEdge(graph.StartNode, "A").
		MustEdge(graph.StartNode, "B").
		MustEdge(graph.StartNode, "D").
		MustEdge("A", "C").
		MustEdge("B", "C").
		MustEdge("C", graph.EndNode).
		MustEdge("D", graph.EndNode)
	policy := disruptor.RuntimeGraphExceptionHandlerFunc[longEvent](func(
		r disruptor.RuntimeGraphExceptionRequest[longEvent],
	) event.ExceptionAction {
		if r.Kind == disruptor.RuntimeGraphExceptionKindExecutor && errors.Is(r.Cause, pool.ErrSaturated) {
			return event.ExceptionActionContinue
		}
		return event.ExceptionActionHalt
	})
	d, ps := startRecoveryGraph(t, g, disruptor.WithRuntimeGraphExecutor[longEvent](rejectFirstBranch{}),
		disruptor.WithRuntimeGraphExceptionHandler[longEvent](policy))
	waitForSequenceValue(t, ps.Sequence(), 0)
	d.Stop()
	if err := d.Wait(); err != nil || joined != 1 {
		t.Fatalf("join calls=%d, err=%v", joined, err)
	}
}

func TestRuntimeGraphHaltCancelsSibling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		failure := errors.New("halt")
		a := event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			<-started
			return failure
		})
		b := event.HandlerFunc[longEvent](func(r event.Request[longEvent]) error {
			close(started)
			<-r.Context.Done()
			return r.Context.Err()
		})
		g := runtimegraph.MustRuntimeGraph[longEvent]("halt").
			MustNode("A", a).
			MustNode("B", b).
			MustEdge(graph.StartNode, "A").
			MustEdge(graph.StartNode, "B").
			MustEdge("A", graph.EndNode).
			MustEdge("B", graph.EndNode)
		d, _ := startRecoveryGraph(t, g, disruptor.WithRuntimeGraphWorkers[longEvent](2))
		result := make(chan error, 1)
		go runtimeGraphWait(d, result)
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, failure) {
				t.Fatalf("lost original failure: %v", err)
			}
		default:
			d.Stop()
			t.Fatalf("halt required external Stop: %v", <-result)
		}
	})
}

func TestRuntimeGraphHaltInterruptsBlockingSubmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec, err := pool.NewFixed(1)
		if err != nil {
			t.Fatal(err)
		}
		defer shutdownRuntimeExecutor(t, exec)
		failure := errors.New("first task failed")
		wait := event.HandlerFunc[longEvent](func(r event.Request[longEvent]) error {
			<-r.Context.Done()
			return r.Context.Err()
		})
		g := runtimegraph.MustRuntimeGraph[longEvent]("blocking-submit").
			MustNode("A", runtimeRecordingHandler{
				err: failure,
			}).
			MustNode("B", wait).
			MustNode("C", wait)
		for _, name := range []string{"A", "B", "C"} {
			g.MustEdge(graph.StartNode, name).
				MustEdge(name, graph.EndNode)
		}
		d, _ := startRecoveryGraph(t, g, disruptor.WithRuntimeGraphExecutor[longEvent](exec))
		result := make(chan error, 1)
		go runtimeGraphWait(d, result)
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, failure) {
				t.Fatalf("lost original failure: %v", err)
			}
		default:
			d.Stop()
			t.Fatalf("blocked Execute prevented halt: %v", <-result)
		}
	})
}

type panicAfterDispatch struct {
	started <-chan struct{}
}

func (e panicAfterDispatch) Execute(r pool.ExecuteRequest) error {
	go r.Task.Run(r.Context)
	<-e.started
	panic("acceptance hook failed")
}

func (panicAfterDispatch) Shutdown(context.Context) error {
	return nil
}

func TestRuntimeGraphExecutorPanicAfterHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		failure := errors.New("worker failure")
		h := event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			close(started)
			<-release
			return failure
		})
		g := runtimegraph.MustRuntimeGraph[longEvent]("handoff").
			MustNode("A", h).
			MustEdge(graph.StartNode, "A").
			MustEdge("A", graph.EndNode)
		d, _ := startRecoveryGraph(t, g, disruptor.WithRuntimeGraphExecutor[longEvent](panicAfterDispatch{
			started,
		}))
		result := make(chan error, 1)
		go runtimeGraphWait(d, result)
		synctest.Wait()
		if _, err := d.RingBuffer().TryNext(); !errors.Is(err, ringbuffer.ErrInsufficientCapacity) {
			t.Errorf("slot released while accepted task was running: %v", err)
		}
		close(release)
		if err := <-result; !errors.Is(err, failure) {
			t.Fatalf("lost running task result: %v", err)
		}
	})
}

type rejectRetryExecutor struct {
	attempts int
}

func (e *rejectRetryExecutor) Execute(r pool.ExecuteRequest) error {
	if r.Name == "A" {
		e.attempts++
		if e.attempts > 1 {
			return pool.ErrSaturated
		}
	}
	r.Task.Run(r.Context)
	return nil
}

func (*rejectRetryExecutor) Shutdown(context.Context) error {
	return nil
}

type retryResetRecorder struct {
	event.ExceptionHandler[longEvent]
	resets []int64
}

func (r *retryResetRecorder) ResetRetry(sequence int64) {
	r.resets = append(r.resets, sequence)
}

func TestRuntimeGraphRejectedRetryClearsBudget(t *testing.T) {
	retry, err := event.NewRetryExceptionHandler[longEvent](1, event.ExceptionActionHalt)
	if err != nil {
		t.Fatal(err)
	}
	recorder := &retryResetRecorder{
		ExceptionHandler: retry,
	}
	exec := &rejectRetryExecutor{}
	g := runtimegraph.MustRuntimeGraph[longEvent]("reject-retry").
		MustNode("A", runtimeRecordingHandler{
			err: errors.New("retry"),
		}, runtimegraph.WithNodeExceptionHandler[longEvent](recorder)).
		MustNode("B", runtimeRecordingHandler{}).
		MustEdge(graph.StartNode, "A").
		MustEdge(graph.StartNode, "B").
		MustEdge("A", graph.EndNode).
		MustEdge("B", graph.EndNode)
	policy := disruptor.RuntimeGraphExceptionHandlerFunc[longEvent](func(
		r disruptor.RuntimeGraphExceptionRequest[longEvent],
	) event.ExceptionAction {
		if r.Kind == disruptor.RuntimeGraphExceptionKindExecutor && errors.Is(r.Cause, pool.ErrSaturated) {
			return event.ExceptionActionContinue
		}
		return event.ExceptionActionHalt
	})
	d, ps := startRecoveryGraph(t, g, disruptor.WithRuntimeGraphExecutor[longEvent](exec),
		disruptor.WithRuntimeGraphExceptionHandler[longEvent](policy))
	waitForSequenceValue(t, ps.Sequence(), 0)
	d.Stop()
	if err := d.Wait(); err != nil {
		t.Fatal(err)
	}
	if exec.attempts != 2 || len(recorder.resets) != 1 || recorder.resets[0] != 0 {
		t.Fatalf("submissions=%d retry resets=%v", exec.attempts, recorder.resets)
	}
}

func TestRuntimeGraphConditionPanicDrainsExternalTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec, err := pool.NewFixed(2, pool.WithQueueSize(2))
		if err != nil {
			t.Fatal(err)
		}
		defer shutdownRuntimeExecutor(t, exec)
		started := make(chan struct{})
		release := make(chan struct{})
		a := event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			<-started
			return nil
		})
		b := event.HandlerFunc[longEvent](func(r event.Request[longEvent]) error {
			close(started)
			<-release
			if r.Event.Value != 11 {
				t.Errorf("slot overwritten: %d", r.Event.Value)
			}
			return nil
		})
		condition := runtimegraph.EdgeConditionFunc[longEvent](func(runtimegraph.EdgeConditionRequest[longEvent]) (bool, error) {
			panic("condition failed")
		})
		g := runtimegraph.MustRuntimeGraph[longEvent]("panic").
			MustNode("A", a).
			MustNode("B", b).
			MustEdge(graph.StartNode, "A").
			MustEdge(graph.StartNode, "B").
			MustEdge("A", graph.EndNode, runtimegraph.WhenCondition[longEvent](condition)).
			MustEdge("B", graph.EndNode)
		recorder := newRuntimeExceptionRecorder()
		d, _ := startRecoveryGraph(t, g, disruptor.WithRuntimeGraphExecutor[longEvent](exec),
			disruptor.WithRuntimeGraphExceptionHandler[longEvent](recorder))
		result := make(chan error, 1)
		go runtimeGraphWait(d, result)
		synctest.Wait()
		if len(result) != 0 {
			t.Error("Wait returned while B was running")
		}
		if _, err := d.RingBuffer().TryNext(); !errors.Is(err, ringbuffer.ErrInsufficientCapacity) {
			t.Errorf("released slot while B was running: %v", err)
		}
		close(release)
		if err := <-result; err == nil {
			t.Fatal("lost condition panic")
		}
		got := recorder.wait(t)
		if got.Kind != disruptor.RuntimeGraphExceptionKindPanic || got.EdgeFrom != "A" || got.EdgeTo != graph.EndNode {
			t.Fatalf("panic metadata: %+v", got)
		}
		if err := exec.Execute(pool.ExecuteRequest{
			Task: pool.Noop{},
		}); err != nil {
			t.Fatalf("caller-owned pool closed: %v", err)
		}
	})
}

func TestRuntimeGraphInlineRetryStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls int
	h := event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
		calls++
		cancel()
		return context.Canceled
	})
	retry, err := event.NewRetryExceptionHandler[longEvent](10, event.ExceptionActionHalt)
	if err != nil {
		t.Fatal(err)
	}
	g := runtimegraph.MustRuntimeGraph[longEvent]("retry").
		MustNode("A", h, runtimegraph.WithNodeExceptionHandler[longEvent](retry)).
		MustEdge(graph.StartNode, "A").
		MustEdge("A", graph.EndNode)
	d := newGraphTestDisruptor(t, 1)
	ps, err := d.HandleRuntimeGraph(g)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	publishValues(t, d.RingBuffer(), 1)
	if err := d.Wait(); !errors.Is(err, context.Canceled) || calls != 1 || ps.Sequence().Value() != -1 {
		t.Fatalf("calls=%d sequence=%d err=%v", calls, ps.Sequence().Value(), err)
	}
}
