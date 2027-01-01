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
	"time"

	"github.com/photowey/disruptor.go/pkg/disruptor"
	"github.com/photowey/disruptor.go/pkg/event"
	topology "github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/runtimegraph"
	"github.com/photowey/pool.go/pkg/pool"
)

func TestRuntimeGraphWorkersExecuteIndependentNodesConcurrently(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	aStarted := make(chan struct{})
	bStarted := make(chan struct{})
	release := make(chan struct{})
	done := make(chan string, 2)
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-workers").
		MustNode("A", runtimeBlockingHandler{
			name:    "A",
			started: aStarted,
			peer:    bStarted,
			release: release,
			done:    done,
		}).
		MustNode("B", runtimeBlockingHandler{
			name:    "B",
			started: bStarted,
			peer:    aStarted,
			release: release,
			done:    done,
		}).
		MustNode("C", runtimeRecordingHandler{
			name:    "C",
			handled: done,
		}).
		MustEdge(topology.StartNode, "A").
		MustEdge(topology.StartNode, "B").
		MustEdge("A", "C").
		MustEdge("B", "C").
		MustEdge("C", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	processors, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphWorkers[longEvent](2),
	)
	if err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer d.Stop()

	publishValues(t, d.RingBuffer(), 1)
	waitForRuntimeSignal(t, aStarted, "A started")
	waitForRuntimeSignal(t, bStarted, "B started")
	close(release)
	wantRuntimeHandlersAnyOrder(t, done, []string{"A", "B", "C"})
	waitForSequenceValue(t, processors.Sequence(), 0)
}

func TestRuntimeGraphRejectsWorkersAndExecutorTogether(t *testing.T) {
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-worker-conflict").
		MustNode("A", runtimeRecordingHandler{}).
		MustEdge(topology.StartNode, "A").
		MustEdge("A", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	_, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphWorkers[longEvent](2),
		disruptor.WithRuntimeGraphExecutor[longEvent](runtimeInlineExecutor{}),
	)
	if err == nil {
		t.Fatal("handle runtime graph error is nil, want conflict")
	}
}

func TestRuntimeGraphExternalExecutorIsCallerOwned(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	exec := &runtimeLifecycleExecutor{
		Executor: runtimeInlineExecutor{},
	}
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-external-pool").
		MustNode("A", runtimeRecordingHandler{}).
		MustEdge(topology.StartNode, "A").
		MustEdge("A", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	processors, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphExecutor[longEvent](exec),
	)
	if err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	publishValues(t, d.RingBuffer(), 1)
	waitForSequenceValue(t, processors.Sequence(), 0)
	d.Stop()
	if err := d.Wait(); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if exec.shutdowns.Load() != 0 {
		t.Fatalf("external pool shutdowns = %d, want 0", exec.shutdowns.Load())
	}
}

func TestRuntimeGraphExecutorFailureUsesExceptionKindExecutor(t *testing.T) {
	executeErr := errors.New("pool execute failed")
	recorder := newRuntimeExceptionRecorder()
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-pool-failure").
		MustNode("A", runtimeRecordingHandler{}).
		MustEdge(topology.StartNode, "A").
		MustEdge("A", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	if _, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphExecutor[longEvent](runtimeFailingExecutor{
			err: executeErr,
		}),
		disruptor.WithRuntimeGraphExceptionHandler[longEvent](recorder),
	); err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	publishValues(t, d.RingBuffer(), 1)
	if err := d.Wait(); !errors.Is(err, executeErr) {
		t.Fatalf("wait error = %v, want execute error", err)
	}
	got := recorder.wait(t)
	if got.Kind != disruptor.RuntimeGraphExceptionKindExecutor {
		t.Fatalf("exception kind = %v, want pool", got.Kind)
	}
}

func TestRuntimeGraphParallelJoinWaitsForInFlightHandlersOnHalt(t *testing.T) {
	handlerErr := errors.New("halt after slow handler")
	finished := make(chan struct{})
	release := make(chan struct{})
	started := make(chan struct{})
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-halt-waits").
		MustNode("slow", runtimeReleaseHandler{
			started:  started,
			release:  release,
			finished: finished,
		}).
		MustNode("fail", event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			<-started
			return handlerErr
		})).
		MustEdge(topology.StartNode, "slow").
		MustEdge(topology.StartNode, "fail").
		MustEdge("slow", topology.EndNode).
		MustEdge("fail", topology.EndNode)

	d := newGraphTestDisruptor(t, 8)
	if _, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphWorkers[longEvent](2),
	); err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	waitErr := make(chan error, 1)
	publishValues(t, d.RingBuffer(), 1)
	go runtimeGraphWait(d, waitErr)
	assertRuntimeWaitBlocked(t, waitErr)
	close(release)
	if err := <-waitErr; !errors.Is(err, handlerErr) {
		t.Fatalf("wait error = %v, want handler error", err)
	}
	waitForRuntimeSignal(t, finished, "slow handler finished")
}

func TestRuntimeGraphExternalExecutorWaitsForInFlightHandlersOnHalt(t *testing.T) {
	handlerErr := errors.New("halt after external pool slow handler")
	finished := make(chan struct{})
	release := make(chan struct{})
	started := make(chan struct{})
	graph := runtimegraph.MustRuntimeGraph[longEvent]("runtime-external-halt-waits").
		MustNode("slow", runtimeReleaseHandler{
			started:  started,
			release:  release,
			finished: finished,
		}).
		MustNode("fail", event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			<-started
			return handlerErr
		})).
		MustEdge(topology.StartNode, "slow").
		MustEdge(topology.StartNode, "fail").
		MustEdge("slow", topology.EndNode).
		MustEdge("fail", topology.EndNode)

	exec, err := pool.NewFixed(
		2,
		pool.WithQueueSize(2),
	)
	if err != nil {
		t.Fatalf("new fixed pool: %v", err)
	}
	defer shutdownRuntimeExecutor(t, exec)

	d := newGraphTestDisruptor(t, 8)
	if _, err := d.HandleRuntimeGraph(
		graph,
		disruptor.WithRuntimeGraphExecutor[longEvent](exec),
	); err != nil {
		t.Fatalf("handle runtime graph: %v", err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}

	waitErr := make(chan error, 1)
	publishValues(t, d.RingBuffer(), 1)
	go runtimeGraphWait(d, waitErr)
	assertRuntimeWaitBlocked(t, waitErr)
	close(release)
	if err := <-waitErr; !errors.Is(err, handlerErr) {
		t.Fatalf("wait error = %v, want handler error", err)
	}
	waitForRuntimeSignal(t, finished, "external pool slow handler finished")
}

func wantRuntimeHandlersAnyOrder(t *testing.T, handled <-chan string, want []string) {
	t.Helper()

	remaining := make(map[string]int, len(want))
	for _, name := range want {
		remaining[name]++
	}
	for range want {
		select {
		case got := <-handled:
			if remaining[got] == 0 {
				t.Fatalf("unexpected handler %q, remaining=%v", got, remaining)
			}
			remaining[got]--
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for handlers; remaining=%v", remaining)
		}
	}
}

func waitForRuntimeSignal(t *testing.T, signal <-chan struct{}, label string) {
	t.Helper()

	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", label)
	}
}

func assertRuntimeWaitBlocked(t *testing.T, waitErr <-chan error) {
	t.Helper()

	select {
	case err := <-waitErr:
		t.Fatalf("wait returned before slow handler was released: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
}

func runtimeGraphWait(d *disruptor.Disruptor[longEvent], waitErr chan<- error) {
	waitErr <- d.Wait()
}

func shutdownRuntimeExecutor(t *testing.T, exec pool.Executor) {
	t.Helper()

	if err := exec.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown runtime pool: %v", err)
	}
}

type runtimeBlockingHandler struct {
	name    string
	started chan<- struct{}
	peer    <-chan struct{}
	release <-chan struct{}
	done    chan<- string
}

func (h runtimeBlockingHandler) OnEvent(request event.Request[longEvent]) error {
	close(h.started)
	<-h.peer
	<-h.release
	h.done <- h.name

	return nil
}

type runtimeReleaseHandler struct {
	started  chan<- struct{}
	release  <-chan struct{}
	finished chan<- struct{}
}

func (h runtimeReleaseHandler) OnEvent(request event.Request[longEvent]) error {
	close(h.started)
	<-h.release
	close(h.finished)

	return nil
}

type runtimeLifecycleExecutor struct {
	pool.Executor
	shutdowns atomic.Int64
}

func (e *runtimeLifecycleExecutor) Shutdown(ctx context.Context) error {
	e.shutdowns.Add(1)

	return e.Executor.Shutdown(ctx)
}

type runtimeFailingExecutor struct {
	err error
}

func (e runtimeFailingExecutor) Execute(pool.ExecuteRequest) error {
	return e.err
}

func (e runtimeFailingExecutor) Shutdown(context.Context) error {
	return nil
}

type runtimeInlineExecutor struct{}

func (runtimeInlineExecutor) Execute(request pool.ExecuteRequest) error {
	if request.Context == nil {
		request.Context = context.Background()
	}
	if err := request.Context.Err(); err != nil {
		return err
	}
	if request.Task == nil {
		return pool.ErrInvalid
	}

	request.Task.Run(request.Context)
	return nil
}

func (runtimeInlineExecutor) Shutdown(context.Context) error {
	return nil
}
