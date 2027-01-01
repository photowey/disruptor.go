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
	"testing/synctest"

	"github.com/photowey/disruptor.go/pkg/event"
	"github.com/photowey/disruptor.go/pkg/graph"
	"github.com/photowey/disruptor.go/pkg/processor"
	"github.com/photowey/disruptor.go/pkg/ringbuffer"
)

type failingLifecycle struct {
	event.Handler[longEvent]
	start       func() error
	shutdownErr error
}

func (h failingLifecycle) OnStart(context.Context) error {
	if h.start != nil {
		return h.start()
	}
	return nil
}

func (h failingLifecycle) OnShutdown(context.Context) error {
	return h.shutdownErr
}

func TestProcessorJoinsHandlerAndShutdownErrors(t *testing.T) {
	d := newGraphTestDisruptor(t, 1)
	handleErr := errors.New("event failed")
	shutdownErr := errors.New("shutdown failed")
	_, err := d.HandleEventsWith(failingLifecycle{
		Handler: event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			return handleErr
		}),
		shutdownErr: shutdownErr,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	publishValues(t, d.RingBuffer(), 1)
	for range 2 {
		if err := d.Wait(); !errors.Is(err, handleErr) || !errors.Is(err, shutdownErr) {
			t.Fatalf("lost terminal error: %v", err)
		}
	}
}

func TestGraphStartupHaltDuringStart(t *testing.T) {
	failure := errors.New("startup event")
	for range 10 {
		d := newGraphTestDisruptor(t, 1)
		g := graph.Must[longEvent]("startup").
			MustNode("A", event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
				return failure
			})).
			MustNode("B", event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
				return nil
			})).
			MustEdge(graph.StartNode, "A").
			MustEdge("A", "B").
			MustEdge("B", graph.EndNode)
		if _, err := d.HandleGraph(g); err != nil {
			t.Fatal(err)
		}
		publishValues(t, d.RingBuffer(), 1)
		if err := d.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := d.Wait(); !errors.Is(err, failure) {
			t.Fatalf("wait: %v", err)
		}
	}
}

func TestGraphFailedStartReleasesUnstartedLeaf(t *testing.T) {
	d := newGraphTestDisruptor(t, 1)
	g := graph.Must[longEvent]("partial-start").
		MustNode("A", runtimeRecordingHandler{}).
		MustNode("B", runtimeRecordingHandler{}).
		MustEdge(graph.StartNode, "A").
		MustEdge("A", "B").
		MustEdge("B", graph.EndNode)
	ps, err := d.HandleGraph(g)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := ps.Processor("A")
	if err := a.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	publishValues(t, d.RingBuffer(), 1)
	if err := d.Start(t.Context()); !errors.Is(err, processor.ErrClosed) {
		t.Fatalf("start = %v, want processor.ErrClosed", err)
	}
	if err := d.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.RingBuffer().TryNext(); err != nil {
		t.Fatalf("gate left after partial start: %v", err)
	}
}

func TestGraphKeepsLeafGateUntilUpstreamExits(t *testing.T) {
	d := newGraphTestDisruptor(t, 1)
	entered := make(chan struct{})
	release := make(chan struct{})
	startErr := errors.New("leaf failed")
	upstream := event.HandlerFunc[longEvent](func(r event.Request[longEvent]) error {
		close(entered)
		<-release
		return nil
	})
	leaf := failingLifecycle{
		start: func() error {
			<-entered
			return startErr
		},
	}
	g := graph.Must[longEvent]("gates").
		MustNode("A", upstream).
		MustNode("B", leaf).
		MustEdge(graph.StartNode, "A").
		MustEdge("A", "B").
		MustEdge("B", graph.EndNode)
	ps, err := d.HandleGraph(g)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	publishValues(t, d.RingBuffer(), 11)
	b, _ := ps.Processor("B")
	if err := b.Wait(); !errors.Is(err, startErr) {
		t.Errorf("leaf error: %v", err)
	}
	if _, err := d.RingBuffer().TryNext(); !errors.Is(err, ringbuffer.ErrInsufficientCapacity) {
		t.Errorf("released a slot still in use upstream: %v", err)
	}
	close(release)
	if err := d.Wait(); !errors.Is(err, startErr) {
		t.Fatalf("graph error: %v", err)
	}
	if _, err := d.RingBuffer().TryNext(); err != nil {
		t.Fatalf("gate not released after graph exit: %v", err)
	}
}

func TestSharedRetryIsPerConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newGraphTestDisruptor(t, 1)
		retrying := make(chan struct{})
		release := make(chan struct{})
		failure := errors.New("first attempt")
		var a, b int
		first := event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			a++
			if a == 1 {
				return failure
			}
			close(retrying)
			<-release
			return nil
		})
		second := event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			<-retrying
			b++
			if b == 1 {
				return failure
			}
			return nil
		})
		policy, err := event.NewRetryExceptionHandler[longEvent](1, event.ExceptionActionContinue)
		if err != nil {
			t.Fatal(err)
		}
		_, err = d.HandleEventsWithOptions([]event.Handler[longEvent]{first, second},
			processor.WithExceptionHandler[longEvent](policy))
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		publishValues(t, d.RingBuffer(), 1)
		synctest.Wait()
		close(release)
		d.Stop()
		if err := d.Wait(); err != nil {
			t.Fatal(err)
		}
		if a != 2 || b != 2 {
			t.Fatalf("attempts A=%d B=%d, want 2 each", a, b)
		}
	})
}

func TestStopEndsRetry(t *testing.T) {
	d := newGraphTestDisruptor(t, 1)
	entered := make(chan struct{})
	var attempts int
	h := event.HandlerFunc[longEvent](func(r event.Request[longEvent]) error {
		attempts++
		if attempts == 1 {
			close(entered)
			<-r.Context.Done()
		}
		return r.Context.Err()
	})
	policy, err := event.NewRetryExceptionHandler[longEvent](10, event.ExceptionActionContinue)
	if err != nil {
		t.Fatal(err)
	}
	_, err = d.HandleEventsWithOptions([]event.Handler[longEvent]{h}, processor.WithExceptionHandler[longEvent](policy))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	publishValues(t, d.RingBuffer(), 1)
	waitForSignal(t, entered)
	d.Stop()
	if err := d.Wait(); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("retried after stop: %d attempts", attempts)
	}
}

type retryLifecycle struct {
	event.ExceptionHandler[longEvent]
	startFailures    int
	shutdownFailures int
}

func (p *retryLifecycle) HandleStartException(event.LifecycleException) event.ExceptionAction {
	p.startFailures++
	return event.ExceptionActionRetry
}

func (p *retryLifecycle) HandleShutdownException(event.LifecycleException) event.ExceptionAction {
	p.shutdownFailures++
	if p.shutdownFailures == 1 {
		return event.ExceptionActionRetry
	}
	return event.ExceptionActionHalt
}

func TestLifecycleRetryPreservesCanceledShutdownFailure(t *testing.T) {
	d := newGraphTestDisruptor(t, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// Retry a recovered startup panic, then cancel during event handling.
	starts := 0
	shutdownErr := errors.New("cleanup failed")
	handler := failingLifecycle{
		start: func() error {
			starts++
			if starts == 1 {
				panic("startup failed")
			}
			return nil
		},
		Handler: event.HandlerFunc[longEvent](func(event.Request[longEvent]) error {
			cancel()
			return nil
		}),
		shutdownErr: shutdownErr,
	}
	policy := &retryLifecycle{
		ExceptionHandler: event.NewFatalExceptionHandler[longEvent](),
	}
	_, err := d.HandleEventsWithOptions(
		[]event.Handler[longEvent]{handler},
		processor.WithExceptionHandler[longEvent](policy),
	)
	if err != nil {
		t.Fatal(err)
	}
	publishValues(t, d.RingBuffer(), 1)
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Wait(); !errors.Is(err, shutdownErr) {
		t.Fatalf("wait = %v, want shutdown failure", err)
	}
	if starts != 2 || policy.startFailures != 1 || policy.shutdownFailures != 1 {
		t.Fatalf("starts = %d, start failures = %d, shutdown failures = %d",
			starts, policy.startFailures, policy.shutdownFailures)
	}
}
