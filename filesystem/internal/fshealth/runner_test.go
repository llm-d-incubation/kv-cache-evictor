//nolint:testpackage // tests exercise the unexported probe runner.
package fshealth

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProbeWritesReadsAndRemovesProbeFile(t *testing.T) {
	cachePath := t.TempDir()

	if err := probeCachePath(cachePath); err != nil {
		t.Fatalf("probeCachePath() = %v, want nil", err)
	}

	entries, err := os.ReadDir(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("probe left %d files, want 0", len(entries))
	}
}

func TestRunPublishesDegradedHeartbeatThenFunctional(t *testing.T) {
	release := make(chan struct{})
	publisher := &recordingPublisher{}
	runner := &Runner{
		podIdentifier: "SHARED_STORAGE",
		pvcNamespace:  "llm-d-cache",
		pvcName:       "kv-cache-pvc",
		probe: func() error {
			<-release
			return nil
		},
		publisher: publisher,
		logger:    testLogger(),
		interval:  20 * time.Millisecond,
		timeout:   5 * time.Millisecond,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runner.Run(ctx); err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
		close(done)
	}()

	waitForEvents(t, publisher, 2, 2*time.Second)
	if states := publisher.states(); states[0] != stateDegraded || states[1] != stateDegraded {
		t.Fatalf("initial states = %v, want two degraded events", states)
	}

	close(release)
	waitForEvent(t, publisher, stateFunctional, 2*time.Second)
	events := publisher.snapshot()
	functionalAt := -1
	for i, event := range events {
		if event.state == stateFunctional {
			functionalAt = i
			break
		}
	}
	if functionalAt < recoverySuccessThreshold+1 {
		t.Fatalf("first functional event at index %d, want at least %d: %+v",
			functionalAt, recoverySuccessThreshold+1, events)
	}
	wantPrefix := []string{stateDegraded, stateDegraded, stateRecovering, stateRecovering}
	if functionalAt != len(wantPrefix) {
		t.Fatalf("events before functional = %+v, want %v", events[:functionalAt], wantPrefix)
	}
	for i, want := range wantPrefix {
		if events[i].state != want {
			t.Fatalf("event %d state = %q, want %q; all events: %+v",
				i, events[i].state, want, events)
		}
	}
	cancel()
	<-done
}

func TestRunRequiresThreeConsecutiveSuccessesAfterDegraded(t *testing.T) {
	results := []error{
		errors.New("write failed"),
		nil,
		errors.New("read failed"),
		nil,
		nil,
		nil,
	}
	var calls int
	publisher := &recordingPublisher{}
	runner := &Runner{
		podIdentifier: "SHARED_STORAGE",
		pvcNamespace:  "llm-d-cache",
		pvcName:       "kv-cache-pvc",
		probe: func() error {
			err := results[calls]
			calls++
			return err
		},
		publisher: publisher,
		logger:    testLogger(),
		interval:  5 * time.Millisecond,
		timeout:   time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runner.Run(ctx); err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
		close(done)
	}()

	waitForEvents(t, publisher, len(results), 2*time.Second)
	events := publisher.snapshot()
	wantStates := []string{
		stateDegraded,
		stateRecovering,
		stateDegraded,
		stateRecovering,
		stateRecovering,
		stateFunctional,
	}
	if len(events) != len(wantStates) {
		t.Fatalf("event count = %d, want %d: %+v", len(events), len(wantStates), events)
	}
	for i, want := range wantStates {
		if events[i].state != want {
			t.Fatalf("event %d state = %q, want %q; all events: %+v",
				i, events[i].state, want, events)
		}
	}
	cancel()
	<-done
}

func TestRunPausesOnDegradedAndStartsCleanupAfterFunctional(t *testing.T) {
	results := []error{errors.New("write failed"), nil, nil, nil}
	var calls atomic.Int32
	var degradedCalls atomic.Int32
	var cleanupCalls atomic.Int32
	cleanupStarted := make(chan struct{}, 1)
	publisher := &recordingPublisher{}
	runner := &Runner{
		podIdentifier: "SHARED_STORAGE",
		probe: func() error {
			index := int(calls.Add(1) - 1)
			if index >= len(results) {
				return nil
			}
			return results[index]
		},
		publisher: publisher,
		logger:    testLogger(),
		interval:  5 * time.Millisecond,
		timeout:   time.Second,
		degradedHandler: func() {
			degradedCalls.Add(1)
		},
		recoveryCleanup: func(context.Context) {
			cleanupCalls.Add(1)
			states := publisher.states()
			if len(states) == 0 || states[len(states)-1] != stateFunctional {
				t.Errorf("cleanup started before functional event: %v", states)
			}
			cleanupStarted <- struct{}{}
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runner.Run(ctx); err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
		close(done)
	}()

	select {
	case <-cleanupStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not start after functional event")
	}
	if degradedCalls.Load() != 1 {
		t.Fatalf("degraded handler calls = %d, want 1", degradedCalls.Load())
	}
	if cleanupCalls.Load() != 1 {
		t.Fatalf("cleanup calls = %d, want 1", cleanupCalls.Load())
	}
	states := publisher.states()
	want := []string{stateDegraded, stateRecovering, stateRecovering, stateFunctional}
	if len(states) < len(want) {
		t.Fatalf("states = %v, want at least %v", states, want)
	}
	for i, state := range want {
		if states[i] != state {
			t.Fatalf("state %d = %q, want %q; all states: %v", i, states[i], state, states)
		}
	}
	cancel()
	<-done
}

func TestRunStopsOnContextCancellation(t *testing.T) {
	publisher := &recordingPublisher{}
	runner := &Runner{
		podIdentifier: "SHARED_STORAGE",
		pvcNamespace:  "llm-d-cache",
		pvcName:       "kv-cache-pvc",
		probe:         func() error { return nil },
		publisher:     publisher,
		logger:        testLogger(),
		interval:      time.Hour,
		timeout:       time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runner.Run(ctx); err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
		close(done)
	}()

	waitForEvent(t, publisher, stateFunctional, 2*time.Second)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
}

func TestRunDoesNotStartAnotherProbeWhilePreviousProbeIsBlocked(t *testing.T) {
	release := make(chan struct{})
	publisher := &recordingPublisher{}
	var activeProbes, startedProbes, maxActiveProbes atomic.Int32
	runner := &Runner{
		podIdentifier: "SHARED_STORAGE",
		pvcNamespace:  "llm-d-cache",
		pvcName:       "kv-cache-pvc",
		probe: func() error {
			current := activeProbes.Add(1)
			for {
				previous := maxActiveProbes.Load()
				if current <= previous || maxActiveProbes.CompareAndSwap(previous, current) {
					break
				}
			}
			startedProbes.Add(1)
			<-release
			activeProbes.Add(-1)
			return nil
		},
		publisher: publisher,
		logger:    testLogger(),
		interval:  10 * time.Millisecond,
		timeout:   5 * time.Millisecond,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runner.Run(ctx); err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
		close(done)
	}()

	waitForEvents(t, publisher, 3, 2*time.Second)
	if startedProbes.Load() != 1 || activeProbes.Load() != 1 || maxActiveProbes.Load() != 1 {
		t.Fatalf(
			"probe counts started/active/max = %d/%d/%d, want 1/1/1",
			startedProbes.Load(), activeProbes.Load(), maxActiveProbes.Load(),
		)
	}

	cancel()
	<-done
	close(release)
	waitForAtomic(t, &activeProbes, 0, 2*time.Second)
}

func TestRunStopsWhenContextIsCanceledWhileProbeIsBlocked(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	publisher := &recordingPublisher{}
	var activeProbes atomic.Int32
	runner := &Runner{
		podIdentifier: "SHARED_STORAGE",
		pvcNamespace:  "llm-d-cache",
		pvcName:       "kv-cache-pvc",
		probe: func() error {
			activeProbes.Add(1)
			started <- struct{}{}
			<-release
			activeProbes.Add(-1)
			return nil
		},
		publisher: publisher,
		logger:    testLogger(),
		interval:  time.Hour,
		timeout:   time.Hour,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runner.Run(ctx); err != nil {
			t.Errorf("Run() = %v, want nil", err)
		}
		close(done)
	}()

	<-started
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop while the probe was blocked")
	}
	if publisher.count() != 0 {
		t.Fatalf("publisher events = %d, want 0 before a probe result", publisher.count())
	}

	close(release)
	waitForAtomic(t, &activeProbes, 0, 2*time.Second)
}

type recordingPublisher struct {
	mutex  sync.Mutex
	events []publishedEvent
}

type publishedEvent struct {
	state        string
	pvcNamespace string
	pvcName      string
}

func (p *recordingPublisher) PublishFSHealth(
	_ context.Context, _, state, pvcNamespace, pvcName string,
) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.events = append(p.events, publishedEvent{
		state:        state,
		pvcNamespace: pvcNamespace,
		pvcName:      pvcName,
	})
	return nil
}

func (p *recordingPublisher) states() []string {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	states := make([]string, len(p.events))
	for i, event := range p.events {
		states[i] = event.state
	}
	return states
}

func (p *recordingPublisher) count() int {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return len(p.events)
}

func waitForEvents(t *testing.T, publisher *recordingPublisher, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if publisher.count() >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("publisher received %d events, want at least %d", publisher.count(), want)
}

func waitForEvent(t *testing.T, publisher *recordingPublisher, state string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, event := range publisher.snapshot() {
			if event.state == state {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("publisher did not receive %q event: %+v", state, publisher.snapshot())
}

func waitForAtomic(t *testing.T, value *atomic.Int32, want int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if value.Load() == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("atomic value = %d, want %d", value.Load(), want)
}

func (p *recordingPublisher) snapshot() []publishedEvent {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return append([]publishedEvent(nil), p.events...)
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestProbeCachePathMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing")
	if err := probeCachePath(path); err == nil {
		t.Fatal("probeCachePath() = nil, want an error for a missing cache path")
	}
}
