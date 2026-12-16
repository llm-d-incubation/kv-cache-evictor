package cacheusers

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPauseWaitsForActiveUsersAndBlocksNewUsers(t *testing.T) {
	gate := NewGate()
	if err := gate.Enter(context.Background()); err != nil {
		t.Fatal(err)
	}

	paused := make(chan error, 1)
	go func() { paused <- gate.Wait(context.Background()) }()
	gate.Pause()
	select {
	case err := <-paused:
		t.Fatalf("Pause() = %v before active user leaves", err)
	case <-time.After(10 * time.Millisecond):
	}

	if err := gate.TryEnter(context.Background()); !errors.Is(err, ErrPaused) {
		t.Fatalf("TryEnter() = %v, want ErrPaused", err)
	}
	gate.Leave()
	if err := <-paused; err != nil {
		t.Fatalf("Pause() = %v, want nil", err)
	}
	if err := gate.TryEnter(context.Background()); !errors.Is(err, ErrPaused) {
		t.Fatalf("TryEnter() after Pause() = %v, want ErrPaused", err)
	}
}

func TestPauseKeepsGatePausedWhenContextIsCanceled(t *testing.T) {
	gate := NewGate()
	if err := gate.Enter(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	gate.Pause()
	if err := gate.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait() = %v, want context.Canceled", err)
	}
	gate.Leave()
	if err := gate.TryEnter(context.Background()); !errors.Is(err, ErrPaused) {
		t.Fatalf("TryEnter() after canceled Pause() = %v, want ErrPaused", err)
	}
}
