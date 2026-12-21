package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/cacheusers"
)

func TestCacheResetterCleansCacheAndKeepsInternalWorkersStopped(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	if err := os.MkdirAll(cachePath, 0o750); err != nil {
		t.Fatal(err)
	}
	cacheFile := filepath.Join(cachePath, "old.bin")
	metadataFile := filepath.Join(cachePath, "config.json")
	for _, path := range []string{cacheFile, metadataFile} {
		if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	gate := cacheusers.NewGate()
	gate.Pause()
	resetter := &cacheResetter{
		cachePath:    cachePath,
		logger:       testLogger(),
		gate:         gate,
		resetTimeout: time.Second,
		discard:      func() {},
	}
	resetter.Start(context.Background())

	waitForFileState(t, cacheFile, false)
	waitForFileState(t, metadataFile, false)
	if err := gate.TryEnter(context.Background()); !errors.Is(err, cacheusers.ErrPaused) {
		t.Fatalf("TryEnter() after successful cleanup = %v, want ErrPaused", err)
	}
}

func TestCacheResetterKeepsWorkersStoppedAfterPartialFailure(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	if err := os.MkdirAll(cachePath, 0o750); err != nil {
		t.Fatal(err)
	}
	firstFile := filepath.Join(cachePath, "first.bin")
	secondFile := filepath.Join(cachePath, "second.bin")
	for _, path := range []string{firstFile, secondFile} {
		if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	gate := cacheusers.NewGate()
	gate.Pause()
	resetter := &cacheResetter{
		cachePath:    cachePath,
		logger:       testLogger(),
		gate:         gate,
		resetTimeout: time.Second,
		discard:      func() {},
		reset: func(context.Context) error {
			if err := os.Remove(firstFile); err != nil {
				return err
			}
			return errors.New("simulated cleanup failure")
		},
	}
	resetter.Start(context.Background())

	waitForFileState(t, firstFile, false)
	if _, err := os.Stat(secondFile); err != nil {
		t.Fatalf("second cache file stat error = %v, want it to remain", err)
	}
	if err := gate.TryEnter(context.Background()); !errors.Is(err, cacheusers.ErrPaused) {
		t.Fatalf("TryEnter() after partial cleanup failure = %v, want ErrPaused", err)
	}
}

func TestCacheResetterTimeoutIsTerminalFailure(t *testing.T) {
	gate := cacheusers.NewGate()
	gate.Pause()
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	var calls atomic.Int32
	resetter := &cacheResetter{
		cachePath:    t.TempDir(),
		logger:       testLogger(),
		gate:         gate,
		resetTimeout: 10 * time.Millisecond,
		discard:      func() {},
		reset: func(context.Context) error {
			calls.Add(1)
			started <- struct{}{}
			<-release
			return nil
		},
	}

	resetter.Start(context.Background())
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("cleanup did not start")
	}
	deadline := time.Now().Add(time.Second)
	for !resetter.CleanupFailed() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !resetter.CleanupFailed() {
		t.Fatal("cleanup timeout did not become a terminal failure")
	}
	resetter.Start(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("cleanup calls = %d, want 1 after terminal timeout", calls.Load())
	}
	close(release)
}

func TestResetCacheStopsWhenContextIsCanceled(t *testing.T) {
	cachePath := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := resetCache(ctx, cachePath, testLogger()); !errors.Is(err, context.Canceled) {
		t.Fatalf("resetCache() = %v, want context.Canceled", err)
	}
}

func waitForFileState(t *testing.T, path string, wantExists bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, err := os.Stat(path)
		exists := err == nil
		if exists == wantExists {
			return
		}
		time.Sleep(time.Millisecond)
	}
	info, err := os.Stat(path)
	t.Fatalf("file %q exists=%t, want %t; stat=%v info=%v", path, err == nil, wantExists, err, info)
}
