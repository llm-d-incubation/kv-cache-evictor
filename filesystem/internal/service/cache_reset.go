package service

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/cacheusers"
)

type cacheResetter struct {
	cachePath    string
	logger       *slog.Logger
	gate         *cacheusers.Gate
	resetTimeout time.Duration
	discard      func()
	reset        func(context.Context) error

	mu      sync.Mutex
	running bool
	failed  bool
	done    bool
}

// Start begins cleanup without blocking the health worker. The local cache
// workers remain paused for the lifetime of the cleanup operation.
func (r *cacheResetter) Start(ctx context.Context) {
	r.mu.Lock()
	if r.running || r.failed || r.done {
		r.mu.Unlock()
		return
	}
	r.running = true
	r.mu.Unlock()

	done := make(chan error, 1)
	go func() { done <- r.run(ctx) }()

	go func() {
		timer := time.NewTimer(r.resetTimeout)
		defer timer.Stop()
		select {
		case err := <-done:
			r.finish(err)
		case <-timer.C:
			r.logger.Warn("Filesystem cache cleanup exceeded timeout",
				slog.Duration("timeout", r.resetTimeout),
			)
			r.mu.Lock()
			r.running = false
			r.failed = true
			r.mu.Unlock()
		case <-ctx.Done():
			r.mu.Lock()
			r.running = false
			r.failed = true
			r.mu.Unlock()
		}
	}()
}

func (r *cacheResetter) finish(err error) {
	if err != nil {
		r.logger.Warn("Filesystem cache cleanup failed", slog.Any("error", err))
	}
	r.mu.Lock()
	r.running = false
	r.failed = err != nil
	r.done = err == nil
	r.mu.Unlock()
}

func (r *cacheResetter) CleanupFailed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failed
}

func (r *cacheResetter) run(ctx context.Context) error {
	if err := r.gate.Wait(ctx); err != nil {
		return fmt.Errorf("wait for evictor internal workers: %w", err)
	}
	r.discard()
	reset := r.reset
	if reset == nil {
		reset = func(ctx context.Context) error {
			return resetCache(ctx, r.cachePath, r.logger)
		}
	}
	return reset(ctx)
}

// resetCache removes stale cache data below cachePath. It does not preserve
// model metadata because this recovery cleanup does not publish future
// per-block removal events for the cleared data.
func resetCache(ctx context.Context, cachePath string, logger *slog.Logger) error {
	removed := 0
	err := filepath.WalkDir(cachePath, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return fmt.Errorf("walk cache path %q: %w", path, walkErr)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() || strings.HasPrefix(entry.Name(), ".fs-health-probe-") {
			return nil
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove cache file %q: %w", path, err)
		}
		removed++
		return nil
	})
	if err != nil {
		return err
	}
	logger.Info("Filesystem cache cleanup completed",
		slog.String("path", cachePath),
		slog.Int("filesRemoved", removed),
	)
	return nil
}
