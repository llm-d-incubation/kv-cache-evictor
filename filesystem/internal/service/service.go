package service

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/cacheusers"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/cleaner"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/config"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/crawler"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/deleter"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/disk"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/events"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/fshealth"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/pending"
)

type storageEventPublisher interface {
	deleter.EventPublisher
	fshealth.Publisher
}

const (
	cacheRootWaitTimeout  = 5 * time.Minute
	cacheRootPollInterval = 30 * time.Second
)

var (
	cacheRootWaitTimeoutValue  = cacheRootWaitTimeout
	cacheRootPollIntervalValue = cacheRootPollInterval
)

func Run(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	cachePath := filepath.Join(cfg.PVCMountPath, cfg.CacheDirectory)

	var publisher storageEventPublisher
	if cfg.StorageEventsEndpoint != "" {
		// Not cancelled with ctx: the socket must stay open after SIGTERM so
		// the deleter's final flush can still send its BlockRemoved events.
		// The deferred Close below waits briefly for those events to leave,
		// then shuts the socket down.
		created, err := events.NewPublisher(context.WithoutCancel(ctx), cfg.StorageEventsEndpoint)
		if err != nil {
			logger.Error("Storage event publisher unavailable; stopping evictor",
				slog.String("endpoint", cfg.StorageEventsEndpoint), slog.Any("error", err))
			return fmt.Errorf("storage event publisher unavailable for endpoint %q: %w", cfg.StorageEventsEndpoint, err)
		} else {
			publisher = created
			defer func() {
				if err := created.Close(); err != nil {
					logger.Warn("Cannot close storage event publisher", slog.Any("error", err))
				}
			}()
			logger.Info("Storage event publisher ready", slog.String("endpoint", cfg.StorageEventsEndpoint))
		}
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cacheGate := cacheusers.NewGate()
	deletionActive := &atomic.Bool{}
	pendingFilePaths := pending.NewPaths()
	var fileQueue chan string
	var folderQueue chan string
	deletionLimiter := deleter.NewDeletionLimiter(cfg.DeletionMaxFilesPerSecond)
	resetTimeout := cfg.FSHealthResetTimeout
	if resetTimeout <= 0 {
		resetTimeout = config.DefaultFSHealthResetTimeout
	}
	resetter := &cacheResetter{
		cachePath:    cachePath,
		logger:       logger,
		gate:         cacheGate,
		resetTimeout: resetTimeout,
		discard: func() {
			discardQueuedCacheWork(fileQueue, folderQueue, pendingFilePaths)
		},
		reset: func(ctx context.Context) error {
			return resetCache(ctx, cachePath, logger)
		},
	}

	var workers sync.WaitGroup
	// The health runner starts before the mount waits so an unavailable PVC at
	// startup is reported instead of silently blocking before the publisher is
	// created.
	startSupervisedWorker(runCtx, &workers, logger, "filesystem health", func(ctx context.Context) error {
		runner := fshealth.NewRunner(
			cfg.FSHealthPodIdentifier,
			cfg.FSHealthPVCNamespace,
			cfg.FSHealthPVCName,
			cachePath,
			publisher,
			logger,
			cfg.FSHealthProbeInterval,
			cfg.FSHealthProbeTimeout,
		)
		runner.SetDegradedHandler(func() {
			deletionActive.Store(false)
			cacheGate.Pause()
		})
		runner.SetRecoveryCleanup(func(ctx context.Context) {
			if cfg.DryRun {
				logger.Info("Skipping filesystem cache cleanup in dry-run mode")
				return
			}
			resetter.Start(ctx)
		})
		return runner.Run(ctx)
	})

	if err := waitForMount(runCtx, cfg.PVCMountPath, logger); err != nil {
		cancel()
		workers.Wait()
		return err
	}
	if err := waitForCacheRoot(runCtx, cachePath, logger); err != nil {
		cancel()
		workers.Wait()
		return err
	}

	fileQueue = make(chan string, cfg.FileQueueMaxSize)
	// A nil folderQueue disables directory cleanup, including during dry runs.
	// The crawler and deleter skip enqueueing when the queue is nil.
	// The folder cleaner starts only when the queue is initialized.
	if cfg.EnableDirCleanup && !cfg.DryRun {
		folderQueue = make(chan string, cfg.FileQueueMaxSize)
	}

	for workerID, moduloRange := range crawler.HexModuloRanges(cfg.NumCrawlerProcesses) {
		workerID := workerID
		moduloRange := moduloRange
		workerLogger := logger.With(slog.Int("worker", workerID+1))
		startSupervisedWorker(runCtx, &workers, workerLogger, "crawler", func(ctx context.Context) error {
			return crawler.Run(
				ctx,
				cfg,
				moduloRange,
				deletionActive,
				fileQueue,
				folderQueue,
				pendingFilePaths,
				workerLogger,
				deletionLimiter,
				cacheGate,
			)
		})
	}

	startSupervisedWorker(runCtx, &workers, logger, "activator", func(ctx context.Context) error {
		return runActivator(ctx, cfg, deletionActive, logger, cacheGate)
	})

	startSupervisedWorker(runCtx, &workers, logger, "deleter", func(ctx context.Context) error {
		d := deleter.NewWithLimiter(cfg, publisher, pendingFilePaths, deletionLimiter)
		d.SetCacheGate(cacheGate)
		return d.Run(ctx, deletionActive, fileQueue, folderQueue, logger)
	})

	if folderQueue != nil {
		startSupervisedWorker(runCtx, &workers, logger, "folder cleaner", func(ctx context.Context) error {
			return cleaner.Run(ctx, cachePath, folderQueue, logger, cacheGate)
		})
	}

	workers.Wait()
	return nil
}

func discardQueuedCacheWork(
	fileQueue <-chan string,
	folderQueue <-chan string,
	pendingPaths *pending.Paths,
) {
	for {
		select {
		case path := <-fileQueue:
			pendingPaths.Remove(path)
		default:
			goto folders
		}
	}

folders:
	for {
		select {
		case <-folderQueue:
		default:
			return
		}
	}
}

func waitForCacheRoot(ctx context.Context, path string, logger *slog.Logger) error {
	deadline := time.Now().Add(cacheRootWaitTimeoutValue)
	waiting := false

	for {
		if _, err := os.Stat(path); err == nil {
			if waiting {
				logger.Info("Cache root is available; crawler starting", slog.String("path", path))
			}
			return nil
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("cannot access cache root %q: %w", path, err)
		}

		if !waiting {
			logger.Warn(
				"Waiting for model server cache root",
				slog.String("path", path),
				slog.Duration("timeout", cacheRootWaitTimeoutValue),
			)
			waiting = true
		}
		if time.Now().After(deadline) {
			logger.Error(
				"Cache root did not appear before timeout; stopping evictor",
				slog.String("path", path),
				slog.Duration("timeout", cacheRootWaitTimeoutValue),
			)
			return fmt.Errorf("cache root %q was not available after %s: %w", path, cacheRootWaitTimeoutValue, os.ErrNotExist)
		}

		timer := time.NewTimer(cacheRootPollIntervalValue)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func startSupervisedWorker(
	ctx context.Context,
	workers *sync.WaitGroup,
	logger *slog.Logger,
	name string,
	worker func(context.Context) error,
) {
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			err := runWorker(ctx, worker)
			if ctx.Err() != nil {
				return
			}
			logger.Error("Worker exited unexpectedly; restarting", slog.String("worker", name), slog.Any("error", err))
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
}

func runWorker(ctx context.Context, worker func(context.Context) error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic: %v", recovered)
		}
	}()
	return worker(ctx)
}

func runActivator(
	ctx context.Context,
	cfg *config.Config,
	deletionActive *atomic.Bool,
	logger *slog.Logger,
	cacheGates ...*cacheusers.Gate,
) error {
	var cacheGate *cacheusers.Gate
	if len(cacheGates) > 0 {
		cacheGate = cacheGates[0]
	}
	ticker := time.NewTicker(cfg.LoggerInterval)
	defer ticker.Stop()

	for {
		if cacheGate != nil {
			if err := cacheGate.Enter(ctx); err != nil {
				return nil
			}
		}
		usage, err := disk.UsageFromStatfs(cfg.PVCMountPath)
		if cacheGate != nil {
			cacheGate.Leave()
		}
		if err != nil {
			logger.Warn("Cannot read PVC usage", slog.Any("error", err))
		} else {
			if usage.UsagePercent >= cfg.CleanupThreshold && !deletionActive.Load() {
				deletionActive.Store(true)
				logger.Warn(
					"Deletion activated",
					slog.Float64("usagePercent", usage.UsagePercent),
					slog.Float64("threshold", cfg.CleanupThreshold),
				)
			} else if usage.UsagePercent <= cfg.TargetThreshold && deletionActive.Load() {
				deletionActive.Store(false)
				logger.Info(
					"Deletion deactivated",
					slog.Float64("usagePercent", usage.UsagePercent),
					slog.Float64("threshold", cfg.TargetThreshold),
				)
			}
		}

		select {
		case <-ctx.Done():
			deletionActive.Store(false)
			return nil
		case <-ticker.C:
		}
	}
}

func waitForMount(ctx context.Context, path string, logger *slog.Logger) error {
	deadline := time.Now().Add(60 * time.Second)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		if _, err := os.Stat(path); err == nil {
			logger.Info("PVC mount path is ready", slog.String("path", path))
			return nil
		} else if !os.IsNotExist(err) {
			logger.Warn("Cannot check PVC mount path", slog.String("path", path), slog.Any("error", err))
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("PVC mount path %q was not available after 60s: %w", path, os.ErrNotExist)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			logger.Info("Waiting for PVC mount", slog.String("path", path))
		}
	}
}
