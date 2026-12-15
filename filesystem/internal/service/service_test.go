//nolint:testpackage // tests exercise the unexported activator and worker helpers.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/config"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/disk"
	"github.com/vmihailenco/msgpack/v5"
)

func TestRunDirectoryCleanupRespectsDryRun(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dryRun bool
	}{
		{name: "dry run", dryRun: true},
		{name: "normal run", dryRun: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := config.Config{
					PVCMountPath:        t.TempDir(),
					CacheDirectory:      config.DefaultCacheDirectory,
					CleanupThreshold:    config.DefaultCleanupThreshold,
					TargetThreshold:     config.DefaultTargetThreshold,
					DryRun:              tc.dryRun,
					NumCrawlerProcesses: 1,
					LoggerInterval:      config.DefaultLoggerInterval,
					FileQueueMaxSize:    config.DefaultFileQueueMaxSize,
					FileQueueMinSize:    config.DefaultFileQueueMinSize,
					DeletionBatchSize:   config.DefaultDeletionBatchSize,
					HexBucketLen:        config.DefaultHexBucketLen,
					EnableDirCleanup:    config.DefaultEnableDirCleanup,
					DirCleanupTTL:       config.DefaultDirCleanupTTL,
				}
				bucket := filepath.Join(cfg.PVCMountPath, cfg.CacheDirectory, "model_r0", "abc")
				if err := os.MkdirAll(bucket, 0o750); err != nil {
					t.Fatal(err)
				}
				old := time.Now().Add(-cfg.DirCleanupTTL - time.Second)
				if err := os.Chtimes(bucket, old, old); err != nil {
					t.Fatal(err)
				}

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- Run(ctx, &cfg, testLogger()) }()
				// Wait for the initial scan and any queued cleanup to finish.
				synctest.Wait()
				cancel()
				if err := <-done; err != nil {
					t.Fatalf("Run() = %v, want nil", err)
				}

				_, err := os.Stat(bucket)
				if tc.dryRun && err != nil {
					t.Errorf("dry run must retain the empty cache directory: %v", err)
				}
				if !tc.dryRun && !errors.Is(err, os.ErrNotExist) {
					t.Errorf("normal run must clean the empty cache directory, stat returned %v", err)
				}
			})
		})
	}
}

func TestRunStopsWhenStorageEventPublisherCannotStart(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "cache"), 0o750); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{
		PVCMountPath:          root,
		CacheDirectory:        "cache",
		StorageEventsEndpoint: "unsupported-transport://publisher",
	}
	err := Run(context.Background(), &cfg, testLogger())
	if err == nil || !strings.Contains(err.Error(), "storage event publisher unavailable") {
		t.Fatalf("Run() = %v, want storage event publisher unavailable error", err)
	}
}

func TestRunPublishesFilesystemHealthEvent(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, config.DefaultCacheDirectory)
	if err := os.MkdirAll(cachePath, 0o750); err != nil {
		t.Fatal(err)
	}

	endpoint := "inproc://pvc-evictor-service-fs-health-test"
	cfg := config.Config{
		PVCMountPath:            root,
		CacheDirectory:          config.DefaultCacheDirectory,
		CleanupThreshold:        config.DefaultCleanupThreshold,
		TargetThreshold:         config.DefaultTargetThreshold,
		NumCrawlerProcesses:     1,
		LoggerInterval:          config.DefaultLoggerInterval,
		FileQueueMaxSize:        config.DefaultFileQueueMaxSize,
		FileQueueMinSize:        config.DefaultFileQueueMinSize,
		DeletionBatchSize:       config.DefaultDeletionBatchSize,
		FileAccessTimeThreshold: config.DefaultFileAccessTimeThreshold,
		HexBucketLen:            config.DefaultHexBucketLen,
		EnableDirCleanup:        false,
		DirCleanupTTL:           config.DefaultDirCleanupTTL,
		StorageEventsEndpoint:   endpoint,
		FSHealthPodIdentifier:   config.DefaultFSHealthPodIdentifier,
		FSHealthPVCNamespace:    "llm-d-cache",
		FSHealthPVCName:         "kv-cache-pvc",
		FSHealthProbeInterval:   10 * time.Millisecond,
		FSHealthProbeTimeout:    time.Second,
	}
	assertValidHysteresis(t, &cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, &cfg, testLogger()) }()

	subscriber, err := dialEventSubscriber(ctx, endpoint, "kv@SHARED_STORAGE@_filesystem_health")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = subscriber.Close() }()

	messages := make(chan zmq4.Msg, 1)
	receiveErrors := make(chan error, 1)
	go func() {
		message, err := subscriber.Recv()
		if err != nil {
			receiveErrors <- err
			return
		}
		messages <- message
	}()

	select {
	case message := <-messages:
		assertFSHealthState(t, message, "functional", "llm-d-cache", "kv-cache-pvc")
	case err := <-receiveErrors:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("timeout waiting for filesystem health event")
	}

	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run() = %v, want nil or context deadline", err)
	}
}

func TestRunPublishesDegradedEventWhenMountIsMissingAtStartup(t *testing.T) {
	mountPath := filepath.Join(t.TempDir(), "missing-mount")
	endpoint := "inproc://pvc-evictor-service-fs-health-missing-mount-test"
	cfg := newFSHealthStartupConfig(endpoint, mountPath, config.DefaultCacheDirectory)
	assertValidHysteresis(t, &cfg)
	assertStartupFSHealthEvent(t, &cfg, "degraded")
}

func TestRunPublishesDegradedEventWhenCacheRootIsMissingAtStartup(t *testing.T) {
	mountPath := t.TempDir()
	cacheDirectory := "missing-cache"
	if _, err := os.Stat(filepath.Join(mountPath, cacheDirectory)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cache root stat error = %v, want os.ErrNotExist", err)
	}

	endpoint := "inproc://pvc-evictor-service-fs-health-missing-cache-root-test"
	cfg := newFSHealthStartupConfig(endpoint, mountPath, cacheDirectory)
	assertValidHysteresis(t, &cfg)
	assertStartupFSHealthEvent(t, &cfg, "degraded")
}

func newFSHealthStartupConfig(endpoint, mountPath, cacheDirectory string) config.Config {
	return config.Config{
		PVCMountPath:            mountPath,
		CacheDirectory:          cacheDirectory,
		CleanupThreshold:        config.DefaultCleanupThreshold,
		TargetThreshold:         config.DefaultTargetThreshold,
		NumCrawlerProcesses:     1,
		LoggerInterval:          config.DefaultLoggerInterval,
		FileQueueMaxSize:        config.DefaultFileQueueMaxSize,
		FileQueueMinSize:        config.DefaultFileQueueMinSize,
		DeletionBatchSize:       config.DefaultDeletionBatchSize,
		FileAccessTimeThreshold: config.DefaultFileAccessTimeThreshold,
		HexBucketLen:            config.DefaultHexBucketLen,
		EnableDirCleanup:        false,
		DirCleanupTTL:           config.DefaultDirCleanupTTL,
		StorageEventsEndpoint:   endpoint,
		FSHealthPodIdentifier:   config.DefaultFSHealthPodIdentifier,
		FSHealthPVCNamespace:    "llm-d-cache",
		FSHealthPVCName:         "kv-cache-pvc",
		FSHealthProbeInterval:   10 * time.Millisecond,
		FSHealthProbeTimeout:    time.Second,
	}
}

func assertStartupFSHealthEvent(t *testing.T, cfg *config.Config, wantState string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg, testLogger()) }()

	subscriber, err := dialEventSubscriber(ctx, cfg.StorageEventsEndpoint, "kv@SHARED_STORAGE@_filesystem_health")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = subscriber.Close() }()

	messages := make(chan zmq4.Msg, 1)
	receiveErrors := make(chan error, 1)
	go func() {
		message, err := subscriber.Recv()
		if err != nil {
			receiveErrors <- err
			return
		}
		messages <- message
	}()

	select {
	case message := <-messages:
		assertFSHealthState(t, message, wantState, "llm-d-cache", "kv-cache-pvc")
	case err := <-receiveErrors:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("timeout waiting for startup filesystem health event")
	}

	cancel()
	if err := <-done; err != nil &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run() = %v, want nil or context cancellation", err)
	}
}

func dialEventSubscriber(ctx context.Context, endpoint, topic string) (zmq4.Socket, error) {
	deadline := time.Now().Add(2 * time.Second)
	for {
		subscriber := zmq4.NewSub(ctx, zmq4.WithDialerMaxRetries(0))
		if err := subscriber.SetOption(zmq4.OptionSubscribe, topic); err != nil {
			_ = subscriber.Close()
			return nil, err
		}
		if err := subscriber.Dial(endpoint); err == nil {
			return subscriber, nil
		}
		_ = subscriber.Close()
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("event publisher did not become ready at %q", endpoint)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func assertFSHealthState(
	t *testing.T, message zmq4.Msg, wantState, wantNamespace, wantPVCName string,
) {
	t.Helper()
	if topic := string(message.Frames[0]); topic != "kv@SHARED_STORAGE@_filesystem_health" {
		t.Fatalf("topic = %q", topic)
	}

	var batch []any
	if err := msgpack.Unmarshal(message.Frames[2], &batch); err != nil {
		t.Fatal(err)
	}
	rawEvents, ok := batch[1].([]any)
	if !ok || len(rawEvents) != 1 {
		t.Fatalf("events = %#v, want one event", batch[1])
	}
	event, ok := rawEvents[0].([]any)
	if !ok || len(event) != 5 {
		t.Fatalf("event = %#v, want five fields", rawEvents[0])
	}
	if state, ok := event[3].(string); !ok || state != wantState {
		t.Fatalf("state = %#v, want %q", event[3], wantState)
	}
	identity, ok := event[4].(map[string]any)
	if !ok ||
		identity["pvc_namespace"] != wantNamespace ||
		identity["pvc_name"] != wantPVCName {
		t.Fatalf(
			"PVC identity = %#v, want namespace %q and PVC %q",
			event[4], wantNamespace, wantPVCName,
		)
	}
}

func TestWaitForMountReady(t *testing.T) {
	path := t.TempDir()

	if err := waitForMount(context.Background(), path, testLogger()); err != nil {
		t.Fatalf("waitForMount() = %v, want nil", err)
	}
}

func TestWaitForMountCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	path := filepath.Join(t.TempDir(), "missing")

	if err := waitForMount(ctx, path, testLogger()); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitForMount() = %v, want context.Canceled", err)
	}
}

func TestWaitForCacheRootReady(t *testing.T) {
	path := t.TempDir()

	if err := waitForCacheRoot(context.Background(), path, testLogger()); err != nil {
		t.Fatalf("waitForCacheRoot() = %v, want nil", err)
	}
}

func TestWaitForCacheRootAppearsBeforeTimeout(t *testing.T) {
	oldTimeout := cacheRootWaitTimeoutValue
	oldPollInterval := cacheRootPollIntervalValue
	cacheRootWaitTimeoutValue = time.Second
	cacheRootPollIntervalValue = time.Millisecond
	t.Cleanup(func() {
		cacheRootWaitTimeoutValue = oldTimeout
		cacheRootPollIntervalValue = oldPollInterval
	})

	path := filepath.Join(t.TempDir(), "cache")
	go func() {
		time.Sleep(10 * time.Millisecond)
		if err := os.Mkdir(path, 0o750); err != nil {
			t.Errorf("Mkdir() = %v", err)
		}
	}()

	if err := waitForCacheRoot(context.Background(), path, testLogger()); err != nil {
		t.Fatalf("waitForCacheRoot() = %v, want nil", err)
	}
}

func TestWaitForCacheRootTimesOut(t *testing.T) {
	oldTimeout := cacheRootWaitTimeoutValue
	oldPollInterval := cacheRootPollIntervalValue
	cacheRootWaitTimeoutValue = 10 * time.Millisecond
	cacheRootPollIntervalValue = time.Millisecond
	t.Cleanup(func() {
		cacheRootWaitTimeoutValue = oldTimeout
		cacheRootPollIntervalValue = oldPollInterval
	})

	path := filepath.Join(t.TempDir(), "missing-cache")
	if err := waitForCacheRoot(context.Background(), path, testLogger()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("waitForCacheRoot() = %v, want os.ErrNotExist", err)
	}
}

func TestRunActivatorActivatesDeletion(t *testing.T) {
	path := t.TempDir()
	usage, err := disk.UsageFromStatfs(path)
	if err != nil {
		t.Fatal(err)
	}
	if usage.UsagePercent <= 0 || usage.UsagePercent >= 100 {
		t.Skipf("filesystem usage %v does not support an activation threshold test", usage.UsagePercent)
	}

	cfg := &config.Config{
		PVCMountPath:     path,
		CleanupThreshold: activationCleanupThreshold(usage.UsagePercent),
		TargetThreshold:  activationTargetThreshold(usage.UsagePercent),
		LoggerInterval:   time.Millisecond,
	}
	assertValidHysteresis(t, cfg)

	deletionActive := &atomic.Bool{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runActivator(ctx, cfg, deletionActive, testLogger()); err != nil {
			t.Errorf("runActivator() = %v", err)
		}
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitForCondition(t, func() bool { return deletionActive.Load() })
}

func TestRunActivatorDeactivatesDeletion(t *testing.T) {
	path := t.TempDir()
	usage, err := disk.UsageFromStatfs(path)
	if err != nil {
		t.Fatal(err)
	}
	if usage.UsagePercent <= 0 || usage.UsagePercent >= 100 {
		t.Skipf("filesystem usage %v does not support a deactivation threshold test", usage.UsagePercent)
	}

	cfg := &config.Config{
		PVCMountPath:     path,
		CleanupThreshold: deactivationCleanupThreshold(usage.UsagePercent),
		TargetThreshold:  deactivationTargetThreshold(usage.UsagePercent),
		LoggerInterval:   time.Millisecond,
	}
	assertValidHysteresis(t, cfg)

	deletionActive := &atomic.Bool{}
	deletionActive.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runActivator(ctx, cfg, deletionActive, testLogger()); err != nil {
			t.Errorf("runActivator() = %v", err)
		}
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitForCondition(t, func() bool { return !deletionActive.Load() })
}

func TestRunWorkerConvertsPanicToError(t *testing.T) {
	err := runWorker(context.Background(), func(context.Context) error {
		panic("worker failed")
	})
	if err == nil || !strings.Contains(err.Error(), "worker failed") {
		t.Fatalf("runWorker() = %v, want panic error", err)
	}
}

func TestStartSupervisedWorkerRestartsAfterPanic(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls atomic.Int32
	calledTwice := make(chan struct{})
	var workers sync.WaitGroup
	startSupervisedWorker(ctx, &workers, testLogger(), "test", func(context.Context) error {
		if calls.Add(1) == 1 {
			panic("first run failed")
		}
		close(calledTwice)
		<-ctx.Done()
		return nil
	})

	select {
	case <-calledTwice:
	case <-time.After(2 * time.Second):
		t.Fatal("worker was not restarted after panic")
	}
	cancel()
	workers.Wait()
}

func waitForCondition(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}

func activationCleanupThreshold(usagePercent float64) float64 {
	return usagePercent / 2
}

func activationTargetThreshold(usagePercent float64) float64 {
	return activationCleanupThreshold(usagePercent) / 2
}

func deactivationTargetThreshold(usagePercent float64) float64 {
	return (usagePercent + 100) / 2
}

func deactivationCleanupThreshold(usagePercent float64) float64 {
	return (deactivationTargetThreshold(usagePercent) + 100) / 2
}

func assertValidHysteresis(t *testing.T, cfg *config.Config) {
	t.Helper()
	if cfg.TargetThreshold >= cfg.CleanupThreshold {
		t.Fatalf("invalid hysteresis: target %v is not below cleanup %v", cfg.TargetThreshold, cfg.CleanupThreshold)
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}
