//nolint:testpackage // tests exercise the unexported activator and worker helpers.
package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/config"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/disk"
)

var serviceEndpointSeq atomic.Uint64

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
	activationCount := &atomic.Uint64{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runActivator(ctx, cfg, deletionActive, testLogger(), activationCount); err != nil {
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

func TestRunActivatorIncrementsActivationCounter(t *testing.T) {
	path := t.TempDir()
	usageFile := filepath.Join(path, "usage-shift.bin")
	lowUsage, err := disk.UsageFromStatfs(path)
	if err != nil {
		t.Fatal(err)
	}
	if lowUsage.UsagePercent <= 0 || lowUsage.UsagePercent >= 100 {
		t.Skipf("filesystem usage %v does not support an activation counter test", lowUsage.UsagePercent)
	}

	writeUsageFile(t, usageFile, 32<<20)
	highUsage, err := disk.UsageFromStatfs(path)
	if err != nil {
		t.Fatal(err)
	}
	usageDelta := highUsage.UsagePercent - lowUsage.UsagePercent
	if usageDelta <= 0 {
		t.Skipf("filesystem usage did not change after writing the usage file: %v to %v", lowUsage.UsagePercent, highUsage.UsagePercent)
	}

	cfg := &config.Config{
		PVCMountPath:     path,
		CleanupThreshold: lowUsage.UsagePercent + usageDelta/2,
		TargetThreshold:  lowUsage.UsagePercent + usageDelta/4,
		LoggerInterval:   time.Millisecond,
	}
	assertValidHysteresis(t, cfg)

	deletionActive := &atomic.Bool{}
	activationCount := &atomic.Uint64{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runActivator(ctx, cfg, deletionActive, testLogger(), activationCount); err != nil {
			t.Errorf("runActivator() = %v", err)
		}
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitForCondition(t, func() bool {
		return deletionActive.Load() && activationCount.Load() == 1
	})
	if got := activationCount.Load(); got != 1 {
		t.Fatalf("activationCount = %d after initial activation, want 1", got)
	}

	if err := os.Remove(usageFile); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, func() bool { return !deletionActive.Load() })
	if got := activationCount.Load(); got != 1 {
		t.Fatalf("activationCount = %d after deactivation, want 1", got)
	}

	writeUsageFile(t, usageFile, 32<<20)
	waitForCondition(t, func() bool {
		return deletionActive.Load() && activationCount.Load() == 2
	})
	if got := activationCount.Load(); got != 2 {
		t.Fatalf("activationCount = %d after reactivation, want 2", got)
	}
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
	activationCount := &atomic.Uint64{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		if err := runActivator(ctx, cfg, deletionActive, testLogger(), activationCount); err != nil {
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

func writeUsageFile(t *testing.T, path string, size int64) {
	t.Helper()

	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	buffer := bytes.Repeat([]byte{1}, 1<<20)
	remaining := size
	for remaining > 0 {
		written, err := file.Write(buffer)
		if err != nil {
			t.Fatal(err)
		}
		if written == 0 {
			t.Fatal("wrote no filesystem usage data")
		}
		remaining -= int64(written)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func TestRunEndToEndMixedGroupEvictionAndCleanup(t *testing.T) {
	root := t.TempDir()
	usage, err := disk.UsageFromStatfs(root)
	if err != nil {
		t.Fatal(err)
	}
	if usage.UsagePercent <= 0 {
		// Fresh tmpfs mounts start at 0% used; seed a non-cache sibling file so
		// hysteresis thresholds remain valid without skipping the test.
		writeUsageFile(t, filepath.Join(root, "usage-seed.bin"), 4<<20)
		usage, err = disk.UsageFromStatfs(root)
		if err != nil {
			t.Fatal(err)
		}
	}
	if usage.UsagePercent <= 0 || usage.UsagePercent >= 100 {
		t.Skipf("filesystem usage %v does not support an end-to-end eviction test", usage.UsagePercent)
	}

	cachePath := filepath.Join(root, "cache")
	if err := os.MkdirAll(cachePath, 0o750); err != nil {
		t.Fatal(err)
	}
	endpoint := fmt.Sprintf("inproc://pvc-evictor-service-mixed-groups-%d", serviceEndpointSeq.Add(1))
	cfg := config.Config{
		PVCMountPath:          root,
		CacheDirectory:        "cache",
		CleanupThreshold:      activationCleanupThreshold(usage.UsagePercent),
		TargetThreshold:       activationTargetThreshold(usage.UsagePercent),
		NumCrawlerProcesses:   1,
		LoggerInterval:        time.Millisecond,
		FileQueueMaxSize:      16,
		FileQueueMinSize:      16,
		DeletionBatchSize:     3,
		HexBucketLen:          3,
		EnableDirCleanup:      true,
		DirCleanupTTL:         0,
		StorageEventsEndpoint: endpoint,
	}
	assertValidHysteresis(t, &cfg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, &cfg, testLogger()) }()

	subCtx, subCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer subCancel()
	subscriber := zmq4.NewSub(subCtx)
	defer func() { _ = subscriber.Close() }()
	if err := subscriber.SetOption(zmq4.OptionSubscribe, "kv@SHARED_STORAGE@"); err != nil {
		t.Fatal(err)
	}
	dialDeadline := time.Now().Add(2 * time.Second)
	for {
		err = subscriber.Dial(endpoint)
		if err == nil {
			break
		}
		if time.Now().After(dialDeadline) {
			t.Fatalf("failed to dial publisher endpoint %q: %v", endpoint, err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	type observedEvent struct {
		fieldCount int
		hasGroup   bool
		groupIdx   uint64
		hashes     []uint64
	}
	var (
		mu       sync.Mutex
		observed []observedEvent
		recvErr  error
	)
	probeReady := make(chan struct{}, 1)
	recvDone := make(chan struct{})
	go func() {
		defer close(recvDone)
		for {
			msg, err := subscriber.Recv()
			if err != nil {
				if subCtx.Err() == nil {
					mu.Lock()
					recvErr = err
					mu.Unlock()
				}
				return
			}
			topic := string(msg.Frames[0])
			if topic == "kv@SHARED_STORAGE@probe-model" {
				select {
				case probeReady <- struct{}{}:
				default:
				}
				continue
			}
			if topic != "kv@SHARED_STORAGE@test-model" {
				continue
			}
			var batch []any
			if err := msgpack.Unmarshal(msg.Frames[2], &batch); err != nil {
				mu.Lock()
				recvErr = err
				mu.Unlock()
				return
			}
			for _, raw := range batch[1].([]any) {
				ev := raw.([]any)
				var hashes []uint64
				for _, h := range ev[1].([]any) {
					hashes = append(hashes, h.(uint64))
				}
				entry := observedEvent{fieldCount: len(ev), hashes: hashes}
				if len(ev) >= 4 {
					entry.hasGroup = true
					switch v := ev[3].(type) {
					case int8:
						if v < 0 {
							mu.Lock()
							recvErr = fmt.Errorf("negative group_idx %d", v)
							mu.Unlock()
							return
						}
						entry.groupIdx = uint64(v)
					case uint64:
						entry.groupIdx = v
					default:
						mu.Lock()
						recvErr = fmt.Errorf("unexpected group_idx type %T (%#v)", ev[3], ev[3])
						mu.Unlock()
						return
					}
				}
				mu.Lock()
				observed = append(observed, entry)
				mu.Unlock()
			}
		}
	}()

	// Stage canary batches matching DeletionBatchSize until the subscriber
	// receives a probe-model event, confirming the ZMQ SUB handshake is live.
	probeDir := filepath.Join(cachePath, "probe_digest")
	if err := os.MkdirAll(probeDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(probeDir, "config.json"), []byte(`{"model_name":"probe-model"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-2 * time.Hour)
	probeDeadline := time.Now().Add(5 * time.Second)
	for attempt := 0; ; attempt++ {
		select {
		case <-probeReady:
			goto ready
		default:
		}
		if time.Now().After(probeDeadline) {
			t.Fatal("timed out waiting for probe-model subscription readiness")
		}
		stagedProbe := filepath.Join(root, fmt.Sprintf("staged_probe_%d", attempt))
		probeBucket := filepath.Join(stagedProbe, "abc", "de")
		if err := os.MkdirAll(probeBucket, 0o750); err != nil {
			t.Fatal(err)
		}
		var probeFiles []string
		rankName := fmt.Sprintf("probe_digest_r%d", attempt)
		for _, name := range []string{"0000000000000001.bin", "0000000000000002.bin", "0000000000000003.bin"} {
			path := filepath.Join(probeBucket, name)
			if err := os.WriteFile(path, []byte("probe"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, oldTime, oldTime); err != nil {
				t.Fatal(err)
			}
			probeFiles = append(probeFiles, filepath.Join(cachePath, rankName, "abc", "de", name))
		}
		if err := os.Rename(stagedProbe, filepath.Join(cachePath, rankName)); err != nil {
			t.Fatal(err)
		}
		for {
			select {
			case <-probeReady:
				goto ready
			default:
			}
			mu.Lock()
			currentErr := recvErr
			mu.Unlock()
			if currentErr != nil {
				t.Fatalf("subscriber failed during readiness probe: %v", currentErr)
			}
			allDeleted := true
			for _, file := range probeFiles {
				if _, err := os.Stat(file); !os.IsNotExist(err) {
					allDeleted = false
					break
				}
			}
			if allDeleted || time.Now().After(probeDeadline) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
ready:

	modelDir := filepath.Join(cachePath, "model_digest")
	if err := os.MkdirAll(modelDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(modelDir, "config.json"), []byte(`{"model_name":"test-model"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Stage the rank tree outside cachePath and rename it atomically so the
	// crawler sees all buckets together.
	stagedRank := filepath.Join(root, "staged_model_digest_r0")
	for _, spec := range []struct {
		bucket string
		file   string
	}{
		{bucket: "de", file: "0000000000000001.bin"},
		{bucket: "de_g0", file: "0000000000000002.bin"},
		{bucket: "de_g1", file: "0000000000000003.bin"},
		{bucket: "de_g01", file: "00000000000000b1.bin"},
		{bucket: "de_g-1", file: "00000000000000b2.bin"},
	} {
		dir := filepath.Join(stagedRank, "abc", spec.bucket)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, spec.file)
		if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}
	rankDir := filepath.Join(cachePath, "model_digest_r0")
	if err := os.Rename(stagedRank, rankDir); err != nil {
		t.Fatal(err)
	}

	validDirs := []string{
		filepath.Join(rankDir, "abc", "de"),
		filepath.Join(rankDir, "abc", "de_g0"),
		filepath.Join(rankDir, "abc", "de_g1"),
	}
	malformedFiles := []string{
		filepath.Join(rankDir, "abc", "de_g01", "00000000000000b1.bin"),
		filepath.Join(rankDir, "abc", "de_g-1", "00000000000000b2.bin"),
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		allDirsGone := true
		for _, dir := range validDirs {
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				allDirsGone = false
				break
			}
		}
		mu.Lock()
		eventCount := len(observed)
		currentErr := recvErr
		mu.Unlock()
		if currentErr != nil {
			t.Fatalf("subscriber failed: %v", currentErr)
		}
		if allDirsGone && eventCount >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for mixed-group eviction: allDirsGone=%v eventCount=%d", allDirsGone, eventCount)
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	subCancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	<-recvDone

	for _, file := range malformedFiles {
		if _, err := os.Stat(file); err != nil {
			t.Fatalf("malformed file %q was removed: %v", file, err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(observed) != 3 {
		t.Fatalf("observed %d BlockRemoved events, want 3: %+v", len(observed), observed)
	}
	seen := make(map[string]observedEvent, 3)
	for _, ev := range observed {
		for _, hash := range ev.hashes {
			if hash == 0xb1 || hash == 0xb2 {
				t.Fatalf("emitted event for malformed path hash %#x: %+v", hash, observed)
			}
		}
		if !ev.hasGroup {
			seen["nil"] = ev
		} else {
			seen[fmt.Sprintf("g%d", ev.groupIdx)] = ev
		}
	}
	if ev, ok := seen["nil"]; !ok || ev.fieldCount != 3 || !slices.Equal(ev.hashes, []uint64{1}) {
		t.Fatalf("groupless event = %+v (present=%v), want 3-element array [1]", ev, ok)
	}
	if ev, ok := seen["g0"]; !ok || ev.fieldCount != 4 || !slices.Equal(ev.hashes, []uint64{2}) {
		t.Fatalf("group 0 event = %+v (present=%v), want 4-element array [2]", ev, ok)
	}
	if ev, ok := seen["g1"]; !ok || ev.fieldCount != 4 || !slices.Equal(ev.hashes, []uint64{3}) {
		t.Fatalf("group 1 event = %+v (present=%v), want 4-element array [3]", ev, ok)
	}
}
