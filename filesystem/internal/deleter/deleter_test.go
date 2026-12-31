//nolint:testpackage // tests exercise the unexported batch flush helper.
package deleter

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/blockpath"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/config"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/events"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/pending"
)

var deleterEndpointSeq atomic.Uint64

func intPtr(v int) *int {
	return &v
}

func newTestDeleter(cfg *config.Config, publisher EventPublisher) (*Deleter, *pending.Paths) {
	pendingPaths := pending.NewPaths()
	return New(cfg, publisher, pendingPaths), pendingPaths
}

func TestFlushDeletesFileAndQueuesParent(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	filePath := filepath.Join(cachePath, "model_r0", "abc", "de_g0", "0000000000000000.bin")
	if err := os.MkdirAll(filepath.Dir(filePath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, _ := newTestDeleter(&cfg, nil)
	folderQueue := make(chan string, 1)
	deleter.flush(context.Background(), []string{filePath}, folderQueue, slog.New(slog.DiscardHandler))

	if _, err := os.Stat(filePath); !os.IsNotExist(err) {
		t.Fatalf("file still exists after deletion: %v", err)
	}
	if got := <-folderQueue; got != filepath.Dir(filePath) {
		t.Fatalf("queued parent %q, want %q", got, filepath.Dir(filePath))
	}
	if deleter.filesDeleted.Load() != 1 || deleter.bytesFreed.Load() == 0 {
		t.Fatalf("unexpected deletion totals: files=%d bytes=%d", deleter.filesDeleted.Load(), deleter.bytesFreed.Load())
	}
}

func TestFlushDoesNotQueueRecentlyModifiedParent(t *testing.T) {
	root := t.TempDir()
	filePath := filepath.Join(root, "cache", "model_r0", "abc", "de_g0", "0000000000000000.bin")
	if err := os.MkdirAll(filepath.Dir(filePath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		DirCleanupTTL:           time.Hour,
		FileAccessTimeThreshold: 0,
	}
	deleter, _ := newTestDeleter(cfg, nil)
	folderQueue := make(chan string, 1)
	deleter.flush(context.Background(), []string{filePath}, folderQueue, slog.New(slog.DiscardHandler))

	select {
	case parent := <-folderQueue:
		t.Fatalf("queued recently modified parent %q", parent)
	default:
	}
}

func TestFlushQueuesOldParentBeforeDeletionUpdatesMtime(t *testing.T) {
	root := t.TempDir()
	parent := filepath.Join(root, "cache", "model_r0", "abc", "de_g0")
	filePath := filepath.Join(parent, "0000000000000000.bin")
	if err := os.MkdirAll(parent, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(parent, old, old); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		DirCleanupTTL:           time.Minute,
		FileAccessTimeThreshold: 0,
	}
	deleter, _ := newTestDeleter(cfg, nil)
	folderQueue := make(chan string, 1)
	deleter.flush(context.Background(), []string{filePath}, folderQueue, slog.New(slog.DiscardHandler))

	select {
	case got := <-folderQueue:
		if got != parent {
			t.Fatalf("queued parent %q, want %q", got, parent)
		}
	default:
		t.Fatal("old parent was not queued")
	}
}

// Deleting the first file updates the mtime of the directory. The second file
// of the same batch must still use the mtime from before the batch.
func TestFlushQueuesOldParentOnceForSeveralFiles(t *testing.T) {
	root := t.TempDir()
	parent := filepath.Join(root, "cache", "model_r0", "abc", "de_g0")
	if err := os.MkdirAll(parent, 0o750); err != nil {
		t.Fatal(err)
	}
	batch := make([]string, 0, 2)
	for _, name := range []string{"0000000000000000.bin", "0000000000000001.bin"} {
		filePath := filepath.Join(parent, name)
		if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
			t.Fatal(err)
		}
		batch = append(batch, filePath)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(parent, old, old); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		DirCleanupTTL:           time.Minute,
		FileAccessTimeThreshold: 0,
	}
	deleter, _ := newTestDeleter(cfg, nil)
	folderQueue := make(chan string, 2)
	deleter.flush(context.Background(), batch, folderQueue, slog.New(slog.DiscardHandler))

	if got := deleter.filesDeleted.Load(); got != 2 {
		t.Fatalf("deleted %d files, want 2", got)
	}
	if got := len(folderQueue); got != 1 {
		t.Fatalf("queued %d parents, want 1", got)
	}
	if got := <-folderQueue; got != parent {
		t.Fatalf("queued parent %q, want %q", got, parent)
	}
}

func TestFlushDryRunKeepsFile(t *testing.T) {
	root := t.TempDir()
	filePath := filepath.Join(root, "cache", "model_r0", "abc", "de_g0", "0000000000000000.bin")
	if err := os.MkdirAll(filepath.Dir(filePath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{PVCMountPath: root, CacheDirectory: "cache", DryRun: true}
	deleter, _ := newTestDeleter(&cfg, nil)
	deleter.flush(context.Background(), []string{filePath}, make(chan string, 1), slog.New(slog.DiscardHandler))

	if _, err := os.Stat(filePath); err != nil {
		t.Fatalf("dry run removed the file: %v", err)
	}
	if deleter.filesDeleted.Load() != 1 {
		t.Fatalf("dry-run count = %d, want 1", deleter.filesDeleted.Load())
	}
}

func TestTemporaryFileDryRunDoesNotConsumeDeletionLimit(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "cache", "0000000000000001.bin_1.tmp")
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("temporary"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:              root,
		CacheDirectory:            "cache",
		DryRun:                    true,
		DeletionBatchSize:         1,
		DeletionMaxFilesPerSecond: 1,
		TmpFileMinAgeMinutes:      30,
	}
	limiter := NewDeletionLimiter(cfg.DeletionMaxFilesPerSecond)
	deleter := NewWithLimiter(cfg, nil, pending.NewPaths(), limiter)
	stats := deleter.DeleteTemporaryFiles(context.Background(), []string{path}, nil, slog.New(slog.DiscardHandler))

	if stats.Deleted != 1 {
		t.Fatalf("dry-run deleted count = %d, want 1", stats.Deleted)
	}
	if !limiter.nextSlot.IsZero() {
		t.Fatal("dry run consumed a deletion-rate slot")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("dry run removed the file: %v", err)
	}
}

func TestTemporaryFileDryRunStopsWhenContextIsCancelled(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "cache", "0000000000000001.bin_1.tmp")
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("temporary"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:         root,
		CacheDirectory:       "cache",
		DryRun:               true,
		DeletionBatchSize:    1,
		TmpFileMinAgeMinutes: 30,
	}
	deleter := New(cfg, nil, pending.NewPaths())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stats := deleter.DeleteTemporaryFiles(ctx, []string{path}, nil, slog.New(slog.DiscardHandler))

	if stats.Deleted != 0 || stats.SkippedRecent != 0 || stats.Errors != 0 {
		t.Fatalf("temporary-file stats after cancellation = %+v, want zero", stats)
	}
}

func TestFreshTemporaryFileDoesNotConsumeDeletionLimit(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "cache", "0000000000000001.bin_1.tmp")
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("temporary"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:              root,
		CacheDirectory:            "cache",
		DeletionBatchSize:         1,
		DeletionMaxFilesPerSecond: 1,
		TmpFileMinAgeMinutes:      60,
	}
	limiter := NewDeletionLimiter(cfg.DeletionMaxFilesPerSecond)
	deleter := NewWithLimiter(cfg, nil, pending.NewPaths(), limiter)
	stats := deleter.DeleteTemporaryFiles(context.Background(), []string{path}, nil, slog.New(slog.DiscardHandler))

	if stats.SkippedRecent != 1 {
		t.Fatalf("fresh temporary files skipped = %d, want 1", stats.SkippedRecent)
	}
	if !limiter.nextSlot.IsZero() {
		t.Fatal("fresh temporary file consumed a deletion-rate slot")
	}
}

func TestTemporaryFileTouchedWhileWaitingForLimitIsPreserved(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "cache", "0000000000000001.bin_1.tmp")
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("temporary"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:              root,
		CacheDirectory:            "cache",
		DeletionBatchSize:         1,
		DeletionMaxFilesPerSecond: 5,
		TmpFileMinAgeMinutes:      30,
	}
	limiter := NewDeletionLimiter(cfg.DeletionMaxFilesPerSecond)
	if err := limiter.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	touchResult := make(chan error, 1)
	time.AfterFunc(50*time.Millisecond, func() {
		now := time.Now()
		touchResult <- os.Chtimes(path, now, now)
	})

	deleter := NewWithLimiter(cfg, nil, pending.NewPaths(), limiter)
	stats := deleter.DeleteTemporaryFiles(context.Background(), []string{path}, nil, slog.New(slog.DiscardHandler))
	if err := <-touchResult; err != nil {
		t.Fatal(err)
	}

	if stats.Deleted != 0 || stats.SkippedRecent != 1 {
		t.Fatalf("temporary-file stats = %+v, want one recently touched file skipped", stats)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("recently touched temporary file was removed: %v", err)
	}
}

func TestFlushSkipsFileAccessedSinceQueued(t *testing.T) {
	root := t.TempDir()
	filePath := filepath.Join(root, "cache", "model_r0", "abc", "de_g0", "0000000000000000.bin")
	if err := os.MkdirAll(filepath.Dir(filePath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileAccessTimeThreshold: time.Minute,
	}
	deleter, _ := newTestDeleter(cfg, nil)
	deleter.flush(context.Background(), []string{filePath}, make(chan string, 1), slog.New(slog.DiscardHandler))

	if _, err := os.Stat(filePath); err != nil {
		t.Fatalf("deleter removed a file accessed since it was queued: %v", err)
	}
	if deleter.filesDeleted.Load() != 0 {
		t.Fatalf("deleted count = %d, want 0", deleter.filesDeleted.Load())
	}
}

type recordedBatchCall struct {
	modelName string
	batch     []events.BlockRemovedEvent
}

type recordingPublisher struct {
	hashes map[string][]uint64
	calls  []recordedBatchCall
}

func (p *recordingPublisher) PublishBlockRemovedBatch(_ context.Context, modelName string, batch []events.BlockRemovedEvent) error {
	cloned := make([]events.BlockRemovedEvent, 0, len(batch))
	for _, item := range batch {
		var groupIdx *int
		if item.GroupIdx != nil {
			idx := *item.GroupIdx
			groupIdx = &idx
		}
		cloned = append(cloned, events.BlockRemovedEvent{
			BlockHashes: slices.Clone(item.BlockHashes),
			GroupIdx:    groupIdx,
		})
		p.hashes[modelName] = append(p.hashes[modelName], item.BlockHashes...)
	}
	p.calls = append(p.calls, recordedBatchCall{modelName: modelName, batch: cloned})
	return nil
}

type panickingPublisher struct{}

func (p *panickingPublisher) PublishBlockRemovedBatch(context.Context, string, []events.BlockRemovedEvent) error {
	panic("publisher failed")
}

func TestFlushReportsDeletedFilesWhenStoppedMidBatch(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	if err := os.MkdirAll(filepath.Join(cachePath, "model_digest"), 0o750); err != nil {
		t.Fatal(err)
	}
	metadataPath := filepath.Join(cachePath, "model_digest", "config.json")
	if err := os.WriteFile(metadataPath, []byte(`{"model_name":"test-model"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	bucket := filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0")
	if err := os.MkdirAll(bucket, 0o750); err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(bucket, "0000000000000001.bin")
	second := filepath.Join(bucket, "0000000000000002.bin")
	for _, path := range []string{first, second} {
		if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// One file per second: the first file is deleted at once and the
	// second waits for the pacer, which is stopped by the cancel below.
	cfg := &config.Config{PVCMountPath: root, CacheDirectory: "cache", DeletionMaxFilesPerSecond: 1}
	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	deleter, _ := newTestDeleter(cfg, publisher)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	defer cancel()

	deleter.flush(ctx, []string{first, second}, make(chan string, 1), slog.New(slog.DiscardHandler))

	if _, err := os.Stat(second); err != nil {
		t.Fatalf("second file was deleted after the stop: %v", err)
	}
	if deleter.filesDeleted.Load() != 1 {
		t.Fatalf("deleted count = %d, want 1", deleter.filesDeleted.Load())
	}
	if got := publisher.hashes["test-model"]; len(got) != 1 || got[0] != 1 {
		t.Fatalf("published hashes = %v, want [1]", got)
	}
}

func TestFlushStopsBeforeDeletingWhenContextIsAlreadyCancelled(t *testing.T) {
	root := t.TempDir()
	bucket := filepath.Join(root, "cache", "model_r0", "abc", "de_g0")
	if err := os.MkdirAll(bucket, 0o750); err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(bucket, "0000000000000001.bin")
	second := filepath.Join(bucket, "0000000000000002.bin")
	for _, path := range []string{first, second} {
		if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// The default rate is unlimited, so acquisition must still honor the
	// canceled context before either file is deleted.
	cfg := &config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, _ := newTestDeleter(cfg, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	deleter.flush(ctx, []string{first, second}, make(chan string, 1), slog.New(slog.DiscardHandler))

	for _, path := range []string{first, second} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("file was removed after cancellation: %v", err)
		}
	}
	if deleter.filesDeleted.Load() != 0 {
		t.Fatalf("deleted count = %d, want 0", deleter.filesDeleted.Load())
	}
}

func TestModelName(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "cache", "model_digest_r0"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "cache", "model_digest"), 0o750); err != nil {
		t.Fatal(err)
	}
	metadataPath := filepath.Join(root, "cache", "model_digest", "config.json")
	if err := os.WriteFile(metadataPath, []byte(`{"model_name":"test-model"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, _ := newTestDeleter(&cfg, nil)
	modelName, ok := deleter.modelName(filepath.Join(root, "cache", "model_digest_r0", "abc", "de_g0", "hash.bin"))
	if !ok || modelName != "test-model" {
		t.Fatalf("model name = %q, %v; want test-model, true", modelName, ok)
	}
}

// writeCacheFile creates a block file under <cache>/<rankDir>/abc/de_g0 and
// returns its path.
func writeCacheFile(t *testing.T, cachePath, rankDir, name string) string {
	t.Helper()
	bucket := filepath.Join(cachePath, rankDir, "abc", "de_g0")
	if err := os.MkdirAll(bucket, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(bucket, name)
	if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeModelConfig(t *testing.T, cachePath, modelDir, modelName string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(cachePath, modelDir), 0o750); err != nil {
		t.Fatal(err)
	}
	data := []byte(`{"model_name":"` + modelName + `"}`)
	if err := os.WriteFile(filepath.Join(cachePath, modelDir, "config.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func setMetadataDelays(t *testing.T, retry, recheck time.Duration) {
	t.Helper()
	originalRetry, originalRecheck := metadataRetryDelay, metadataRecheckDelay
	metadataRetryDelay, metadataRecheckDelay = retry, recheck
	t.Cleanup(func() { metadataRetryDelay, metadataRecheckDelay = originalRetry, originalRecheck })
}

func TestFlushKeepsOtherModelsEventsWhenOneConfigIsMissing(t *testing.T) {
	setMetadataDelays(t, 0, time.Hour)

	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	writeModelConfig(t, cachePath, "model-a_digest", "model-a")
	missing := writeCacheFile(t, cachePath, "model-b_digest_r0", "0000000000000001.bin")
	first := writeCacheFile(t, cachePath, "model-a_digest_r0", "0000000000000002.bin")

	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	cfg := &config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, _ := newTestDeleter(cfg, publisher)
	logger := slog.New(slog.DiscardHandler)
	deleter.flush(context.Background(), []string{missing, first}, make(chan string, 2), logger)

	if _, err := os.Stat(missing); err != nil {
		t.Fatalf("model-b cache file disappeared without readable config.json: %v", err)
	}
	if _, err := os.Stat(first); !os.IsNotExist(err) {
		t.Fatalf("model-a cache file still exists after deletion: %v", err)
	}
	if got := publisher.hashes["model-a"]; len(got) != 1 || got[0] != 2 {
		t.Fatalf("model-a hashes after first batch = %v, want [2]", got)
	}
	if len(publisher.hashes) != 1 {
		t.Fatalf("published hashes = %v, want only model-a", publisher.hashes)
	}

	// The later batch must not wait on model-b's config.json again before its
	// recheck is due, and model-a must still get its events.
	setMetadataDelays(t, time.Hour, time.Hour)
	secondMissing := writeCacheFile(t, cachePath, "model-b_digest_r0", "0000000000000003.bin")
	second := writeCacheFile(t, cachePath, "model-a_digest_r0", "0000000000000004.bin")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deleter.flush(ctx, []string{secondMissing, second}, make(chan string, 2), logger)

	if ctx.Err() != nil {
		t.Fatal("second batch waited for model-b's config.json retries")
	}
	if got := publisher.hashes["model-a"]; len(got) != 2 || got[1] != 4 {
		t.Fatalf("model-a hashes after second batch = %v, want [2 4]", got)
	}
	if _, ok := publisher.hashes["model-b"]; ok {
		t.Fatalf("published model-b hashes without its config.json: %v", publisher.hashes["model-b"])
	}
	if _, err := os.Stat(secondMissing); err != nil {
		t.Fatalf("second model-b cache file disappeared without readable config.json: %v", err)
	}
}

func TestFlushKeepsFilesWhenStorageEventPublisherIsUnavailable(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	first := writeCacheFile(t, cachePath, "model_digest_r0", "0000000000000001.bin")

	cfg := &config.Config{
		PVCMountPath:              root,
		CacheDirectory:            "cache",
		StorageEventsEndpoint:     "tcp://127.0.0.1:5570",
		FileAccessTimeThreshold:   0,
		DeletionMaxFilesPerSecond: 1,
	}
	deleter, _ := newTestDeleter(cfg, nil)
	deleter.flush(context.Background(), []string{first}, make(chan string, 1), slog.New(slog.DiscardHandler))

	if _, err := os.Stat(first); err != nil {
		t.Fatalf("cache file disappeared even though the event publisher was unavailable: %v", err)
	}
	if got := deleter.filesDeleted.Load(); got != 0 {
		t.Fatalf("deleted count = %d, want 0 while the event publisher is unavailable", got)
	}
	if !deleter.limiter.nextSlot.IsZero() {
		t.Fatal("skipped cache file consumed a deletion-rate slot")
	}
}

func TestFlushResumesModelEventsOnceConfigIsReadable(t *testing.T) {
	setMetadataDelays(t, 0, 0)

	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	first := writeCacheFile(t, cachePath, "model_digest_r0", "0000000000000001.bin")

	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	cfg := &config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, _ := newTestDeleter(cfg, publisher)
	logger := slog.New(slog.DiscardHandler)
	deleter.flush(context.Background(), []string{first}, make(chan string, 1), logger)
	if _, err := os.Stat(first); err != nil {
		t.Fatalf("cache file disappeared without readable config.json: %v", err)
	}
	if len(publisher.hashes) != 0 {
		t.Fatalf("published hashes = %v, want none before config.json exists", publisher.hashes)
	}

	writeModelConfig(t, cachePath, "model_digest", "test-model")
	deleter.flush(context.Background(), []string{first}, make(chan string, 1), logger)

	if got := publisher.hashes["test-model"]; len(got) != 1 || got[0] != 1 {
		t.Fatalf("test-model hashes = %v, want [1]", got)
	}
}

func TestFlushDoesNotWaitForConfigOutsideRankDirectory(t *testing.T) {
	setMetadataDelays(t, time.Hour, time.Hour)

	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	writeModelConfig(t, cachePath, "model_digest", "test-model")
	outside := writeCacheFile(t, cachePath, "not-a-rank-dir", "0000000000000001.bin")
	inside := writeCacheFile(t, cachePath, "model_digest_r0", "0000000000000002.bin")

	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	cfg := &config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, _ := newTestDeleter(cfg, publisher)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deleter.flush(ctx, []string{outside, inside}, make(chan string, 2), slog.New(slog.DiscardHandler))

	if ctx.Err() != nil {
		t.Fatal("flush waited for a config.json that a path outside a rank directory cannot have")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("path outside a rank directory disappeared without a model name: %v", err)
	}
	if got := publisher.hashes["test-model"]; len(got) != 1 || got[0] != 2 {
		t.Fatalf("test-model hashes = %v, want [2]", got)
	}
}

func TestFlushDeletesLegacyLayoutWithoutStorageEvents(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	bucket := filepath.Join(
		cachePath,
		"model",
		"block_size_16_blocks_per_file_256",
		"tp_1_pp_size_1_pcp_size_1",
		"rank_0",
		"bfloat16",
		"ab",
		"de_g0",
	)
	if err := os.MkdirAll(bucket, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(bucket, "0000000000000001.bin")
	if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, _ := newTestDeleter(cfg, nil)
	deleter.flush(context.Background(), []string{path}, make(chan string, 1), slog.New(slog.DiscardHandler))

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("legacy cache file still exists: %v", err)
	}
	if got := deleter.filesDeleted.Load(); got != 1 {
		t.Fatalf("deleted files = %d, want 1", got)
	}
}

func TestFlushKeepsLegacyLayoutWhenStorageEventsAreRequired(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	bucket := filepath.Join(
		cachePath,
		"model",
		"block_size_16_blocks_per_file_256",
		"tp_1_pp_size_1_pcp_size_1",
		"rank_0",
		"bfloat16",
		"ab",
		"de_g0",
	)
	if err := os.MkdirAll(bucket, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(bucket, "0000000000000001.bin")
	if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	cfg := &config.Config{
		PVCMountPath:          root,
		CacheDirectory:        "cache",
		StorageEventsEndpoint: "tcp://127.0.0.1:5570",
	}
	deleter, _ := newTestDeleter(cfg, publisher)
	deleter.flush(context.Background(), []string{path}, make(chan string, 1), slog.New(slog.DiscardHandler))

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("legacy cache file disappeared without an event: %v", err)
	}
	if len(publisher.hashes) != 0 {
		t.Fatalf("published hashes for legacy cache = %v, want none", publisher.hashes)
	}
}

func TestIntervalForRate(t *testing.T) {
	tests := []struct {
		name string
		rate float64
		want time.Duration
	}{
		{name: "no limit", rate: 0, want: 0},
		{name: "negative means no limit", rate: -5, want: 0},
		{name: "NaN means no limit", rate: math.NaN(), want: 0},
		{name: "one per second", rate: 1, want: time.Second},
		{name: "ten per second", rate: 10, want: 100 * time.Millisecond},
		{name: "one billion per second", rate: 1e9, want: time.Nanosecond},
		{name: "above one billion rounds to no limit", rate: 2e9, want: 0},
		{name: "infinity means no limit", rate: math.Inf(1), want: 0},
		{name: "delay just fits", rate: 1.1e-10, want: time.Duration(float64(time.Second) / 1.1e-10)},
		{name: "delay too long uses the longest delay", rate: 1e-10, want: time.Duration(math.MaxInt64)},
		{name: "tiny rate uses the longest delay", rate: 1e-300, want: time.Duration(math.MaxInt64)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := intervalForRate(test.rate)
			if got != test.want {
				t.Fatalf("intervalForRate(%v) = %d, want %d", test.rate, got, test.want)
			}
			if got < 0 {
				t.Fatalf("intervalForRate(%v) = %d, must never be negative", test.rate, got)
			}
		})
	}
}

func TestSharedDeletionLimiterAppliesAcrossDeleters(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	if err := os.MkdirAll(cachePath, 0o750); err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(cachePath, "0000000000000001.bin_1.tmp")
	second := filepath.Join(cachePath, "0000000000000002.bin_2.tmp")
	for _, path := range []string{first, second} {
		if err := os.WriteFile(path, []byte("temporary"), 0o600); err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-time.Hour)
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}

	cfg := &config.Config{
		PVCMountPath:              root,
		CacheDirectory:            "cache",
		DeletionBatchSize:         1,
		DeletionMaxFilesPerSecond: 5,
		TmpFileMinAgeMinutes:      30,
	}
	limiter := NewDeletionLimiter(cfg.DeletionMaxFilesPerSecond)
	firstDeleter := NewWithLimiter(cfg, nil, pending.NewPaths(), limiter)
	secondDeleter := NewWithLimiter(cfg, nil, pending.NewPaths(), limiter)
	logger := slog.New(slog.DiscardHandler)

	start := make(chan struct{})
	results := make(chan TemporaryFileStats, 2)
	go func() {
		<-start
		results <- firstDeleter.DeleteTemporaryFiles(context.Background(), []string{first}, nil, logger)
	}()
	go func() {
		<-start
		results <- secondDeleter.DeleteTemporaryFiles(context.Background(), []string{second}, nil, logger)
	}()

	started := time.Now()
	close(start)
	deleted := (<-results).Deleted + (<-results).Deleted
	if deleted != 2 {
		t.Fatalf("deleters removed %d files, want 2", deleted)
	}
	if elapsed := time.Since(started); elapsed < 100*time.Millisecond {
		t.Fatalf("shared deletion limiter waited %v, want at least 100ms", elapsed)
	}
}

// A huge DELETION_BATCH_SIZE must not make the deleter reserve memory up
// front. Reserving 2^40 strings crashes the process with an out-of-memory error.
func TestRunDoesNotReserveMemoryForHugeBatchSize(t *testing.T) {
	cfg := config.Config{PVCMountPath: t.TempDir(), CacheDirectory: "cache", DeletionBatchSize: 1 << 40}
	deleter, _ := newTestDeleter(&cfg, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 1)
	go func() {
		done <- deleter.Run(ctx, &atomic.Bool{}, make(chan string), nil, slog.New(slog.DiscardHandler))
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after the context was cancelled")
	}
}

func TestFlushReleasesPendingPath(t *testing.T) {
	root := t.TempDir()
	filePath := filepath.Join(root, "cache", "model_r0", "abc", "de_g0", "0000000000000000.bin")
	if err := os.MkdirAll(filepath.Dir(filePath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, pendingPaths := newTestDeleter(cfg, nil)
	if !pendingPaths.Add(filePath) {
		t.Fatal("pending path was already claimed")
	}

	deleter.flush(context.Background(), []string{filePath}, make(chan string, 1), slog.New(slog.DiscardHandler))

	if got := pendingPaths.Len(); got != 0 {
		t.Fatalf("pending paths after flush = %d, want 0", got)
	}
}

func TestReleasePathsAllowsCrawlerToQueueAgain(t *testing.T) {
	cfg := &config.Config{PVCMountPath: t.TempDir(), CacheDirectory: "cache"}
	deleter, pendingPaths := newTestDeleter(cfg, nil)
	path := "/cache/model_r0/abc/de_g0/0000000000000000.bin"
	if !pendingPaths.Add(path) {
		t.Fatal("pending path was already claimed")
	}

	deleter.releasePaths([]string{path})

	if !pendingPaths.Add(path) {
		t.Fatal("path remained pending after release")
	}
}

func TestFlushBatchKeepsFlushSolePendingPathOwner(t *testing.T) {
	root := t.TempDir()
	metadataDir := filepath.Join(root, "cache", "model_digest")
	if err := os.MkdirAll(metadataDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(metadataDir, "config.json"), []byte(`{"model_name":"test-model"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	bucket := filepath.Join(root, "cache", "model_digest_r0", "abc", "de_g0")
	if err := os.MkdirAll(bucket, 0o750); err != nil {
		t.Fatal(err)
	}
	filePath := filepath.Join(bucket, "0000000000000001.bin")
	if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{PVCMountPath: root, CacheDirectory: "cache"}
	deleter, pendingPaths := newTestDeleter(cfg, &panickingPublisher{})
	if !pendingPaths.Add(filePath) {
		t.Fatal("pending path was already claimed")
	}
	batch := []string{filePath}

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("flush did not panic")
			}
		}()
		deleter.flushBatch(context.Background(), &batch, make(chan string, 1), slog.New(slog.DiscardHandler))
	}()

	if len(batch) != 0 {
		t.Fatalf("Run still owns %d paths after flush starts, want 0", len(batch))
	}
	if !pendingPaths.Add(filePath) {
		t.Fatal("crawler could not requeue the path after flush released it")
	}

	deleter.releasePaths(batch)

	if !pendingPaths.Contains(filePath) {
		t.Fatal("Run's deferred cleanup removed a path requeued after flush released it")
	}
}

func TestBlockHashFromPath(t *testing.T) {
	sha256Hex := "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	tests := []struct {
		name string
		file string
		want uint64
		ok   bool
	}{
		{name: "8-byte hash", file: "0000000000000001.bin", want: 1, ok: true},
		{name: "sha256 hash", file: sha256Hex + ".bin", want: 0xd15d6c15b0f00a08, ok: true},
		{name: "xxhash 128-bit hash", file: "0123456789abcdeffedcba9876543210.bin", want: 0xfedcba9876543210, ok: true},
		{name: "uppercase hex", file: "0123456789ABCDEFFEDCBA9876543210.bin", want: 0xfedcba9876543210, ok: true},
		{name: "too short", file: "00000000000001.bin", ok: false},
		{name: "odd number of hex characters", file: "00000000000000001.bin", ok: false},
		{name: "not hex", file: "000000000000000g0000000000000001.bin", ok: false},
		{name: "wrong suffix", file: sha256Hex + ".tmp", ok: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := blockpath.BlockHashFromPath(filepath.Join("/cache", "model_r0", "abc", "de_g0", test.file))
			if ok != test.ok || got != test.want {
				t.Fatalf("blockpath.BlockHashFromPath(%q) = %#x, %v; want %#x, %v", test.file, got, ok, test.want, test.ok)
			}
		})
	}
}

func TestFlushPublishesFullWidthBlockHashes(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	metadataDir := filepath.Join(cachePath, "model_digest")
	if err := os.MkdirAll(metadataDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(metadataDir, "config.json"), []byte(`{"model_name":"test-model"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	bucket := filepath.Join(cachePath, "model_digest_r0", "9f8", "6d_g0")
	if err := os.MkdirAll(bucket, 0o750); err != nil {
		t.Fatal(err)
	}
	filePath := filepath.Join(bucket, "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08.bin")
	if err := os.WriteFile(filePath, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:          root,
		CacheDirectory:        "cache",
		StorageEventsEndpoint: "tcp://127.0.0.1:5570",
	}
	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	deleter, _ := newTestDeleter(cfg, publisher)
	deleter.flush(context.Background(), []string{filePath}, nil, slog.New(slog.DiscardHandler))

	if _, err := os.Stat(filePath); !os.IsNotExist(err) {
		t.Fatalf("file still exists after deletion: %v", err)
	}
	if got := publisher.hashes["test-model"]; len(got) != 1 || got[0] != 0xd15d6c15b0f00a08 {
		t.Fatalf("published hashes = %#x, want [0xd15d6c15b0f00a08]", got)
	}
	if len(publisher.calls) != 1 || len(publisher.calls[0].batch) != 1 ||
		publisher.calls[0].batch[0].GroupIdx == nil || *publisher.calls[0].batch[0].GroupIdx != 0 {
		t.Fatalf("published calls = %+v, want one group 0 event", publisher.calls)
	}
	if deleter.publisher == nil {
		t.Fatal("event publishing was disabled")
	}
}

func writeCacheFileInBucket(t *testing.T, cachePath, rankDir, first, second, name string) string {
	t.Helper()
	bucket := filepath.Join(cachePath, rankDir, first, second)
	if err := os.MkdirAll(bucket, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(bucket, name)
	if err := os.WriteFile(path, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func assertBatchEvents(t *testing.T, got, want []events.BlockRemovedEvent) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d events, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if !slices.Equal(got[i].BlockHashes, want[i].BlockHashes) {
			t.Fatalf("event[%d].BlockHashes = %v, want %v", i, got[i].BlockHashes, want[i].BlockHashes)
		}
		switch {
		case want[i].GroupIdx == nil && got[i].GroupIdx != nil:
			t.Fatalf("event[%d].GroupIdx = %d, want nil", i, *got[i].GroupIdx)
		case want[i].GroupIdx != nil && (got[i].GroupIdx == nil || *got[i].GroupIdx != *want[i].GroupIdx):
			t.Fatalf("event[%d].GroupIdx = %v, want %d", i, got[i].GroupIdx, *want[i].GroupIdx)
		}
	}
}

func TestFlushGroupsMixedGroupsAndSkipsMalformedGroupSuffixes(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	writeModelConfig(t, cachePath, "model_digest", "test-model")

	groupless := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de", "0000000000000010.bin")
	g0 := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g0", "0000000000000001.bin")
	g1SameHash := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g1", "0000000000000001.bin")
	g2a := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g2", "0000000000000020.bin")
	g2b := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g2", "0000000000000021.bin")
	badLeadingZero := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g01", "00000000000000b1.bin")
	badNegative := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g-1", "00000000000000b2.bin")
	badSuffix := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_x0", "00000000000000b3.bin")

	batch := []string{g2a, badLeadingZero, g1SameHash, groupless, badNegative, g0, badSuffix, g2b}
	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	cfg := &config.Config{
		PVCMountPath:          root,
		CacheDirectory:        "cache",
		StorageEventsEndpoint: "tcp://127.0.0.1:5570",
	}
	deleter, pendingPaths := newTestDeleter(cfg, publisher)
	for _, path := range batch {
		if !pendingPaths.Add(path) {
			t.Fatalf("failed to claim pending path %q", path)
		}
	}

	deleter.flush(context.Background(), batch, make(chan string, 10), slog.New(slog.DiscardHandler))

	for _, deleted := range []string{groupless, g0, g1SameHash, g2a, g2b} {
		if _, err := os.Stat(deleted); !os.IsNotExist(err) {
			t.Fatalf("valid file %q still exists: %v", deleted, err)
		}
	}
	for _, retained := range []string{badLeadingZero, badNegative, badSuffix} {
		if _, err := os.Stat(retained); err != nil {
			t.Fatalf("malformed file %q was deleted: %v", retained, err)
		}
	}
	if got := deleter.filesDeleted.Load(); got != 5 {
		t.Fatalf("filesDeleted = %d, want 5", got)
	}
	if got := pendingPaths.Len(); got != 0 {
		t.Fatalf("pendingPaths.Len() = %d, want 0", got)
	}
	if len(publisher.calls) != 1 || publisher.calls[0].modelName != "test-model" {
		t.Fatalf("calls = %+v, want one call for test-model", publisher.calls)
	}
	assertBatchEvents(t, publisher.calls[0].batch, []events.BlockRemovedEvent{
		{BlockHashes: []uint64{0x10}, GroupIdx: nil},
		{BlockHashes: []uint64{0x1}, GroupIdx: intPtr(0)},
		{BlockHashes: []uint64{0x1}, GroupIdx: intPtr(1)},
		{BlockHashes: []uint64{0x20, 0x21}, GroupIdx: intPtr(2)},
	})
}

func TestFlushMalformedGroupSuffixDoesNotConsumeRateLimitOrWaitForConfig(t *testing.T) {
	setMetadataDelays(t, time.Hour, time.Hour)

	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	badLeadingZero := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g01", "0000000000000001.bin")
	badNegative := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g-1", "0000000000000002.bin")

	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	cfg := &config.Config{
		PVCMountPath:              root,
		CacheDirectory:            "cache",
		StorageEventsEndpoint:     "tcp://127.0.0.1:5570",
		DeletionMaxFilesPerSecond: 1,
	}
	deleter, _ := newTestDeleter(cfg, publisher)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	deleter.flush(ctx, []string{badLeadingZero, badNegative}, make(chan string, 2), slog.New(slog.DiscardHandler))

	if ctx.Err() != nil {
		t.Fatal("flush waited for config.json on malformed group suffix paths")
	}
	if !deleter.limiter.nextSlot.IsZero() {
		t.Fatal("malformed group suffix path consumed a deletion-rate slot")
	}
	for _, path := range []string{badLeadingZero, badNegative} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("malformed file %q was removed: %v", path, err)
		}
	}
	if len(publisher.calls) != 0 {
		t.Fatalf("published calls = %+v, want none", publisher.calls)
	}
}

func TestFlushMultiModelMixedGroupsDeterministicOrder(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	writeModelConfig(t, cachePath, "model-a_digest", "model-a")
	writeModelConfig(t, cachePath, "model-b_digest", "model-b")

	bG1 := writeCacheFileInBucket(t, cachePath, "model-b_digest_r0", "abc", "de_g1", "00000000000000b1.bin")
	aG0 := writeCacheFileInBucket(t, cachePath, "model-a_digest_r0", "abc", "de_g0", "00000000000000a0.bin")
	bNil := writeCacheFileInBucket(t, cachePath, "model-b_digest_r0", "abc", "de", "00000000000000b0.bin")
	aNil := writeCacheFileInBucket(t, cachePath, "model-a_digest_r0", "abc", "de", "00000000000000a9.bin")
	aG2 := writeCacheFileInBucket(t, cachePath, "model-a_digest_r0", "abc", "de_g2", "00000000000000a2.bin")

	publisher := &recordingPublisher{hashes: map[string][]uint64{}}
	cfg := &config.Config{
		PVCMountPath:          root,
		CacheDirectory:        "cache",
		StorageEventsEndpoint: "tcp://127.0.0.1:5570",
	}
	deleter, _ := newTestDeleter(cfg, publisher)
	deleter.flush(context.Background(), []string{bG1, aG0, bNil, aNil, aG2}, make(chan string, 5), slog.New(slog.DiscardHandler))

	if len(publisher.calls) != 2 {
		t.Fatalf("got %d publish calls, want 2: %+v", len(publisher.calls), publisher.calls)
	}
	if publisher.calls[0].modelName != "model-a" {
		t.Fatalf("first call model = %q, want model-a", publisher.calls[0].modelName)
	}
	assertBatchEvents(t, publisher.calls[0].batch, []events.BlockRemovedEvent{
		{BlockHashes: []uint64{0xa9}, GroupIdx: nil},
		{BlockHashes: []uint64{0xa0}, GroupIdx: intPtr(0)},
		{BlockHashes: []uint64{0xa2}, GroupIdx: intPtr(2)},
	})
	if publisher.calls[1].modelName != "model-b" {
		t.Fatalf("second call model = %q, want model-b", publisher.calls[1].modelName)
	}
	assertBatchEvents(t, publisher.calls[1].batch, []events.BlockRemovedEvent{
		{BlockHashes: []uint64{0xb0}, GroupIdx: nil},
		{BlockHashes: []uint64{0xb1}, GroupIdx: intPtr(1)},
	})
}

func TestFlushEndToEndPublishesGroupedWireEvents(t *testing.T) {
	endpoint := fmt.Sprintf("inproc://pvc-evictor-deleter-grouped-%d", deleterEndpointSeq.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	publisher, err := events.NewPublisher(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = publisher.Close() }()

	subscriber := zmq4.NewSub(ctx)
	defer func() { _ = subscriber.Close() }()
	if err := subscriber.SetOption(zmq4.OptionSubscribe, "kv@SHARED_STORAGE@"); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Dial(endpoint); err != nil {
		t.Fatal(err)
	}
	msgCh := make(chan zmq4.Msg, 16)
	errCh := make(chan error, 1)
	go func() {
		for {
			msg, err := subscriber.Recv()
			if err != nil {
				if ctx.Err() == nil {
					errCh <- err
				}
				return
			}
			msgCh <- msg
		}
	}()
	// Wait deterministically for the SUB handshake before flushing real events.
	probeDeadline := time.Now().Add(2 * time.Second)
	var probeSeq uint64
	for probeSeq == 0 {
		if time.Now().After(probeDeadline) {
			t.Fatal("timed out waiting for subscriber readiness")
		}
		if err := publisher.PublishBlockRemovedBatch(ctx, "ready-probe", []events.BlockRemovedEvent{{BlockHashes: []uint64{0}}}); err != nil {
			t.Fatal(err)
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case msg := <-msgCh:
			timer.Stop()
			if string(msg.Frames[0]) == "kv@SHARED_STORAGE@ready-probe" {
				probeSeq = binary.BigEndian.Uint64(msg.Frames[1])
			}
		case err := <-errCh:
			timer.Stop()
			t.Fatal(err)
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatal("context cancelled waiting for subscriber readiness")
		}
	}

	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	writeModelConfig(t, cachePath, "model_digest", "test-model")
	groupless := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de", "0000000000000001.bin")
	g0 := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g0", "0000000000000002.bin")
	g1 := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g1", "0000000000000003.bin")
	malformed := writeCacheFileInBucket(t, cachePath, "model_digest_r0", "abc", "de_g01", "00000000000000b1.bin")

	cfg := &config.Config{
		PVCMountPath:          root,
		CacheDirectory:        "cache",
		StorageEventsEndpoint: endpoint,
		DirCleanupTTL:         0,
	}
	deleter, _ := newTestDeleter(cfg, publisher)
	folderQueue := make(chan string, 10)
	deleter.flush(ctx, []string{g1, malformed, groupless, g0}, folderQueue, slog.New(slog.DiscardHandler))

	if _, err := os.Stat(malformed); err != nil {
		t.Fatalf("malformed file was deleted: %v", err)
	}
	close(folderQueue)
	var queuedDirs []string
	for dir := range folderQueue {
		queuedDirs = append(queuedDirs, dir)
	}
	slices.Sort(queuedDirs)
	wantDirs := []string{
		filepath.Join(cachePath, "model_digest_r0", "abc", "de"),
		filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0"),
		filepath.Join(cachePath, "model_digest_r0", "abc", "de_g1"),
	}
	if !slices.Equal(queuedDirs, wantDirs) {
		t.Fatalf("queuedDirs = %v, want %v", queuedDirs, wantDirs)
	}

	var msg zmq4.Msg
	for {
		select {
		case candidate := <-msgCh:
			if string(candidate.Frames[0]) == "kv@SHARED_STORAGE@test-model" {
				msg = candidate
			}
		case err := <-errCh:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal("timeout waiting for BlockRemoved wire event")
		}
		if len(msg.Frames) > 0 {
			break
		}
	}

	if got := binary.BigEndian.Uint64(msg.Frames[1]); got <= probeSeq {
		t.Fatalf("sequence = %d, want > probeSeq %d", got, probeSeq)
	}
	var batch []any
	if err := msgpack.Unmarshal(msg.Frames[2], &batch); err != nil {
		t.Fatal(err)
	}
	rawEvents := batch[1].([]any)
	if len(rawEvents) != 3 {
		t.Fatalf("got %d events in batch, want 3: %#v", len(rawEvents), rawEvents)
	}
	e0 := rawEvents[0].([]any)
	e1 := rawEvents[1].([]any)
	e2 := rawEvents[2].([]any)
	if len(e0) != 3 || e0[0] != "BlockRemoved" || e0[1].([]any)[0] != uint64(1) {
		t.Fatalf("groupless wire event = %#v, want 3-element array with hash 1", e0)
	}
	if len(e1) != 4 || e1[0] != "BlockRemoved" || e1[1].([]any)[0] != uint64(2) || e1[3] != int8(0) {
		t.Fatalf("group 0 wire event = %#v, want 4-element array with hash 2 and group 0", e1)
	}
	if len(e2) != 4 || e2[0] != "BlockRemoved" || e2[1].([]any)[0] != uint64(3) || e2[3] != int8(1) {
		t.Fatalf("group 1 wire event = %#v, want 4-element array with hash 3 and group 1", e2)
	}
}
