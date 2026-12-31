//nolint:testpackage // tests exercise the unexported streaming scanner.
package crawler

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/config"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/pending"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/tmpfiles"
)

func TestScanQueuesColdFileAndSkipsHotFile(t *testing.T) {
	root := t.TempDir()
	rankDir := filepath.Join(root, "cache", "model_digest_r0")
	firstBucket := filepath.Join(rankDir, "abc")
	secondBucket := filepath.Join(firstBucket, "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}

	coldFile := filepath.Join(secondBucket, "0000000000000000.bin")
	hotFile := filepath.Join(secondBucket, "0000000000000001.bin")
	writeFile(t, coldFile, "cold")
	writeFile(t, hotFile, "hot")

	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(coldFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            3,
		DirCleanupTTL:           0,
	}
	fileQueue := make(chan string, 10)
	folderQueue := make(chan string, 10)
	stats := Stats{}

	err := scan(
		context.Background(),
		&cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		folderQueue,
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(&cfg, root),
	)
	if err != nil {
		t.Fatal(err)
	}

	if stats.Discovered != 2 || stats.Queued != 1 || stats.SkippedHot != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if got := <-fileQueue; got != coldFile {
		t.Fatalf("queued %q, want %q", got, coldFile)
	}
}

func TestScanProcessesRecursiveLayoutWithTwoCharacterBucket(t *testing.T) {
	root := t.TempDir()
	rankDir := filepath.Join(root, "cache", "model", "rank_0", "dtype")
	secondBucket := filepath.Join(rankDir, "ab", "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}

	coldFile := filepath.Join(secondBucket, "0000000000000000.bin")
	writeFile(t, coldFile, "cold")
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(coldFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            2,
	}
	fileQueue := make(chan string, 1)
	stats := Stats{}

	err := scan(
		context.Background(),
		&cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		make(chan string, 1),
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(&cfg, root),
	)
	if err != nil {
		t.Fatal(err)
	}

	if stats.Queued != 1 {
		t.Fatalf("queued %d files, want 1", stats.Queued)
	}
	if got := <-fileQueue; got != coldFile {
		t.Fatalf("queued %q, want %q", got, coldFile)
	}
}

func TestScanProcessesRecursiveLayoutWhenModelNameEndsWithRankSuffix(t *testing.T) {
	root := t.TempDir()
	rankDir := filepath.Join(
		root, "cache",
		"model_r0",
		"block_size_16_blocks_per_file_256",
		"tp_1_pp_size_1_pcp_size_1",
		"rank_0",
		"bfloat16",
	)
	secondBucket := filepath.Join(rankDir, "ab", "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}

	coldFile := filepath.Join(secondBucket, "0000000000000000.bin")
	writeFile(t, coldFile, "cold")
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(coldFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            2,
	}
	fileQueue := make(chan string, 1)
	stats := Stats{}

	err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		nil,
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root),
	)
	if err != nil {
		t.Fatal(err)
	}

	if stats.Queued != 1 {
		t.Fatalf("queued %d files, want 1", stats.Queued)
	}
	if got := <-fileQueue; got != coldFile {
		t.Fatalf("queued %q, want %q", got, coldFile)
	}
}

func TestRepeatedScansDoNotQueueInvalidBlockFileNameWhenStorageEventsAreRequired(t *testing.T) {
	root := t.TempDir()
	secondBucket := filepath.Join(root, "cache", "model_digest_r0", "abc", "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}
	invalidFile := filepath.Join(secondBucket, "junk.bin")
	writeFile(t, invalidFile, "cold")
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(invalidFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		StorageEventsEndpoint:   "tcp://127.0.0.1:5570",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            3,
	}
	fileQueue := make(chan string, 1)
	stats := Stats{}

	for range 2 {
		err := scan(
			context.Background(),
			cfg,
			filepath.Join(root, "cache"),
			[2]uint64{0, 15},
			&atomic.Bool{},
			fileQueue,
			nil,
			pending.NewPaths(),
			&stats,
			slog.New(slog.DiscardHandler),
			testTmpCleaner(cfg, root),
		)
		if err != nil {
			t.Fatal(err)
		}
	}

	select {
	case path := <-fileQueue:
		t.Fatalf("queued invalid block file name: %q", path)
	default:
	}
	if stats.InvalidEventCandidates != 2 {
		t.Fatalf("invalid event candidates = %d, want 2", stats.InvalidEventCandidates)
	}
}

func TestScanDoesNotQueueLegacyLayoutWhenStorageEventsAreRequired(t *testing.T) {
	root := t.TempDir()
	secondBucket := filepath.Join(
		root,
		"cache",
		"model_r0",
		"block_size_16_blocks_per_file_256",
		"tp_1_pp_size_1_pcp_size_1",
		"rank_0",
		"bfloat16",
		"ab",
		"de_g0",
	)
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}
	unsupportedFile := filepath.Join(secondBucket, "0000000000000000.bin")
	writeFile(t, unsupportedFile, "cold")
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(unsupportedFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		StorageEventsEndpoint:   "tcp://127.0.0.1:5570",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            2,
	}
	fileQueue := make(chan string, 1)
	stats := Stats{}

	err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		nil,
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root),
	)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case path := <-fileQueue:
		t.Fatalf("queued file from unsupported layout: %q", path)
	default:
	}
	if stats.InvalidEventCandidates != 1 {
		t.Fatalf("invalid event candidates = %d, want 1", stats.InvalidEventCandidates)
	}
}

func TestScanQueuesSupportedLayoutWithoutConfigWhenStorageEventsAreRequired(t *testing.T) {
	root := t.TempDir()
	secondBucket := filepath.Join(root, "cache", "model_digest_r0", "abc", "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}
	coldFile := filepath.Join(secondBucket, "0000000000000000.bin")
	writeFile(t, coldFile, "cold")
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(coldFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		StorageEventsEndpoint:   "tcp://127.0.0.1:5570",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            3,
	}
	fileQueue := make(chan string, 1)
	stats := Stats{}

	err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		nil,
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root),
	)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case path := <-fileQueue:
		if path != coldFile {
			t.Fatalf("queued %q, want %q", path, coldFile)
		}
	default:
		t.Fatal("did not queue supported layout while config.json may become readable")
	}
	if stats.InvalidEventCandidates != 0 {
		t.Fatalf("invalid event candidates = %d, want 0", stats.InvalidEventCandidates)
	}
}

func TestScanCleansStaleTemporaryFileWithoutQueueingIt(t *testing.T) {
	root := t.TempDir()
	secondBucket := filepath.Join(root, "cache", "model_digest_r0", "abc", "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}
	tempFile := filepath.Join(secondBucket, "0000000000000000.bin_1.tmp")
	finalBlock := filepath.Join(secondBucket, "0000000000000000.bin")
	writeFile(t, tempFile, "temporary")
	writeFile(t, finalBlock, "final")
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(tempFile, old, old); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		HexBucketLen:            3,
		FileAccessTimeThreshold: time.Hour,
		EnableTmpCleanup:        true,
		TmpFileMinAgeMinutes:    60,
		DeletionBatchSize:       1,
	}
	fileQueue := make(chan string, 10)
	cleaner := tmpfiles.NewTemporaryFileCleaner(cfg, filepath.Join(root, "cache"), nil, slog.New(slog.DiscardHandler), false, nil)

	if err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		nil,
		pending.NewPaths(),
		&Stats{},
		slog.New(slog.DiscardHandler),
		cleaner,
	); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(tempFile); !os.IsNotExist(err) {
		t.Fatalf("stale temporary file still exists: %v", err)
	}
	if _, err := os.Stat(finalBlock); err != nil {
		t.Fatalf("final block was removed: %v", err)
	}
	select {
	case path := <-fileQueue:
		t.Fatalf("temporary file was queued as a cache block: %q", path)
	default:
	}
}

func TestScanDoesNotQueueBucketContainingFreshTemporaryFile(t *testing.T) {
	root := t.TempDir()
	secondBucket := filepath.Join(root, "cache", "model_digest_r0", "abc", "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}
	tempFile := filepath.Join(secondBucket, "0000000000000000.bin_1.tmp")
	writeFile(t, tempFile, "temporary")

	cfg := &config.Config{
		PVCMountPath:         root,
		CacheDirectory:       "cache",
		FileQueueMaxSize:     10,
		FileQueueMinSize:     10,
		HexBucketLen:         3,
		EnableTmpCleanup:     true,
		TmpFileMinAgeMinutes: 60,
		DeletionBatchSize:    1,
	}
	folderQueue := make(chan string, 1)
	cleaner := tmpfiles.NewTemporaryFileCleaner(cfg, filepath.Join(root, "cache"), folderQueue, slog.New(slog.DiscardHandler), false, nil)

	if err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		make(chan string, 10),
		folderQueue,
		pending.NewPaths(),
		&Stats{},
		slog.New(slog.DiscardHandler),
		cleaner,
	); err != nil {
		t.Fatal(err)
	}

	select {
	case path := <-folderQueue:
		t.Fatalf("queued non-empty bucket %q for cleanup", path)
	default:
	}
}

func TestScanCleansTemporaryFilesBeforeColdQueueBackpressure(t *testing.T) {
	root := t.TempDir()
	coldBucket := filepath.Join(root, "cache", "model_digest_r0", "000", "aa_g0")
	tempBucket := filepath.Join(root, "cache", "model_digest_r0", "fff", "aa_g0")
	for _, path := range []string{coldBucket, tempBucket} {
		if err := os.MkdirAll(path, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	coldFile := filepath.Join(coldBucket, "0000000000000000.bin")
	tempFile := filepath.Join(tempBucket, "ffffffffffffffff.bin_1.tmp")
	for _, path := range []string{coldFile, tempFile} {
		writeFile(t, path, "data")
		old := time.Now().Add(-2 * time.Hour)
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileQueueMaxSize:        1,
		FileQueueMinSize:        1,
		HexBucketLen:            3,
		FileAccessTimeThreshold: time.Hour,
		EnableTmpCleanup:        true,
		TmpFileMinAgeMinutes:    60,
		DeletionBatchSize:       1,
	}
	fileQueue := make(chan string, 1)
	fileQueue <- "already queued"
	tmpCleaner := tmpfiles.NewTemporaryFileCleaner(
		cfg, filepath.Join(root, "cache"), nil, slog.New(slog.DiscardHandler), false, nil,
	)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	_ = scan(
		ctx,
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		nil,
		pending.NewPaths(),
		&Stats{},
		slog.New(slog.DiscardHandler),
		tmpCleaner,
	)

	if _, err := os.Stat(tempFile); !os.IsNotExist(err) {
		t.Fatalf("stale temporary file was not cleaned before cold queue backpressure: %v", err)
	}
}

func TestHexModuloRanges(t *testing.T) {
	ranges := HexModuloRanges(4)
	want := [][2]uint64{{0, 3}, {4, 7}, {8, 11}, {12, 15}}
	if len(ranges) != len(want) {
		t.Fatalf("got %d ranges, want %d", len(ranges), len(want))
	}
	for i := range want {
		if ranges[i] != want[i] {
			t.Fatalf("range %d = %v, want %v", i, ranges[i], want[i])
		}
	}
}

func TestScanOffersEmptyFirstBucketOnlyToOwner(t *testing.T) {
	root := t.TempDir()
	rankDir := filepath.Join(root, "cache", "model_digest_r0")
	if err := os.MkdirAll(filepath.Join(rankDir, "abc", "de_g0"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rankDir, "abc", "de_g0", "keep.bin"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyBucket := filepath.Join(rankDir, "00f")
	if err := os.Mkdir(emptyBucket, 0o750); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            3,
		DirCleanupTTL:           0,
	}
	ownerFolders := make(chan string, 1)
	otherFolders := make(chan string, 1)
	stats := Stats{}

	if err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{15, 15},
		&atomic.Bool{},
		make(chan string, 10),
		ownerFolders,
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root),
	); err != nil {
		t.Fatal(err)
	}
	if err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{12, 12},
		&atomic.Bool{},
		make(chan string, 10),
		otherFolders,
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root),
	); err != nil {
		t.Fatal(err)
	}

	if got := <-ownerFolders; got != emptyBucket {
		t.Fatalf("owner queued %q, want %q", got, emptyBucket)
	}
	select {
	case path := <-otherFolders:
		t.Fatalf("non-owner queued %q", path)
	default:
	}
}

func TestScanOffersEmptyFlatRankDirectoryOnceAcrossCrawlers(t *testing.T) {
	root := t.TempDir()
	rankDir := filepath.Join(root, "cache", "model_digest_r17")
	if err := os.MkdirAll(rankDir, 0o750); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:     root,
		CacheDirectory:   "cache",
		FileQueueMaxSize: 10,
		HexBucketLen:     3,
		DirCleanupTTL:    0,
	}
	folderQueue := make(chan string, 8)
	stats := Stats{}

	for _, moduloRange := range HexModuloRanges(8) {
		if err := scan(
			context.Background(),
			cfg,
			filepath.Join(root, "cache"),
			moduloRange,
			&atomic.Bool{},
			make(chan string, 10),
			folderQueue,
			pending.NewPaths(),
			&stats,
			slog.New(slog.DiscardHandler),
			testTmpCleaner(cfg, root),
		); err != nil {
			t.Fatal(err)
		}
	}

	if got := <-folderQueue; got != rankDir {
		t.Fatalf("queued %q, want %q", got, rankDir)
	}
	select {
	case path := <-folderQueue:
		t.Fatalf("queued duplicate empty rank directory: %q", path)
	default:
	}
	if stats.EmptyDirs != 1 {
		t.Fatalf("queued %d empty dirs across crawlers, want 1", stats.EmptyDirs)
	}
}

func TestNextRescanDelay(t *testing.T) {
	tests := []struct {
		previous       time.Duration
		filesQueued    int
		deletionActive bool
		want           time.Duration
	}{
		{previous: time.Minute, filesQueued: 1, deletionActive: true, want: time.Second},
		{previous: time.Second, filesQueued: 1, deletionActive: false, want: 2 * time.Second},
		{previous: time.Second, filesQueued: 0, deletionActive: false, want: 2 * time.Second},
		{previous: time.Minute, filesQueued: 0, deletionActive: true, want: time.Minute},
	}
	for _, test := range tests {
		if got := nextRescanDelay(test.previous, test.filesQueued, test.deletionActive); got != test.want {
			t.Fatalf("nextRescanDelay(%v, %d, %t) = %v, want %v", test.previous, test.filesQueued, test.deletionActive, got, test.want)
		}
	}
}

func TestWaitForRescanWakesWhenDeletionActivatesDuringSweep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	activationCount := &atomic.Uint64{}
	activationCount.Add(1)
	if !waitForRescan(ctx, time.Minute, activationCount, 0) {
		t.Fatal("rescan wait stopped without the deletion activation")
	}
}

func TestWaitForRescanDetectsReactivationDuringSweep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	activationCount := &atomic.Uint64{}
	activationCount.Add(2)
	if !waitForRescan(ctx, time.Minute, activationCount, 0) {
		t.Fatal("rescan wait stopped without the reactivation")
	}
}

func TestWaitForRescanPollingPath(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	activationCount := &atomic.Uint64{}
	ready := make(chan struct{})
	done := make(chan bool, 1)
	go func() {
		done <- waitForRescanWithReady(ctx, time.Minute, activationCount, 0, ready)
	}()
	<-ready
	activationCount.Add(1)

	select {
	case woke := <-done:
		if !woke {
			t.Fatal("rescan wait stopped without polling the activation")
		}
	case <-time.After(time.Second):
		t.Fatal("rescan wait did not wake from the polling path")
	}
}

func TestWaitForQueueSlotBlocksWhileQueueIsFull(t *testing.T) {
	fileQueue := make(chan string, 1)
	fileQueue <- "full"
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()

	if waitForQueueSlot(ctx, &atomic.Bool{}, fileQueue, 1, 10, nil) {
		t.Fatal("expected the crawler to pause while the queue is at its minimum")
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("waitForQueueSlot returned too early after %v", elapsed)
	}
}

func TestWaitForQueueSlotStopsWhenContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if waitForQueueSlot(ctx, &atomic.Bool{}, make(chan string, 10), 10, 10, nil) {
		t.Fatal("expected no slot after the context is cancelled, even with free space")
	}
}

func TestOfferFileTicksTemporaryCleanerWhileSendIsBlocked(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	if err := os.MkdirAll(cachePath, 0o750); err != nil {
		t.Fatal(err)
	}
	tempFile := filepath.Join(cachePath, "0000000000000000.bin_1.tmp")
	coldFile := filepath.Join(cachePath, "0000000000000001.bin")
	for _, path := range []string{tempFile, coldFile} {
		writeFile(t, path, "data")
		old := time.Now().Add(-2 * time.Hour)
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileQueueMaxSize:        2,
		FileQueueMinSize:        2,
		FileAccessTimeThreshold: time.Hour,
		DeletionBatchSize:       2,
		EnableTmpCleanup:        true,
		TmpFileMinAgeMinutes:    60,
	}
	tmpCleaner := tmpfiles.NewTemporaryFileCleaner(cfg, cachePath, nil, slog.New(slog.DiscardHandler), false, nil)
	tmpCleaner.OnDiscovered(context.Background(), tempFile)
	fileQueue := make(chan string, 1)
	fileQueue <- "full"
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	offerFile(
		ctx,
		cfg,
		coldFile,
		&atomic.Bool{},
		fileQueue,
		pending.NewPaths(),
		&Stats{},
		tmpCleaner,
	)

	if _, err := os.Stat(tempFile); !os.IsNotExist(err) {
		t.Fatalf("stale temporary file was not cleaned while the file send was blocked: %v", err)
	}
}

func TestScanStopsInsideRankDirWhenContextIsCancelled(t *testing.T) {
	root := t.TempDir()
	secondBucket := filepath.Join(root, "cache", "model_digest_r0", "abc", "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(secondBucket, "0000000000000000.bin"), "data")
	cfg := &config.Config{
		PVCMountPath:     root,
		CacheDirectory:   "cache",
		FileQueueMaxSize: 10,
		FileQueueMinSize: 10,
		HexBucketLen:     3,
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stats := Stats{}

	processRankDir(ctx, cfg, filepath.Join(root, "cache", "model_digest_r0"), [2]uint64{0, 15},
		&atomic.Bool{}, make(chan string, 10), make(chan string, 10), pending.NewPaths(), &stats,
		testTmpCleaner(cfg, root), false)
	if stats.Discovered != 0 {
		t.Fatalf("discovered %d files after the context was cancelled", stats.Discovered)
	}
}

func TestScanSkipsFoldersWhenDirectoryCleanupIsDisabled(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "cache", "model_digest_r0", "00f"), 0o750); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		PVCMountPath:     root,
		CacheDirectory:   "cache",
		FileQueueMaxSize: 10,
		HexBucketLen:     3,
	}
	stats := Stats{}

	if err := scan(context.Background(), cfg, filepath.Join(root, "cache"), [2]uint64{0, 15},
		&atomic.Bool{}, make(chan string, 10), nil, pending.NewPaths(), &stats, slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root)); err != nil {
		t.Fatal(err)
	}
	if stats.EmptyDirs != 0 {
		t.Fatalf("queued %d empty dirs with cleanup disabled", stats.EmptyDirs)
	}
}

func TestRepeatedScansDoNotQueuePendingPathTwice(t *testing.T) {
	root := t.TempDir()
	secondBucket := filepath.Join(root, "cache", "model_digest_r0", "abc", "de_g0")
	if err := os.MkdirAll(secondBucket, 0o750); err != nil {
		t.Fatal(err)
	}
	coldFile := filepath.Join(secondBucket, "0000000000000000.bin")
	writeFile(t, coldFile, "cold")
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(coldFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            3,
	}
	fileQueue := make(chan string, 2)
	pendingPaths := pending.NewPaths()
	stats := Stats{}

	for range 2 {
		if err := scan(
			context.Background(),
			cfg,
			filepath.Join(root, "cache"),
			[2]uint64{0, 15},
			&atomic.Bool{},
			fileQueue,
			make(chan string, 1),
			pendingPaths,
			&stats,
			slog.New(slog.DiscardHandler),
			testTmpCleaner(cfg, root),
		); err != nil {
			t.Fatal(err)
		}
	}

	if got := len(fileQueue); got != 1 {
		t.Fatalf("queue contains %d paths, want 1", got)
	}
	if got := <-fileQueue; got != coldFile {
		t.Fatalf("queued %q, want %q", got, coldFile)
	}
	if stats.Queued != 1 || stats.DuplicatePaths != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	pendingPaths.Remove(coldFile)
	if err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		make(chan string, 1),
		pendingPaths,
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root),
	); err != nil {
		t.Fatal(err)
	}
	if got := len(fileQueue); got != 1 {
		t.Fatalf("queue contains %d paths after release, want 1", got)
	}
	if stats.Queued != 2 {
		t.Fatalf("queued %d paths after release, want 2", stats.Queued)
	}
}

func TestScanMixedGroupsAndRejectsMalformedGroupSuffixWhenStorageEventsRequired(t *testing.T) {
	root := t.TempDir()
	firstBucket := filepath.Join(root, "cache", "model_digest_r0", "abc")
	oldTime := time.Now().Add(-2 * time.Hour)

	validBuckets := []string{"de", "de_g0", "de_g1"}
	invalidBuckets := []string{"de_g01", "de_g-1", "de_G0", "de_x0"}
	var wantQueued []string
	for _, name := range validBuckets {
		dir := filepath.Join(firstBucket, name)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(dir, "0000000000000001.bin")
		writeFile(t, file, "cold")
		if err := os.Chtimes(file, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
		wantQueued = append(wantQueued, file)
	}
	for _, name := range invalidBuckets {
		dir := filepath.Join(firstBucket, name)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(dir, "0000000000000002.bin")
		writeFile(t, file, "cold")
		if err := os.Chtimes(file, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}
	emptyGroup := filepath.Join(firstBucket, "de_g2")
	if err := os.MkdirAll(emptyGroup, 0o750); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		StorageEventsEndpoint:   "tcp://127.0.0.1:5570",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            3,
		DirCleanupTTL:           0,
	}
	fileQueue := make(chan string, 10)
	folderQueue := make(chan string, 10)
	stats := Stats{}
	if err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		folderQueue,
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root),
	); err != nil {
		t.Fatal(err)
	}

	close(fileQueue)
	var gotQueued []string
	for path := range fileQueue {
		gotQueued = append(gotQueued, path)
	}
	slices.Sort(gotQueued)
	slices.Sort(wantQueued)
	if !slices.Equal(gotQueued, wantQueued) {
		t.Fatalf("queued files = %v, want %v", gotQueued, wantQueued)
	}
	if stats.InvalidEventCandidates != len(invalidBuckets) {
		t.Fatalf("InvalidEventCandidates = %d, want %d", stats.InvalidEventCandidates, len(invalidBuckets))
	}
	close(folderQueue)
	var gotFolders []string
	for dir := range folderQueue {
		gotFolders = append(gotFolders, dir)
	}
	if !slices.Equal(gotFolders, []string{emptyGroup}) {
		t.Fatalf("queued empty folders = %v, want [%q]", gotFolders, emptyGroup)
	}
}

func TestScanAllowsLegacyGrouplessAndGroupedInCleanupOnlyMode(t *testing.T) {
	root := t.TempDir()
	firstBucket := filepath.Join(root, "cache", "model_digest_r0", "abc")
	oldTime := time.Now().Add(-2 * time.Hour)

	var wantQueued []string
	for _, name := range []string{"de", "de_g0", "de_g1"} {
		dir := filepath.Join(firstBucket, name)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(dir, "0000000000000001.bin")
		writeFile(t, file, "cold")
		if err := os.Chtimes(file, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
		wantQueued = append(wantQueued, file)
	}

	cfg := &config.Config{
		PVCMountPath:            root,
		CacheDirectory:          "cache",
		StorageEventsEndpoint:   "",
		FileQueueMaxSize:        10,
		FileQueueMinSize:        10,
		FileAccessTimeThreshold: time.Hour,
		HexBucketLen:            3,
	}
	fileQueue := make(chan string, 10)
	stats := Stats{}
	if err := scan(
		context.Background(),
		cfg,
		filepath.Join(root, "cache"),
		[2]uint64{0, 15},
		&atomic.Bool{},
		fileQueue,
		nil,
		pending.NewPaths(),
		&stats,
		slog.New(slog.DiscardHandler),
		testTmpCleaner(cfg, root),
	); err != nil {
		t.Fatal(err)
	}

	close(fileQueue)
	var gotQueued []string
	for path := range fileQueue {
		gotQueued = append(gotQueued, path)
	}
	slices.Sort(gotQueued)
	slices.Sort(wantQueued)
	if !slices.Equal(gotQueued, wantQueued) {
		t.Fatalf("queued files = %v, want %v", gotQueued, wantQueued)
	}
	if stats.InvalidEventCandidates != 0 {
		t.Fatalf("InvalidEventCandidates = %d, want 0", stats.InvalidEventCandidates)
	}
}

func writeFile(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
}

func testTmpCleaner(cfg *config.Config, root string) *tmpfiles.TemporaryFileCleaner {
	return tmpfiles.NewTemporaryFileCleaner(cfg, filepath.Join(root, "cache"), nil, slog.New(slog.DiscardHandler), false, nil)
}
