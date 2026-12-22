package crawler

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/blockpath"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/config"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/deleter"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/filemeta"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/pending"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/tmpfiles"
)

const (
	hexModuloBase     = 16
	rescanDelayMin    = time.Second
	rescanDelayMax    = time.Minute
	queuePollInterval = 100 * time.Millisecond
	statusInterval    = 30 * time.Second
)

type Stats struct {
	Discovered             int
	Queued                 int
	SkippedHot             int
	StatErrors             int
	EmptyDirs              int
	DuplicatePaths         int
	InvalidEventCandidates int
	TmpFilesDeleted        int
	TmpFilesSkipped        int
	TmpFileErrors          int
}

func HexModuloRanges(count int) [][2]uint64 {
	if !validCount(count) {
		return nil
	}
	switch count {
	case 1:
		return [][2]uint64{{0, 15}}
	case 2:
		return [][2]uint64{{0, 7}, {8, 15}}
	case 4:
		return [][2]uint64{{0, 3}, {4, 7}, {8, 11}, {12, 15}}
	case 8:
		return [][2]uint64{{0, 1}, {2, 3}, {4, 5}, {6, 7}, {8, 9}, {10, 11}, {12, 13}, {14, 15}}
	case 16:
		return [][2]uint64{
			{0, 0},
			{1, 1},
			{2, 2},
			{3, 3},
			{4, 4},
			{5, 5},
			{6, 6},
			{7, 7},
			{8, 8},
			{9, 9},
			{10, 10},
			{11, 11},
			{12, 12},
			{13, 13},
			{14, 14},
			{15, 15},
		}
	default:
		return nil
	}
}

func Run(
	ctx context.Context,
	cfg *config.Config,
	moduloRange [2]uint64,
	deletionActive *atomic.Bool,
	fileQueue chan<- string,
	folderQueue chan<- string,
	pendingPaths *pending.Paths,
	logger *slog.Logger,
	deletionLimiter *deleter.DeletionLimiter,
	deletionActivationCount *atomic.Uint64,
) error {
	cachePath := filepath.Join(cfg.PVCMountPath, cfg.CacheDirectory)
	stats := Stats{}
	tmpCleaner := tmpfiles.NewTemporaryFileCleaner(cfg, cachePath, folderQueue, logger, moduloRange[0] == 0, deletionLimiter)
	rescanDelay := rescanDelayMin
	lastStatus := time.Now()
	cacheRootMissingLogged := false

	for {
		activationBeforeSweep := deletionActivationCount.Load()
		queuedBeforeSweep := stats.Queued
		err := scan(
			ctx,
			cfg,
			cachePath,
			moduloRange,
			deletionActive,
			fileQueue,
			folderQueue,
			pendingPaths,
			&stats,
			logger,
			tmpCleaner,
		)
		tmpStats := tmpCleaner.Tick(ctx, false)
		stats.TmpFilesDeleted = tmpStats.Deleted
		stats.TmpFilesSkipped = tmpStats.SkippedRecent
		stats.TmpFileErrors = tmpStats.Errors
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			cacheRootMissingLogged = logScanError(logger, err, cachePath, moduloRange, cacheRootMissingLogged)
		} else {
			cacheRootMissingLogged = false
		}
		rescanDelay = nextRescanDelay(
			rescanDelay,
			stats.Queued-queuedBeforeSweep,
			deletionActive.Load(),
		)

		// Log status between sweeps, at most once per statusInterval.
		// This is kept out of the select below so it cannot cut the rescan delay short.
		if time.Since(lastStatus) >= statusInterval {
			lastStatus = time.Now()
			logger.Info("Crawler status",
				slog.Int("discovered", stats.Discovered),
				slog.Int("queued", stats.Queued),
				slog.Int("tmpFilesDeleted", stats.TmpFilesDeleted),
				slog.Int("tmpFilesSkippedRecent", stats.TmpFilesSkipped),
				slog.Int("tmpFileErrors", stats.TmpFileErrors),
			)
			logger.Debug("Crawler internals",
				slog.Int("skippedHot", stats.SkippedHot),
				slog.Int("statErrors", stats.StatErrors),
				slog.Int("emptyDirsQueued", stats.EmptyDirs),
				slog.Int("duplicatePathsSkipped", stats.DuplicatePaths),
				slog.Int("invalidEventCandidates", stats.InvalidEventCandidates),
				slog.Int("queueSize", len(fileQueue)),
			)
		}

		if !waitForRescan(ctx, rescanDelay, deletionActivationCount, activationBeforeSweep) {
			logger.Info("Crawler stopped",
				slog.Int("discovered", stats.Discovered),
				slog.Int("queued", stats.Queued),
				slog.Int("tmpFilesDeleted", stats.TmpFilesDeleted),
			)
			return nil
		}
	}
}

func logScanError(logger *slog.Logger, err error, cachePath string, moduloRange [2]uint64, missingLogged bool) bool {
	if !os.IsNotExist(err) {
		logger.Error("Crawler scan failed", slog.Any("error", err))
		return missingLogged
	}
	if !missingLogged && moduloRange[0] == 0 {
		logger.Error("Cache root is unavailable; crawler will retry",
			slog.String("path", cachePath),
			slog.Any("error", err),
		)
		missingLogged = true
	}
	logger.Debug("Cache root is not available yet; retrying",
		slog.String("path", cachePath),
		slog.Any("error", err),
	)
	return missingLogged
}

func scan(
	ctx context.Context,
	cfg *config.Config,
	cachePath string,
	moduloRange [2]uint64,
	deletionActive *atomic.Bool,
	fileQueue chan<- string,
	folderQueue chan<- string,
	pendingPaths *pending.Paths,
	stats *Stats,
	logger *slog.Logger,
	tmpCleaner *tmpfiles.TemporaryFileCleaner,
) error {
	walk := func(temporaryFilesOnly bool) error {
		return filepath.WalkDir(cachePath, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				if path == cachePath {
					return walkErr
				}
				logger.Debug("Cannot read directory", slog.String("path", path), slog.Any("error", walkErr))
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if !entry.IsDir() || path == cachePath {
				return nil
			}

			// processRankDir reads each directory once. It returns true for rank
			// directories, including empty flat rank directories, so WalkDir does
			// not traverse their contents again.
			if processRankDir(
				ctx, cfg, path, moduloRange, deletionActive, fileQueue, folderQueue,
				pendingPaths, stats, tmpCleaner, temporaryFilesOnly,
			) {
				return fs.SkipDir
			}
			return nil
		})
	}

	if cfg.EnableTmpCleanup {
		if err := walk(true); err != nil {
			return err
		}
		tmpCleaner.Tick(ctx, false)
	}
	return walk(false)
}

func processRankDir(
	ctx context.Context,
	cfg *config.Config,
	rankPath string,
	moduloRange [2]uint64,
	deletionActive *atomic.Bool,
	fileQueue chan<- string,
	folderQueue chan<- string,
	pendingPaths *pending.Paths,
	stats *Stats,
	tmpCleaner *tmpfiles.TemporaryFileCleaner,
	temporaryFilesOnly bool,
) bool {
	firstEntries, err := os.ReadDir(rankPath)
	if err != nil {
		return false
	}

	_, isFlatRankDir := flatRankModulo(rankPath)
	isRankDir := isFlatRankDir
	if isFlatRankDir && hasNestedModelLayout(firstEntries) {
		// A model name may itself end in _r<rank>. Do not mistake its
		// legacy nested contents for a flat rank directory.
		isRankDir = false
	}
	hasFirstBucket := false
	for _, firstEntry := range firstEntries {
		if ctx.Err() != nil {
			return isRankDir
		}

		// A legacy model root can itself end in _r<rank>. Its rank_ directory
		// identifies it, so let WalkDir descend into the recursive layout.
		if firstEntry.IsDir() && blockpath.IsLegacyRankDir(firstEntry.Name()) {
			return false
		}

		// Recursive layouts can use a 2-4 character first-level hex bucket.
		if firstEntry.IsDir() && isHexBucketName(firstEntry.Name(), 2, 4) {
			isRankDir = true
		}
		if !firstEntry.IsDir() || len(firstEntry.Name()) != cfg.HexBucketLen {
			continue
		}
		hexValue, err := strconv.ParseUint(firstEntry.Name(), 16, 64)
		if err != nil {
			continue
		}
		hasFirstBucket = true
		firstPath := filepath.Join(rankPath, firstEntry.Name())

		modulo := hexValue % hexModuloBase
		if modulo < moduloRange[0] || modulo > moduloRange[1] {
			continue
		}

		secondEntries, err := os.ReadDir(firstPath)
		if err != nil {
			continue
		}
		hasSecondBucket := false
		for _, secondEntry := range secondEntries {
			if !secondEntry.IsDir() {
				continue
			}
			hasSecondBucket = true
			secondPath := filepath.Join(firstPath, secondEntry.Name())
			hasBinFile := false
			binEntries, err := os.ReadDir(secondPath)
			if err != nil {
				continue
			}
			for _, binEntry := range binEntries {
				if ctx.Err() != nil {
					return isRankDir
				}
				if binEntry.IsDir() {
					continue
				}
				path := filepath.Join(secondPath, binEntry.Name())
				if binEntry.Type().IsRegular() && tmpfiles.IsBlockFile(binEntry.Name()) {
					hasBinFile = true // A fresh writer file keeps this bucket non-empty.
					if temporaryFilesOnly {
						tmpCleaner.OnDiscovered(ctx, path)
					}
					continue
				}
				if temporaryFilesOnly {
					continue
				}
				if !strings.HasSuffix(binEntry.Name(), ".bin") {
					continue
				}
				hasBinFile = true
				offerFile(ctx, cfg, path, deletionActive, fileQueue, pendingPaths, stats, tmpCleaner)
			}
			if !temporaryFilesOnly && !hasBinFile {
				offerFolder(ctx, folderQueue, secondPath, cfg.DirCleanupTTL, stats)
			}
		}
		if !temporaryFilesOnly && !hasSecondBucket {
			offerFolder(ctx, folderQueue, firstPath, cfg.DirCleanupTTL, stats)
		}
	}

	if !isRankDir {
		return false
	}
	if !temporaryFilesOnly && !hasFirstBucket {
		if modulo, ok := flatRankModulo(rankPath); ok && (modulo < moduloRange[0] || modulo > moduloRange[1]) {
			return true
		}
		offerFolder(ctx, folderQueue, rankPath, cfg.DirCleanupTTL, stats)
	}
	return true
}

func offerFile(
	ctx context.Context,
	cfg *config.Config,
	path string,
	deletionActive *atomic.Bool,
	fileQueue chan<- string,
	pendingPaths *pending.Paths,
	stats *Stats,
	tmpCleaner *tmpfiles.TemporaryFileCleaner,
) {
	if !waitForQueueSlot(ctx, deletionActive, fileQueue, cfg.FileQueueMinSize, cfg.FileQueueMaxSize, func() {
		tmpCleaner.Tick(ctx, false)
	}) {
		return
	}

	stats.Discovered++
	if cfg.StorageEventsEndpoint != "" {
		cachePath := filepath.Join(cfg.PVCMountPath, cfg.CacheDirectory)
		if _, ok := blockpath.RemovalCandidateForPath(cachePath, path); !ok {
			stats.InvalidEventCandidates++
			return
		}
	}
	if pendingPaths.Contains(path) {
		stats.DuplicatePaths++
		return
	}
	fileInfo, err := filemeta.Stat(path)
	if err != nil {
		stats.StatErrors++
		return
	}
	if time.Since(fileInfo.AccessTime) < cfg.FileAccessTimeThreshold {
		stats.SkippedHot++
		return
	}

	if !pendingPaths.Add(path) {
		stats.DuplicatePaths++
		return
	}

	for {
		select {
		case fileQueue <- path:
			stats.Queued++
			return
		case <-ctx.Done():
			pendingPaths.Remove(path)
			return
		case <-time.After(queuePollInterval):
			tmpCleaner.Tick(ctx, false)
		}
	}
}

func waitForQueueSlot(
	ctx context.Context,
	deletionActive *atomic.Bool,
	fileQueue chan<- string,
	minQueueSize int,
	maxQueueSize int,
	onWait func(),
) bool {
	for {
		if ctx.Err() != nil {
			return false
		}
		targetSize := minQueueSize
		pollInterval := time.Second
		if deletionActive.Load() {
			targetSize = maxQueueSize
			pollInterval = queuePollInterval
		}
		if len(fileQueue) < targetSize {
			return true
		}
		if onWait != nil {
			onWait()
		}

		select {
		case <-ctx.Done():
			return false
		case <-time.After(pollInterval):
		}
	}
}

// nextRescanDelay slows scans when no files are queued.
// When deletion is inactive, queued files only fill FILE_QUEUE_MIN_SIZE, so they do not reset the rescan delay.
// When deletion is active, queued files reset the delay so cleanup can fill FILE_QUEUE_MAXSIZE.
func nextRescanDelay(previousDelay time.Duration, filesQueuedThisSweep int, deletionActive bool) time.Duration {
	if deletionActive && filesQueuedThisSweep > 0 {
		return rescanDelayMin
	}
	return min(previousDelay*2, rescanDelayMax)
}

// waitForRescan waits before the next scan. When deletion becomes active, it wakes early so the crawler can fill FILE_QUEUE_MAXSIZE.
// When the evictor is stopping, context cancellation ends the wait.
func waitForRescan(
	ctx context.Context,
	delay time.Duration,
	deletionActivationCount *atomic.Uint64,
	activationBeforeSweep uint64,
) bool {
	return waitForRescanWithReady(ctx, delay, deletionActivationCount, activationBeforeSweep, nil)
}

func waitForRescanWithReady(
	ctx context.Context,
	delay time.Duration,
	deletionActivationCount *atomic.Uint64,
	activationBeforeSweep uint64,
	ready chan<- struct{},
) bool {
	if deletionActivationCount.Load() != activationBeforeSweep {
		return true
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	poll := time.NewTicker(queuePollInterval)
	defer poll.Stop()
	if ready != nil {
		close(ready)
	}

	for {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		case <-poll.C:
			if deletionActivationCount.Load() != activationBeforeSweep {
				return true
			}
		}
	}
}

// offerFolder does nothing when folderQueue is nil, which is the case when
// directory cleanup is disabled.
func offerFolder(ctx context.Context, folderQueue chan<- string, path string, ttl time.Duration, stats *Stats) {
	if folderQueue == nil {
		return
	}
	if ttl > 0 && !filemeta.DirCleanupDue(filemeta.DirModTime(path), time.Now(), ttl) {
		return
	}
	select {
	case folderQueue <- path:
		stats.EmptyDirs++
	default:
	case <-ctx.Done():
	}
}

func flatRankModulo(path string) (uint64, bool) {
	name := filepath.Base(path)
	prefixIndex := strings.LastIndex(name, "_r")
	if prefixIndex <= 0 || prefixIndex+2 == len(name) {
		return 0, false
	}
	rank, err := strconv.ParseUint(name[prefixIndex+2:], 10, 64)
	if err != nil {
		return 0, false
	}
	return rank % hexModuloBase, true
}

func isHexBucketName(name string, minLength, maxLength int) bool {
	if len(name) < minLength || len(name) > maxLength {
		return false
	}
	_, err := strconv.ParseUint(name, 16, 64)
	return err == nil
}

func hasNestedModelLayout(entries []os.DirEntry) bool {
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if blockpath.IsLegacyRankDir(entry.Name()) || strings.HasPrefix(entry.Name(), "block_size_") {
			return true
		}
	}
	return false
}

func validCount(count int) bool {
	return count == 1 || count == 2 || count == 4 || count == 8 || count == 16
}
