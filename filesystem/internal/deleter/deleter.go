package deleter

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/config"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/filemeta"
	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/pending"
)

const (
	partialBatchTimeout     = 5 * time.Second
	modelMetadataRetryDelay = 5 * time.Second
	modelMetadataRetryCount = 3
	// modelMetadataRecheckInterval is how long a model whose config.json could
	// not be read is skipped before the deleter reads its config.json again.
	modelMetadataRecheckInterval = 30 * time.Second
)

var (
	metadataRetryDelay   = modelMetadataRetryDelay
	metadataRecheckDelay = modelMetadataRecheckInterval
)

type EventPublisher interface {
	PublishBlocksRemoved(ctx context.Context, blockHashes []uint64, modelName string) error
}

type Deleter struct {
	cfg        *config.Config
	cachePath  string
	publisher  EventPublisher
	modelNames sync.Map
	// modelNameMisses maps a model directory whose config.json could not be
	// read to the time its config.json may be read again. Only the events of
	// that model are skipped until then.
	modelNameMisses sync.Map
	limiter         *DeletionLimiter
	pendingPaths    *pending.Paths
	filesDeleted    atomic.Uint64
	bytesFreed      atomic.Int64
}

func New(cfg *config.Config, publisher EventPublisher, pendingPaths *pending.Paths) *Deleter {
	return NewWithLimiter(cfg, publisher, pendingPaths, nil)
}

// NewWithLimiter returns a deleter that shares limiter with other deletion paths.
func NewWithLimiter(
	cfg *config.Config,
	publisher EventPublisher,
	pendingPaths *pending.Paths,
	limiter *DeletionLimiter,
) *Deleter {
	if limiter == nil {
		limiter = NewDeletionLimiter(cfg.DeletionMaxFilesPerSecond)
	}
	return &Deleter{
		cfg:          cfg,
		cachePath:    filepath.Join(cfg.PVCMountPath, cfg.CacheDirectory),
		publisher:    publisher,
		limiter:      limiter,
		pendingPaths: pendingPaths,
	}
}

func (d *Deleter) Run(
	ctx context.Context,
	deletionActive *atomic.Bool,
	fileQueue <-chan string,
	folderQueue chan<- string,
	logger *slog.Logger,
) error {
	// The batch grows as files arrive. It is not sized up front, because
	// DELETION_BATCH_SIZE has no upper limit.
	var batch []string
	// batchStarted is when the first file of the current batch arrived.
	// A partial batch is flushed once it is partialBatchTimeout old, so a
	// slow trickle of files cannot hold it back until the batch is full.
	batchStarted := time.Now()
	defer func() {
		d.releasePaths(batch)
	}()
	ticker := time.NewTicker(100 * time.Millisecond)
	statusTicker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	defer statusTicker.Stop()

	for {
		if !deletionActive.Load() {
			d.releasePaths(batch)
			batch = batch[:0]
			select {
			case <-ctx.Done():
				d.logStopped(logger)
				return nil
			case <-statusTicker.C:
				logger.Debug("Deletion is off")
			case <-ticker.C:
			}
			continue
		}

		select {
		case <-ctx.Done():
			d.flushBatch(ctx, &batch, folderQueue, logger)
			d.logStopped(logger)
			return nil
		case path := <-fileQueue:
			if len(batch) == 0 {
				batchStarted = time.Now()
			}
			batch = append(batch, path)
			if len(batch) >= d.cfg.DeletionBatchSize {
				d.flushBatch(ctx, &batch, folderQueue, logger)
			}
		case <-ticker.C:
			if len(batch) > 0 && time.Since(batchStarted) >= partialBatchTimeout {
				d.flushBatch(ctx, &batch, folderQueue, logger)
			}
		case <-statusTicker.C:
			logger.Info("Deleter status",
				slog.Uint64("filesDeleted", d.filesDeleted.Load()),
				slog.Int64("bytesFreed", d.bytesFreed.Load()),
			)
		}
	}
}

// flushBatch gives flush sole ownership of the batch. Run must clear its
// reference first; otherwise its deferred cleanup can release the same paths
// again if flush panics.
func (d *Deleter) flushBatch(
	ctx context.Context,
	batch *[]string,
	folderQueue chan<- string,
	logger *slog.Logger,
) {
	paths := *batch
	*batch = (*batch)[:0]
	d.flush(ctx, paths, folderQueue, logger)
}

func (d *Deleter) flush(ctx context.Context, batch []string, folderQueue chan<- string, logger *slog.Logger) {
	if len(batch) == 0 {
		return
	}
	defer d.releasePaths(batch)

	if d.cfg.DryRun {
		d.filesDeleted.Add(uint64(len(batch)))
		logger.Debug("Dry-run deletion batch", slog.Int("files", len(batch)))
		return
	}

	events := make(map[string][]uint64)
	parents := make(map[string]struct{})
	// parentModTimes holds the mtime each parent directory had before this
	// batch deleted anything from it. Deleting a file updates the mtime of its
	// directory, so the value must be read before the first deletion. Reading
	// it once per directory also saves one stat call per file.
	//
	// If the files of one directory are split over two batches, the later batch
	// sees the mtime the earlier batch left behind and does not queue the
	// directory. The crawler removes it on a later sweep.
	parentModTimes := make(map[string]time.Time)
	var filesDeleted uint64
	var bytesFreed int64
	storageEventsRequired := d.storageEventsRequired()

	for _, path := range batch {
		if storageEventsRequired && d.publisher == nil {
			continue
		}
		info, err := filemeta.Stat(path)
		if err != nil {
			if !os.IsNotExist(err) {
				logger.Warn("Cannot stat cache file", slog.String("path", path), slog.Any("error", err))
			}
			continue
		}
		if time.Since(info.AccessTime) < d.cfg.FileAccessTimeThreshold {
			continue
		}
		var (
			blockHash   uint64
			blockHashOK bool
			modelName   string
			modelNameOK bool
		)
		if storageEventsRequired {
			blockHash, blockHashOK = blockHashFromPath(path)
			if blockHashOK {
				modelName, modelNameOK = d.modelNameWithRetry(ctx, path, logger)
			}
			if !blockHashOK || !modelNameOK {
				continue
			}
		}
		// On shutdown, stop deleting but still report the files already
		// deleted in this batch below. Otherwise their BlockRemoved events are lost.
		if err := d.limiter.acquire(ctx); err != nil {
			break
		}
		parent := ""
		if folderQueue != nil {
			parent = filepath.Dir(path)
			if _, seen := parentModTimes[parent]; !seen && d.cfg.DirCleanupTTL > 0 {
				parentModTimes[parent] = filemeta.DirModTime(parent)
			}
		}

		if err := os.Remove(path); err != nil {
			if !os.IsNotExist(err) {
				logger.Warn("Cannot delete cache file", slog.String("path", path), slog.Any("error", err))
			}
			continue
		}
		filesDeleted++
		if info.Size < 0 {
			logger.Warn("Cache file has a negative size", slog.String("path", path), slog.Int64("size", info.Size))
			continue
		}
		bytesFreed += info.Size
		if folderQueue != nil && filemeta.DirCleanupDue(parentModTimes[parent], time.Now(), d.cfg.DirCleanupTTL) {
			parents[parent] = struct{}{}
		}

		if d.publisher != nil && blockHashOK && modelNameOK {
			events[modelName] = append(events[modelName], blockHash)
		}
	}

	for parent := range parents {
		select {
		case folderQueue <- parent:
		default:
		case <-ctx.Done():
		}
	}
	if d.publisher != nil {
		for modelName, hashes := range events {
			if err := d.publisher.PublishBlocksRemoved(ctx, hashes, modelName); err != nil {
				logger.Warn("Cannot publish BlockRemoved event", slog.String("model", modelName), slog.Any("error", err))
			}
		}
	}

	d.filesDeleted.Add(filesDeleted)
	d.bytesFreed.Add(bytesFreed)
}

type TemporaryFileStats struct {
	Deleted       int
	SkippedRecent int
	Errors        int
}

// DeleteTemporaryFiles removes only paths already recognized as vLLM temporary
// files. It uses mtime, never publishes BlockRemoved events, and does not use
// the cache-block access-time threshold.
func (d *Deleter) DeleteTemporaryFiles(
	ctx context.Context,
	paths []string,
	folderQueue chan<- string,
	logger *slog.Logger,
) TemporaryFileStats {
	var stats TemporaryFileStats
	minAge := time.Duration(d.cfg.TmpFileMinAgeMinutes * float64(time.Minute))
	if len(paths) == 0 || minAge <= 0 {
		return stats
	}
	batchSize := d.cfg.DeletionBatchSize
	if batchSize < 1 {
		batchSize = 1
	}
	isEligible := func(path string) bool {
		info, err := os.Lstat(path)
		if err != nil {
			if !os.IsNotExist(err) {
				stats.Errors++
				logger.Warn("Cannot stat temporary file", slog.String("path", path), slog.Any("error", err))
			}
			return false
		}
		if !info.Mode().IsRegular() || time.Since(info.ModTime()) < minAge {
			if info.Mode().IsRegular() {
				stats.SkippedRecent++
			}
			return false
		}
		return true
	}

	for start := 0; start < len(paths); start += batchSize {
		end := min(start+batchSize, len(paths))
		for _, path := range paths[start:end] {
			if ctx.Err() != nil {
				return stats
			}
			if !isEligible(path) {
				continue
			}
			if d.cfg.DryRun {
				stats.Deleted++
				logger.Debug("Dry-run temporary file deletion", slog.String("path", path))
				continue
			}
			if err := d.limiter.acquire(ctx); err != nil {
				return stats
			}
			if !isEligible(path) {
				continue
			}

			parent := ""
			var parentModTime time.Time
			if folderQueue != nil {
				parent = filepath.Dir(path)
				if parent != d.cachePath && d.cfg.DirCleanupTTL > 0 {
					parentModTime = filemeta.DirModTime(parent)
				}
			}
			if err := os.Remove(path); err != nil {
				if !os.IsNotExist(err) {
					stats.Errors++
					logger.Warn("Cannot delete temporary file", slog.String("path", path), slog.Any("error", err))
				}
				continue
			}
			stats.Deleted++
			logger.Debug("Deleted stale temporary file", slog.String("path", path))
			if folderQueue != nil && parent != d.cachePath &&
				filemeta.DirCleanupDue(parentModTime, time.Now(), d.cfg.DirCleanupTTL) {
				select {
				case folderQueue <- parent:
				default:
				case <-ctx.Done():
				}
			}
		}
	}
	return stats
}

func (d *Deleter) releasePaths(paths []string) {
	for _, path := range paths {
		d.pendingPaths.Remove(path)
	}
}

func (d *Deleter) storageEventsRequired() bool {
	return d.publisher != nil || (d.cfg != nil && d.cfg.StorageEventsEndpoint != "")
}

// DeletionLimiter applies one deletion rate across all users that share it.
type DeletionLimiter struct {
	mu       sync.Mutex
	interval time.Duration
	nextSlot time.Time
}

// NewDeletionLimiter returns a limiter for the configured maximum deletion rate.
func NewDeletionLimiter(maxFilesPerSecond float64) *DeletionLimiter {
	return &DeletionLimiter{interval: intervalForRate(maxFilesPerSecond)}
}

// intervalForRate returns the delay between two deletions. A rate of 0 (or
// less) means no limit and gives 0. A rate above one billion per second gives
// a delay below one nanosecond, which rounds to 0, so it is also no limit.
// A rate so low that the delay does not fit in a time.Duration gets the
// longest delay a time.Duration can hold, about 292 years.
func intervalForRate(maxFilesPerSecond float64) time.Duration {
	if maxFilesPerSecond <= 0 || math.IsNaN(maxFilesPerSecond) {
		return 0
	}
	interval := float64(time.Second) / maxFilesPerSecond
	if interval >= math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(interval)
}

func (p *DeletionLimiter) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.interval == 0 {
		return nil
	}

	p.mu.Lock()
	now := time.Now()
	slot := p.nextSlot
	if slot.Before(now) {
		slot = now
	}
	p.nextSlot = slot.Add(p.interval)
	p.mu.Unlock()

	timer := time.NewTimer(time.Until(slot))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (d *Deleter) logStopped(logger *slog.Logger) {
	logger.Info("Deleter stopped",
		slog.Uint64("filesDeleted", d.filesDeleted.Load()),
		slog.Int64("bytesFreed", d.bytesFreed.Load()),
	)
}

// minBlockHashHexLen is the shortest file name stem that is a block hash:
// 8 bytes, written by caches from before the fs backend used the full hash.
const minBlockHashHexLen = 16

// blockHashFromPath returns the block hash for a cache file. The fs backend
// names files with the full hash in hex: 64 characters for sha256, 32 for
// xxhash, and 16 for older caches. The storage event publisher masks a stored
// block hash to its lower 64 bits, so a removed block must be reported the
// same way, with the last 16 hex characters of the name.
func blockHashFromPath(path string) (uint64, bool) {
	value, ok := strings.CutSuffix(filepath.Base(path), ".bin")
	if !ok || len(value) < minBlockHashHexLen {
		return 0, false
	}
	if _, err := hex.DecodeString(value); err != nil {
		return 0, false
	}
	parsed, err := strconv.ParseUint(value[len(value)-minBlockHashHexLen:], 16, 64)
	return parsed, err == nil
}

var rankDirPattern = regexp.MustCompile(`^(.+)_r\d+$`)

func (d *Deleter) modelName(path string) (string, bool) {
	configPath, ok := d.modelConfigPath(path)
	if !ok {
		return "", false
	}
	baseDir := filepath.Dir(configPath)
	if value, ok := d.modelNames.Load(baseDir); ok {
		modelName, ok := value.(string)
		if !ok {
			return "", false
		}
		return modelName, modelName != ""
	}

	data, err := os.ReadFile(configPath)
	if err != nil {
		return "", false
	}
	var metadata struct {
		ModelName string `json:"model_name"`
	}
	if err := json.Unmarshal(data, &metadata); err != nil {
		return "", false
	}
	if metadata.ModelName == "" {
		return "", false
	}
	d.modelNames.Store(baseDir, metadata.ModelName)
	return metadata.ModelName, true
}

func (d *Deleter) modelConfigPath(path string) (string, bool) {
	relative, err := filepath.Rel(d.cachePath, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
		return "", false
	}
	parts := strings.Split(relative, string(os.PathSeparator))
	if len(parts) < 2 {
		return "", false
	}
	match := rankDirPattern.FindStringSubmatch(parts[0])
	if match == nil {
		if len(parts) < 6 || len(parts[3]) < 2 || len(parts[3]) > 4 {
			return "", false
		}
		if _, err := strconv.ParseUint(parts[3], 16, 64); err != nil {
			return "", false
		}
		return filepath.Join(d.cachePath, parts[0], "config.json"), true
	}
	return filepath.Join(d.cachePath, match[1], "config.json"), true
}

func (d *Deleter) modelNameWithRetry(ctx context.Context, path string, logger *slog.Logger) (string, bool) {
	configPath, ok := d.modelConfigPath(path)
	if !ok {
		// The path is not under a supported model layout, so there is no
		// config.json to wait for.
		return "", false
	}
	baseDir := filepath.Dir(configPath)

	// A model whose config.json already failed its retries is read once more
	// per recheck interval, without waiting, so its files do not stall the
	// batch and the other models keep their events.
	retries := modelMetadataRetryCount
	if value, missed := d.modelNameMisses.Load(baseDir); missed {
		if recheckAt, ok := value.(time.Time); ok && time.Now().Before(recheckAt) {
			return "", false
		}
		retries = 0
	}

	for attempt := 0; attempt <= retries; attempt++ {
		if modelName, ok := d.modelName(path); ok {
			if _, missed := d.modelNameMisses.LoadAndDelete(baseDir); missed {
				logger.Info(
					"Resuming storage events for model; config.json is readable again",
					slog.String("configFile", configPath),
					slog.String("model", modelName),
				)
			}
			return modelName, true
		}
		if attempt == retries {
			_, missedBefore := d.modelNameMisses.Swap(baseDir, time.Now().Add(metadataRecheckDelay))
			if !missedBefore {
				logger.Error(
					"Skipping storage events for model because config.json is unavailable",
					slog.String("configFile", configPath),
					slog.String("cacheFile", path),
					slog.Int("retries", retries),
					slog.Duration("recheckInterval", metadataRecheckDelay),
				)
			}
			return "", false
		}

		timer := time.NewTimer(metadataRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", false
		case <-timer.C:
		}
	}
	return "", false
}
