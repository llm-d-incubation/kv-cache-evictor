package blockpath

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// minBlockHashHexLen is the shortest file-name stem that is a block hash:
// 8 bytes, written by caches from before the fs backend used the full hash.
const minBlockHashHexLen = 16

var (
	rankDirPattern       = regexp.MustCompile(`^(.+)_r\d+$`)
	legacyRankDirPattern = regexp.MustCompile(`^rank_\d+$`)
)

// RemovalCandidate describes a block path for which a BlockRemoved event can be constructed.
type RemovalCandidate struct {
	BlockHash       uint64
	ModelConfigPath string
}

// RemovalCandidateForPath returns the event fields that a path supports.
// It returns false when the file name is not a valid block hash or the path is not in a supported model layout.
func RemovalCandidateForPath(cachePath, path string) (RemovalCandidate, bool) {
	blockHash, ok := BlockHashFromPath(path)
	if !ok {
		return RemovalCandidate{}, false
	}
	modelConfigPath, ok := ModelConfigPath(cachePath, path)
	if !ok {
		return RemovalCandidate{}, false
	}
	return RemovalCandidate{
		BlockHash:       blockHash,
		ModelConfigPath: modelConfigPath,
	}, true
}

// BlockHashFromPath returns the block hash for a cache file. The fs backend
// names files with the full hash in hex: 64 characters for sha256, 32 for
// xxhash, and 16 for older caches. The storage event publisher masks a stored
// block hash to its lower 64 bits, so a removed block must be reported the
// same way, with the last 16 hex characters of the name.
func BlockHashFromPath(path string) (uint64, bool) {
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

// ModelConfigPath returns the config.json path for an event-capable cache file.
// The legacy recursive layout is intentionally not supported here because it
// has no config.json from which to read the model name.
func ModelConfigPath(cachePath, path string) (string, bool) {
	relative, err := filepath.Rel(cachePath, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
		return "", false
	}
	parts := strings.Split(relative, string(os.PathSeparator))
	if len(parts) != 4 {
		return "", false
	}

	match := rankDirPattern.FindStringSubmatch(parts[0])
	if match == nil || !isHexBucketName(parts[1], 2, 4) {
		return "", false
	}
	return filepath.Join(cachePath, match[1], "config.json"), true
}

func isHexBucketName(name string, minLen, maxLen int) bool {
	if len(name) < minLen || len(name) > maxLen {
		return false
	}
	_, err := strconv.ParseUint(name, 16, 64)
	return err == nil
}

// IsLegacyRankDir reports whether name is a legacy rank_<rank> directory.
func IsLegacyRankDir(name string) bool {
	return legacyRankDirPattern.MatchString(name)
}
