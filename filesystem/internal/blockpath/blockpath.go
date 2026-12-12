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

var rankDirPattern = regexp.MustCompile(`^(.+)_r\d+$`)

// RemovalCandidate describes a block path for which a BlockRemoved event can be constructed.
type RemovalCandidate struct {
	BlockHash       uint64
	ModelConfigPath string
}

// RemovalCandidateForPath returns the event fields that a path supports.
// when the file name is not a valid block hash or the path is not in a supported model layout, return false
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

// ModelConfigPath returns the config.json path for the model that owns a cache file.
// It supports both the current sibling rank-directory layout and the legacy recursive layout.
func ModelConfigPath(cachePath, path string) (string, bool) {
	relative, err := filepath.Rel(cachePath, path)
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
		return filepath.Join(cachePath, parts[0], "config.json"), true
	}
	return filepath.Join(cachePath, match[1], "config.json"), true
}
