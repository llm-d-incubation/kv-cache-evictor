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
	GroupIdx        *int
}

// RemovalCandidateForPath returns the event fields that a path supports.
// It returns false when the file name is not a valid block hash or the path is not in a supported model layout.
func RemovalCandidateForPath(cachePath, path string) (RemovalCandidate, bool) {
	blockHash, ok := BlockHashFromPath(path)
	if !ok {
		return RemovalCandidate{}, false
	}
	modelConfigPath, groupIdx, ok := parseEventPath(cachePath, path)
	if !ok {
		return RemovalCandidate{}, false
	}
	return RemovalCandidate{
		BlockHash:       blockHash,
		ModelConfigPath: modelConfigPath,
		GroupIdx:        groupIdx,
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
	modelConfigPath, _, ok := parseEventPath(cachePath, path)
	return modelConfigPath, ok
}

func parseEventPath(cachePath, path string) (string, *int, bool) {
	relative, err := filepath.Rel(cachePath, path)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
		return "", nil, false
	}
	parts := strings.Split(relative, string(os.PathSeparator))
	if len(parts) != 4 {
		return "", nil, false
	}

	match := rankDirPattern.FindStringSubmatch(parts[0])
	if match == nil || !isHexBucketName(parts[1], 2, 4) {
		return "", nil, false
	}
	groupIdx, ok := parseSecondBucket(parts[2])
	if !ok {
		return "", nil, false
	}
	return filepath.Join(cachePath, match[1], "config.json"), groupIdx, true
}

func parseSecondBucket(name string) (*int, bool) {
	bucket, suffix, hasSuffix := strings.Cut(name, "_")
	if !isHexBucketName(bucket, 2, 4) {
		return nil, false
	}
	if !hasSuffix {
		return nil, true
	}
	digits, ok := strings.CutPrefix(suffix, "g")
	if !ok {
		return nil, false
	}
	groupIdx, ok := parseCanonicalNonNegativeInt(digits)
	if !ok {
		return nil, false
	}
	return &groupIdx, true
}

// parseCanonicalNonNegativeInt accepts canonical base-10 non-negative integers
// ("0", "1", "12", ...) fitting in Go int (0 .. math.MaxInt).
func parseCanonicalNonNegativeInt(raw string) (int, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	if len(raw) > 1 && raw[0] == '0' {
		return 0, false
	}
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		return 0, false
	}
	return value, true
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
