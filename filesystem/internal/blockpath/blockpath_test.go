package blockpath

import (
	"math"
	"path/filepath"
	"strconv"
	"testing"
)

func TestModelConfigPath(t *testing.T) {
	cachePath := "/cache"
	tests := []struct {
		name string
		path string
		want string
		ok   bool
	}{
		{
			name: "current sibling rank layout grouped",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0", "0000000000000000.bin"),
			want: filepath.Join(cachePath, "model_digest", "config.json"),
			ok:   true,
		},
		{
			name: "current sibling rank layout multi-digit group",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g12", "0000000000000000.bin"),
			want: filepath.Join(cachePath, "model_digest", "config.json"),
			ok:   true,
		},
		{
			name: "legacy groupless sibling rank layout",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de", "0000000000000000.bin"),
			want: filepath.Join(cachePath, "model_digest", "config.json"),
			ok:   true,
		},
		{
			name: "legacy groupless 6d bucket",
			path: filepath.Join(cachePath, "model_digest_r0", "9f8", "6d", "0000000000000000.bin"),
			want: filepath.Join(cachePath, "model_digest", "config.json"),
			ok:   true,
		},
		{
			name: "current layout with model base ending in rank suffix",
			path: filepath.Join(cachePath, "model_r0_r0", "abc", "de_g0", "0000000000000000.bin"),
			want: filepath.Join(cachePath, "model_r0", "config.json"),
			ok:   true,
		},
		{
			name: "legacy recursive layout is not event-capable",
			path: filepath.Join(
				cachePath,
				"model_r0",
				"block_size_16_blocks_per_file_256",
				"tp_1_pp_size_1_pcp_size_1",
				"rank_0",
				"bfloat16",
				"ab",
				"de_g0",
				"0000000000000000.bin",
			),
			ok: false,
		},
		{
			name: "unsupported legacy rank directory",
			path: filepath.Join(cachePath, "model", "rank-0", "dtype", "ab", "de_g0", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "path outside cache",
			path: filepath.Join("/other", "model_digest_r0", "abc", "de_g0", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "empty group suffix rejected",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "negative group suffix rejected",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g-1", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "leading zero group suffix rejected",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g01", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "uppercase group marker rejected",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_G0", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "unknown suffix rejected",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_x0", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "overflow group suffix rejected",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g999999999999999999999999999", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "non-hex second bucket rejected",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "zz_g0", "0000000000000000.bin"),
			ok:   false,
		},
		{
			name: "missing hex prefix in second bucket rejected",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "_g0", "0000000000000000.bin"),
			ok:   false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := ModelConfigPath(cachePath, test.path)
			if ok != test.ok || got != test.want {
				t.Fatalf("ModelConfigPath(%q) = %q, %v; want %q, %v", test.path, got, ok, test.want, test.ok)
			}
		})
	}
}

func TestRemovalCandidateForPath(t *testing.T) {
	cachePath := "/cache"
	wantConfig := filepath.Join(cachePath, "model_digest", "config.json")
	sha256Hex := "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	maxInt := math.MaxInt
	maxIntPlusOne := strconv.FormatUint(uint64(math.MaxInt)+1, 10)
	intPtr := func(v int) *int { return &v }

	tests := []struct {
		name       string
		path       string
		wantHash   uint64
		wantConfig string
		wantGroup  *int
		wantOK     bool
	}{
		{
			name:       "group 0",
			path:       filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0", "0000000000000001.bin"),
			wantHash:   1,
			wantConfig: wantConfig,
			wantGroup:  intPtr(0),
			wantOK:     true,
		},
		{
			name:       "group 1",
			path:       filepath.Join(cachePath, "model_digest_r0", "abc", "de_g1", "0000000000000002.bin"),
			wantHash:   2,
			wantConfig: wantConfig,
			wantGroup:  intPtr(1),
			wantOK:     true,
		},
		{
			name:       "group 12 multi-digit",
			path:       filepath.Join(cachePath, "model_digest_r0", "abc", "de_g12", "000000000000000c.bin"),
			wantHash:   0xc,
			wantConfig: wantConfig,
			wantGroup:  intPtr(12),
			wantOK:     true,
		},
		{
			name:       "group MaxInt",
			path:       filepath.Join(cachePath, "model_digest_r0", "abc", "de_g"+strconv.Itoa(maxInt), "000000000000000d.bin"),
			wantHash:   0xd,
			wantConfig: wantConfig,
			wantGroup:  &maxInt,
			wantOK:     true,
		},
		{
			name:       "sha256 hash with group 3",
			path:       filepath.Join(cachePath, "model_digest_r0", "9f8", "6d_g3", sha256Hex+".bin"),
			wantHash:   0xd15d6c15b0f00a08,
			wantConfig: wantConfig,
			wantGroup:  intPtr(3),
			wantOK:     true,
		},
		{
			name:       "xxhash 128-bit hash with group 0",
			path:       filepath.Join(cachePath, "model_digest_r0", "012", "34_g0", "0123456789abcdeffedcba9876543210.bin"),
			wantHash:   0xfedcba9876543210,
			wantConfig: wantConfig,
			wantGroup:  intPtr(0),
			wantOK:     true,
		},
		{
			name:       "model base ending in rank suffix",
			path:       filepath.Join(cachePath, "model_r0_r0", "abc", "de_g2", "0000000000000001.bin"),
			wantHash:   1,
			wantConfig: filepath.Join(cachePath, "model_r0", "config.json"),
			wantGroup:  intPtr(2),
			wantOK:     true,
		},
		{
			name:       "legacy groupless sha256 path",
			path:       filepath.Join(cachePath, "model_digest_r0", "abc", "de", sha256Hex+".bin"),
			wantHash:   0xd15d6c15b0f00a08,
			wantConfig: wantConfig,
			wantGroup:  nil,
			wantOK:     true,
		},
		{
			name: "legacy recursive layout grouped",
			path: filepath.Join(
				cachePath,
				"model",
				"block_size_16_blocks_per_file_256",
				"tp_1_pp_size_1_pcp_size_1",
				"rank_0",
				"bfloat16",
				"ab",
				"de_g0",
				"0000000000000001.bin",
			),
		},
		{
			name: "legacy recursive layout groupless",
			path: filepath.Join(
				cachePath,
				"model",
				"block_size_16_blocks_per_file_256",
				"tp_1_pp_size_1_pcp_size_1",
				"rank_0",
				"bfloat16",
				"ab",
				"de",
				"0000000000000001.bin",
			),
		},
		{
			name: "empty group suffix _g",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g", "0000000000000001.bin"),
		},
		{
			name: "negative group suffix _g-1",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g-1", "0000000000000001.bin"),
		},
		{
			name: "signed zero group suffix _g+0",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g+0", "0000000000000001.bin"),
		},
		{
			name: "signed positive group suffix _g+1",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g+1", "0000000000000001.bin"),
		},
		{
			name: "leading zeros _g00",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g00", "0000000000000001.bin"),
		},
		{
			name: "leading zero _g01",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g01", "0000000000000001.bin"),
		},
		{
			name: "trailing garbage _g1a",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g1a", "0000000000000001.bin"),
		},
		{
			name: "double group suffix _g0_g1",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0_g1", "0000000000000001.bin"),
		},
		{
			name: "uppercase group marker _G0",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_G0", "0000000000000001.bin"),
		},
		{
			name: "unknown suffix _x0",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_x0", "0000000000000001.bin"),
		},
		{
			name: "dangling underscore",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_", "0000000000000001.bin"),
		},
		{
			name: "double underscore",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de__g0", "0000000000000001.bin"),
		},
		{
			name: "leading space in group suffix",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g 1", "0000000000000001.bin"),
		},
		{
			name: "trailing space in group suffix",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g1 ", "0000000000000001.bin"),
		},
		{
			name: "huge overflow group suffix",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g999999999999999999999999999", "0000000000000001.bin"),
		},
		{
			name: "MaxInt+1 overflow group suffix",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g"+maxIntPlusOne, "0000000000000001.bin"),
		},
		{
			name: "missing hex bucket _g0",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "_g0", "0000000000000001.bin"),
		},
		{
			name: "short hex bucket d_g0",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "d_g0", "0000000000000001.bin"),
		},
		{
			name: "non-hex bucket zz_g0",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "zz_g0", "0000000000000001.bin"),
		},
		{
			name: "non-hex groupless bucket zz",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "zz", "0000000000000001.bin"),
		},
		{
			name: "invalid block hash",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0", "junk.bin"),
		},
		{
			name: "path outside cache root",
			path: filepath.Join("/other", "model_digest_r0", "abc", "de_g0", "0000000000000001.bin"),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := RemovalCandidateForPath(cachePath, test.path)
			if ok != test.wantOK {
				t.Fatalf("RemovalCandidateForPath(%q) ok = %v, want %v (got %+v)", test.path, ok, test.wantOK, got)
			}
			if !test.wantOK {
				return
			}
			if got.BlockHash != test.wantHash || got.ModelConfigPath != test.wantConfig {
				t.Fatalf("RemovalCandidateForPath(%q) = %+v, want hash=%#x config=%q", test.path, got, test.wantHash, test.wantConfig)
			}
			switch {
			case test.wantGroup == nil && got.GroupIdx != nil:
				t.Fatalf("RemovalCandidateForPath(%q).GroupIdx = %d, want nil", test.path, *got.GroupIdx)
			case test.wantGroup != nil && (got.GroupIdx == nil || *got.GroupIdx != *test.wantGroup):
				t.Fatalf("RemovalCandidateForPath(%q).GroupIdx = %v, want %d", test.path, got.GroupIdx, *test.wantGroup)
			}
		})
	}
}
