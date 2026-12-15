package blockpath

import (
	"path/filepath"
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
			name: "current sibling rank layout",
			path: filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0", "0000000000000000.bin"),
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
			name: "legacy recursive layout",
			path: filepath.Join(cachePath, "model", "rank_0", "dtype", "ab", "de_g0", "0000000000000000.bin"),
			want: filepath.Join(cachePath, "model", "config.json"),
			ok:   true,
		},
		{
			name: "legacy recursive layout with model name ending in rank suffix",
			path: filepath.Join(cachePath, "model_r0", "rank_0", "dtype", "ab", "de_g0", "0000000000000000.bin"),
			want: filepath.Join(cachePath, "model_r0", "config.json"),
			ok:   true,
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
	valid := filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0", "0000000000000001.bin")
	candidate, ok := RemovalCandidateForPath(cachePath, valid)
	if !ok || candidate.BlockHash != 1 || candidate.ModelConfigPath != filepath.Join(cachePath, "model_digest", "config.json") {
		t.Fatalf("RemovalCandidateForPath(%q) = %+v, %v; want hash 1 and model config path", valid, candidate, ok)
	}

	invalidHash := filepath.Join(cachePath, "model_digest_r0", "abc", "de_g0", "junk.bin")
	if _, ok := RemovalCandidateForPath(cachePath, invalidHash); ok {
		t.Fatalf("RemovalCandidateForPath(%q) accepted an invalid block hash", invalidHash)
	}

	unsupportedLayout := filepath.Join(cachePath, "model", "extra", "rank_0", "dtype", "ab", "de_g0", "0000000000000001.bin")
	if _, ok := RemovalCandidateForPath(cachePath, unsupportedLayout); ok {
		t.Fatalf("RemovalCandidateForPath(%q) accepted an unsupported layout", unsupportedLayout)
	}
}
