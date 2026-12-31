//nolint:testpackage // tests exercise the unexported parent cleanup helper.
package cleaner

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

func TestRemoveEmptyParents(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	emptyPath := filepath.Join(cachePath, "model_r0", "abc", "de_g0")
	if err := os.MkdirAll(emptyPath, 0o750); err != nil {
		t.Fatal(err)
	}

	removed := removeEmptyParents(emptyPath, cachePath, slog.New(slog.DiscardHandler))
	if removed != 3 {
		t.Fatalf("removed %d directories, want 3", removed)
	}
	if _, err := os.Stat(filepath.Join(cachePath, "model_r0")); !os.IsNotExist(err) {
		t.Fatalf("empty rank directory still exists: %v", err)
	}
	if _, err := os.Stat(cachePath); err != nil {
		t.Fatalf("cache root was removed: %v", err)
	}
}

func TestRemoveEmptyParentsIgnoresPathOutsideCache(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	outsidePath := filepath.Join(root, "other", "empty")
	if err := os.MkdirAll(outsidePath, 0o750); err != nil {
		t.Fatal(err)
	}

	if removed := removeEmptyParents(outsidePath, cachePath, slog.New(slog.DiscardHandler)); removed != 0 {
		t.Fatalf("removed %d directories outside the cache root", removed)
	}
	if _, err := os.Stat(outsidePath); err != nil {
		t.Fatalf("directory outside the cache root was removed: %v", err)
	}
}

func TestRemoveEmptyParentsGroupedShardPreservesSiblingGroup(t *testing.T) {
	root := t.TempDir()
	cachePath := filepath.Join(root, "cache")
	firstBucket := filepath.Join(cachePath, "model_r0", "abc")
	group0 := filepath.Join(firstBucket, "de_g0")
	group1 := filepath.Join(firstBucket, "de_g1")
	for _, dir := range []string{group0, group1} {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	siblingFile := filepath.Join(group1, "0000000000000001.bin")
	if err := os.WriteFile(siblingFile, []byte("cache"), 0o600); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.DiscardHandler)
	if removed := removeEmptyParents(group0, cachePath, logger); removed != 1 {
		t.Fatalf("removed %d directories, want 1", removed)
	}
	if _, err := os.Stat(group0); !os.IsNotExist(err) {
		t.Fatalf("empty group0 directory still exists: %v", err)
	}
	if _, err := os.Stat(group1); err != nil {
		t.Fatalf("sibling group1 directory was removed: %v", err)
	}
	if _, err := os.Stat(firstBucket); err != nil {
		t.Fatalf("parent bucket was removed while sibling group remained: %v", err)
	}

	if err := os.Remove(siblingFile); err != nil {
		t.Fatal(err)
	}
	if removed := removeEmptyParents(group1, cachePath, logger); removed != 3 {
		t.Fatalf("removed %d directories after sibling file removal, want 3", removed)
	}
	if _, err := os.Stat(filepath.Join(cachePath, "model_r0")); !os.IsNotExist(err) {
		t.Fatalf("empty rank directory still exists: %v", err)
	}
	if _, err := os.Stat(cachePath); err != nil {
		t.Fatalf("cache root was removed: %v", err)
	}
}
