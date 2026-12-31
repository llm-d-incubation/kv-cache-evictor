package pending_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/llm-d-incubation/kv-cache-evictor/filesystem/internal/pending"
)

func TestPathsAddClaimsOnce(t *testing.T) {
	paths := pending.NewPaths()

	if !paths.Add("/cache/a.bin") {
		t.Fatal("first Add returned false")
	}
	if paths.Add("/cache/a.bin") {
		t.Fatal("second Add returned true")
	}
	if got := paths.Len(); got != 1 {
		t.Fatalf("Len() = %d, want 1", got)
	}
}

func TestPathsRemoveAllowsAddAgain(t *testing.T) {
	paths := pending.NewPaths()
	paths.Add("/cache/a.bin")
	paths.Remove("/cache/a.bin")

	if !paths.Add("/cache/a.bin") {
		t.Fatal("Add after Remove returned false")
	}
}

func TestPathsConcurrentAdds(t *testing.T) {
	paths := pending.NewPaths()
	var successes atomic.Int32
	var workers sync.WaitGroup

	for i := 0; i < 16; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			if paths.Add("/cache/a.bin") {
				successes.Add(1)
			}
		}()
	}
	workers.Wait()

	if got := successes.Load(); got != 1 {
		t.Fatalf("successful concurrent Adds = %d, want 1", got)
	}
}

func TestPathsDistinguishesSameBlockHashAcrossGroups(t *testing.T) {
	paths := pending.NewPaths()
	groupless := "/cache/model_r0/abc/de/0000000000000001.bin"
	group0 := "/cache/model_r0/abc/de_g0/0000000000000001.bin"
	group1 := "/cache/model_r0/abc/de_g1/0000000000000001.bin"

	for _, path := range []string{groupless, group0, group1} {
		if !paths.Add(path) {
			t.Fatalf("Add(%q) returned false, want true", path)
		}
	}
	if got := paths.Len(); got != 3 {
		t.Fatalf("Len() = %d, want 3", got)
	}

	paths.Remove(group0)
	if paths.Contains(group0) {
		t.Fatalf("group0 remained pending after Remove")
	}
	if !paths.Contains(groupless) || !paths.Contains(group1) {
		t.Fatalf("removing group0 affected sibling group paths")
	}
	if got := paths.Len(); got != 2 {
		t.Fatalf("Len() after removing group0 = %d, want 2", got)
	}
}
