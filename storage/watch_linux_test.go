//go:build linux

package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLinuxWatchDoesNotConsumeScanChanges(t *testing.T) {
	root := t.TempDir()
	tracker := newChangeTracker(root, 1, false)
	if !tracker.ready() {
		t.Fatal("inotify watcher 不可用")
	}
	t.Cleanup(tracker.close)

	baseline := tracker.watch(context.Background(), 1, 10*time.Millisecond)
	if baseline.Version != 1 {
		t.Fatalf("初始版本不正确：%#v", baseline)
	}
	if err := os.WriteFile(filepath.Join(root, "sample.txt"), []byte("content"), 0600); err != nil {
		t.Fatal(err)
	}
	watched := tracker.watch(context.Background(), baseline.Version, 2*time.Second)
	if watched.Version <= baseline.Version || watched.FullRequired || len(watched.Paths) != 1 || watched.Paths[0] != "sample.txt" {
		t.Fatalf("inotify 事件不正确：%#v", watched)
	}

	paths, overflow := tracker.popChanges()
	if overflow || len(paths) != 1 || paths[0] != "sample.txt" {
		t.Fatalf("watch 不应消费 scan 所需变更：paths=%v overflow=%v", paths, overflow)
	}
}
