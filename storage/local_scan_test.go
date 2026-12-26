package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestScanSourceWithProgressScopesBeforeDescending(t *testing.T) {
	root := t.TempDir()
	for _, rel := range []string{"keep/nested/a.mp4", "keep/other/b.mp4", "skip/deep/c.mp4"} {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(rel), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	files, directories, _, truncated := scanSourceWithProgress(context.Background(), root, nil, nil, nil, nil, "", []string{"keep/nested/a.mp4"})
	if truncated {
		t.Fatal("scoped scan was truncated")
	}
	filePaths := make([]string, 0, len(files))
	for _, file := range files {
		filePaths = append(filePaths, file.RelPath)
	}
	if !reflect.DeepEqual(filePaths, []string{"keep/nested/a.mp4"}) {
		t.Fatalf("scanned files outside selected path: %#v", filePaths)
	}
	directoryPaths := make([]string, 0, len(directories))
	for _, directory := range directories {
		directoryPaths = append(directoryPaths, directory.RelPath)
	}
	if !reflect.DeepEqual(directoryPaths, []string{"keep", "keep/nested"}) {
		t.Fatalf("scanned directories outside selected path: %#v", directoryPaths)
	}
}
