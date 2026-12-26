package main

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

var rootFS = struct {
	sync.RWMutex
	dir string
}{dir: "/source"}

var sourceSubdirFS = struct {
	sync.RWMutex
	dir string
}{dir: "/"}

func setSourceRoot(root string) {
	rootFS.Lock()
	rootFS.dir = root
	rootFS.Unlock()
}

func sourceRoot() string {
	rootFS.RLock()
	defer rootFS.RUnlock()
	return rootFS.dir
}

func setSourceSubdir(subdir string) error {
	cleaned, err := cleanMountPath(subdir)
	if err != nil {
		return err
	}
	if _, err := resolveSourceWithSubdir(cleaned); err != nil {
		return err
	}
	sourceSubdirFS.Lock()
	sourceSubdirFS.dir = cleaned
	sourceSubdirFS.Unlock()
	resetLocalWatcher()
	return nil
}

func sourceSubdir() string {
	sourceSubdirFS.RLock()
	defer sourceSubdirFS.RUnlock()
	return sourceSubdirFS.dir
}

func resolveSourceWithSubdir(subdir string) (string, error) {
	base := sourceRoot()
	cleaned, err := cleanMountPath(subdir)
	if err != nil {
		return "", err
	}
	absolute := filepath.Join(base, filepath.FromSlash(strings.TrimPrefix(cleaned, "/")))
	if !ensureWithinRoot(base, absolute) {
		return "", errBadRequest("本地目录越界")
	}
	info, err := os.Stat(absolute)
	if err != nil || !info.IsDir() {
		return "", errBadRequest("本地目录不存在：" + cleaned)
	}
	return absolute, nil
}

func effectiveSourceRoot() string {
	root, err := resolveSourceWithSubdir(sourceSubdir())
	if err != nil {
		return sourceRoot()
	}
	return root
}

func browseLocal(rawPath string) (map[string]any, error) {
	cleaned, err := cleanMountPath(rawPath)
	if err != nil {
		return nil, err
	}
	absolute, err := resolveSourceWithSubdir(cleaned)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(absolute)
	if err != nil {
		return nil, errBadRequest("无法读取本地目录：" + cleaned)
	}
	items := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		name := entry.Name()
		items = append(items, map[string]any{
			"name":   name,
			"path":   path.Join(cleaned, name),
			"is_dir": true,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i]["name"].(string) < items[j]["name"].(string)
	})
	parent := path.Dir(cleaned)
	if cleaned == "/" {
		parent = "/"
	}
	return map[string]any{
		"path":   cleaned,
		"parent": parent,
		"mount":  filepath.ToSlash(sourceRoot()),
		"items":  items,
	}, nil
}

type diskInfo struct {
	Total int64 `json:"total"`
	Used  int64 `json:"used"`
	Free  int64 `json:"free"`
}

func cleanMountPath(raw string) (string, error) {
	if strings.ContainsRune(raw, 0) || strings.Contains(raw, "\\") {
		return "", errBadRequest("路径包含无效字符")
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "/" {
		return "/", nil
	}
	for _, segment := range strings.Split(trimmed, "/") {
		if segment == ".." {
			return "", errBadRequest("路径不能包含 ..")
		}
	}
	cleaned := path.Clean("/" + trimmed)
	return cleaned, nil
}

func cleanRelativePath(raw string) (string, error) {
	if strings.ContainsRune(raw, 0) || strings.Contains(raw, "\\") {
		return "", errBadRequest("路径包含无效字符")
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errBadRequest("相对路径不能为空")
	}
	for _, segment := range strings.Split(trimmed, "/") {
		if segment == ".." {
			return "", errBadRequest("路径不能包含 ..")
		}
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == "" || strings.HasPrefix(cleaned, "../") || cleaned == ".." {
		return "", errBadRequest("相对路径无效")
	}
	if strings.HasPrefix(cleaned, "/") {
		return "", errBadRequest("相对路径不能以 / 开头")
	}
	return cleaned, nil
}

type scanDirectory struct {
	RelPath string `json:"rel_path"`
}

type scanFile struct {
	RelPath string `json:"rel_path"`
	Size    int64  `json:"size"`
	Mtime   int64  `json:"mtime"`
	Sha1    string `json:"sha1,omitempty"`
}

type scanFilter struct {
	excludeExtensions map[string]bool
	includeExtensions map[string]bool
	keywords          []string
}

func normalizeExtension(raw string) string {
	extension := strings.ToLower(strings.TrimSpace(raw))
	if extension == "" {
		return ""
	}
	if !strings.HasPrefix(extension, ".") {
		extension = "." + extension
	}
	return extension
}

func buildScanFilter(excludeExtensions, excludeDirKeywords, includeExtensions []string) scanFilter {
	filter := scanFilter{
		excludeExtensions: make(map[string]bool),
		includeExtensions: make(map[string]bool),
	}
	for _, extension := range excludeExtensions {
		if extension = normalizeExtension(extension); extension != "" {
			filter.excludeExtensions[extension] = true
		}
	}
	for _, extension := range includeExtensions {
		if extension = normalizeExtension(extension); extension != "" {
			filter.includeExtensions[extension] = true
		}
	}
	for _, keyword := range excludeDirKeywords {
		if keyword = strings.TrimSpace(keyword); keyword != "" {
			filter.keywords = append(filter.keywords, strings.ToLower(keyword))
		}
	}
	return filter
}

func (f scanFilter) dirExcluded(name string) bool {
	lower := strings.ToLower(name)
	for _, keyword := range f.keywords {
		if strings.Contains(lower, keyword) {
			return true
		}
	}
	return false
}

func (f scanFilter) fileAllowed(name string) bool {
	extension := strings.ToLower(filepath.Ext(name))
	if f.excludeExtensions[extension] {
		return false
	}
	if len(f.includeExtensions) > 0 && !f.includeExtensions[extension] {
		return false
	}
	return true
}

func (f scanFilter) relAllowed(rel string) bool {
	if rel == "" || rel == "." {
		return false
	}
	parts := strings.Split(rel, "/")
	for index := 0; index < len(parts)-1; index++ {
		if f.dirExcluded(parts[index]) {
			return false
		}
	}
	return f.fileAllowed(parts[len(parts)-1])
}

type localWatchState struct {
	mu           sync.Mutex
	root         string
	files        map[string]scanFile
	tracker      *changeTracker
	watchVersion int64
}

var localWatch = &localWatchState{}

func (s *localWatchState) ensureWatcher(root string) *changeTracker {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tracker != nil && s.tracker.ready() && s.root == root {
		return s.tracker
	}
	if s.tracker != nil {
		s.tracker.close()
		if version := s.tracker.currentVersion(); version > s.watchVersion {
			s.watchVersion = version
		}
		s.tracker = nil
	}
	s.root = root
	s.files = nil
	if _, err := os.Stat(root); err != nil {
		return nil
	}
	version := s.watchVersion
	restarted := version > 0
	if restarted {
		version++
	} else {
		version = 1
	}
	tracker := newChangeTracker(root, version, restarted)
	if tracker.ready() {
		s.tracker = tracker
		s.watchVersion = tracker.currentVersion()
		return tracker
	}
	tracker.close()
	return nil
}

func (s *localWatchState) readyFor(root string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tracker != nil && s.tracker.ready() && s.root == root
}

func (s *localWatchState) setSnapshot(root string, files []scanFile) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.root != root {
		return
	}
	if s.tracker == nil || !s.tracker.ready() {
		s.files = nil
		return
	}
	snapshot := make(map[string]scanFile, len(files))
	for _, item := range files {
		snapshot[item.RelPath] = item
	}
	s.files = snapshot
}

func resetLocalWatcher() {
	localWatch.mu.Lock()
	defer localWatch.mu.Unlock()
	if localWatch.tracker != nil {
		localWatch.tracker.close()
		if version := localWatch.tracker.currentVersion(); version > localWatch.watchVersion {
			localWatch.watchVersion = version
		}
		localWatch.tracker = nil
	}
	localWatch.root = ""
	localWatch.files = nil
}

func closeLocalWatcher() {
	resetLocalWatcher()
}

func localWatcherReady(root string) bool {
	localWatch.ensureWatcher(root)
	return localWatch.readyFor(root)
}

func (s *localWatchState) watch(ctx context.Context, root string, afterVersion int64, timeout time.Duration) watchResult {
	tracker := s.ensureWatcher(root)
	if tracker == nil {
		s.mu.Lock()
		version := s.watchVersion
		s.mu.Unlock()
		return watchResult{Version: version, Paths: []string{}, FullRequired: true, WatcherReady: false}
	}
	return tracker.watch(ctx, afterVersion, timeout)
}

func scanSource(ctx context.Context, root string, excludeExtensions, excludeDirKeywords, includeExtensions []string, cache *cloudClient) ([]scanFile, []scanDirectory, map[string]any, bool) {
	return scanSourceWithProgress(ctx, root, excludeExtensions, excludeDirKeywords, includeExtensions, cache, "", nil)
}

func scanSourceWithProgress(ctx context.Context, root string, excludeExtensions, excludeDirKeywords, includeExtensions []string, cache *cloudClient, progressID string, paths []string) ([]scanFile, []scanDirectory, map[string]any, bool) {
	return scanSourcePathsWithProgress(ctx, root, excludeExtensions, excludeDirKeywords, includeExtensions, cache, progressID, paths)
}

func scanSourcePathsWithProgress(ctx context.Context, root string, excludeExtensions, excludeDirKeywords, includeExtensions []string, cache *cloudClient, progressID string, paths []string) ([]scanFile, []scanDirectory, map[string]any, bool) {
	filter := buildScanFilter(excludeExtensions, excludeDirKeywords, includeExtensions)
	localWatch.ensureWatcher(root)
	if progressID != "" && cache != nil {
		cache.setCloudListProgress(progressID, 0, 0, 0, true, []cloudProgressItem{{Kind: "本地目录", Path: "."}})
	}
	disk, _ := sourceDisk(root)
	files := make([]scanFile, 0)
	directories := make([]scanDirectory, 0)
	truncated := false
	selected := map[string]bool{}
	for _, path := range paths {
		clean := strings.Trim(filepath.ToSlash(filepath.Clean(path)), "/")
		if clean != "." && clean != "" {
			selected[clean] = true
		}
	}
	_ = filepath.WalkDir(root, func(filePath string, entry os.DirEntry, walkErr error) error {
		if ctx.Err() != nil {
			return filepath.SkipAll
		}
		if walkErr != nil {
			if filePath == root {
				truncated = true
				return filepath.SkipAll
			}
			truncated = true
			return nil
		}
		if filePath == root {
			return nil
		}
		name := entry.Name()
		relative, err := filepath.Rel(root, filePath)
		if err != nil {
			truncated = true
			return nil
		}
		relative = filepath.ToSlash(relative)
		if entry.Type()&os.ModeSymlink != 0 || entry.Type()&os.ModeNamedPipe != 0 || entry.Type()&os.ModeSocket != 0 || entry.Type()&os.ModeDevice != 0 {
			return nil
		}
		keep := len(selected) == 0
		if !keep {
			for selectedPath := range selected {
				if relative == selectedPath || strings.HasPrefix(relative, selectedPath+"/") || (entry.IsDir() && strings.HasPrefix(selectedPath, relative+"/")) {
					keep = true
					break
				}
			}
		}
		if entry.IsDir() {
			if filter.dirExcluded(name) || !keep {
				return filepath.SkipDir
			}
			if progressID != "" && cache != nil {
				cache.setCloudListProgress(progressID, len(directories), len(files), 0, true, []cloudProgressItem{{Kind: "本地目录", Path: relative}})
			}
			directories = append(directories, scanDirectory{RelPath: relative})
			return nil
		}
		if !keep || !filter.fileAllowed(name) {
			return nil
		}
		if progressID != "" && cache != nil {
			cache.setCloudListProgress(progressID, len(directories), len(files), 0, true, []cloudProgressItem{{Kind: "本地文件", Path: relative}})
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			truncated = true
			return nil
		}
		item := scanFile{RelPath: relative, Size: info.Size(), Mtime: info.ModTime().Unix()}
		if cache != nil {
			if sha1Value, _ := cache.cachedHash(relative, item.Size, item.Mtime); sha1Value != "" {
				item.Sha1 = sha1Value
			}
		}
		files = append(files, item)
		return nil
	})
	sort.Slice(files, func(i, j int) bool { return files[i].RelPath < files[j].RelPath })
	sort.Slice(directories, func(i, j int) bool { return directories[i].RelPath < directories[j].RelPath })
	localWatch.setSnapshot(root, files)
	return files, directories, disk, truncated
}

func collectSubtree(ctx context.Context, root, relDir string, filter scanFilter, cache *cloudClient) (map[string]scanFile, bool) {
	absolute := root
	if relDir != "." && relDir != "" {
		absolute = filepath.Join(root, filepath.FromSlash(relDir))
	}
	result := make(map[string]scanFile)
	truncated := false
	_ = filepath.WalkDir(absolute, func(current string, entry os.DirEntry, walkErr error) error {
		if ctx.Err() != nil {
			return filepath.SkipAll
		}
		if walkErr != nil {
			if current == absolute {
				truncated = true
				return filepath.SkipAll
			}
			truncated = true
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 || entry.Type()&os.ModeNamedPipe != 0 || entry.Type()&os.ModeSocket != 0 || entry.Type()&os.ModeDevice != 0 {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.IsDir() {
			if current != absolute && filter.dirExcluded(entry.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !filter.fileAllowed(entry.Name()) {
			return nil
		}
		relative, err := filepath.Rel(root, current)
		if err != nil {
			truncated = true
			return nil
		}
		relative = filepath.ToSlash(relative)
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			truncated = true
			return nil
		}
		item := scanFile{RelPath: relative, Size: info.Size(), Mtime: info.ModTime().Unix()}
		if cache != nil {
			if sha1Value, _ := cache.cachedHash(relative, item.Size, item.Mtime); sha1Value != "" {
				item.Sha1 = sha1Value
			}
		}
		result[relative] = item
		return nil
	})
	return result, truncated
}

func scanSourceIncremental(ctx context.Context, root string, excludeExtensions, excludeDirKeywords, includeExtensions []string, cache *cloudClient) ([]scanFile, []string, bool, bool, bool) {
	filter := buildScanFilter(excludeExtensions, excludeDirKeywords, includeExtensions)
	tracker := localWatch.ensureWatcher(root)
	if tracker == nil || !tracker.ready() {
		return nil, nil, true, false, false
	}
	localWatch.mu.Lock()
	defer localWatch.mu.Unlock()
	if localWatch.root != root || localWatch.files == nil {
		return nil, nil, true, false, true
	}
	dirtyPaths, overflow := tracker.popChanges()
	if overflow {
		return nil, nil, true, false, true
	}
	if len(dirtyPaths) == 0 {
		return nil, nil, false, false, true
	}
	changed := make(map[string]scanFile)
	deleted := make(map[string]bool)
	truncated := false
	removePrefix := func(rel string) {
		for key := range localWatch.files {
			if key == rel || strings.HasPrefix(key, rel+"/") {
				deleted[key] = true
				delete(localWatch.files, key)
			}
		}
	}
	for _, rel := range dirtyPaths {
		rel = strings.TrimPrefix(path.Clean("/"+rel), "/")
		if rel == "" || rel == "." {
			return nil, nil, true, false, true
		}
		absolute := filepath.Join(root, filepath.FromSlash(rel))
		if !ensureWithinRoot(root, absolute) {
			continue
		}
		info, err := os.Lstat(absolute)
		if err != nil {
			if os.IsNotExist(err) {
				removePrefix(rel)
			}
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			removePrefix(rel)
			continue
		}
		if info.IsDir() {
			segments := strings.Split(rel, "/")
			excludedDir := false
			for _, segment := range segments {
				if filter.dirExcluded(segment) {
					excludedDir = true
					break
				}
			}
			if excludedDir {
				removePrefix(rel)
				continue
			}
			current, subtreeTruncated := collectSubtree(ctx, root, rel, filter, cache)
			if subtreeTruncated {
				truncated = true
			}
			for key := range localWatch.files {
				if strings.HasPrefix(key, rel+"/") {
					if _, exists := current[key]; !exists {
						deleted[key] = true
						delete(localWatch.files, key)
					}
				}
			}
			for key, item := range current {
				old, exists := localWatch.files[key]
				if !exists || old.Size != item.Size || old.Mtime != item.Mtime {
					localWatch.files[key] = item
					changed[key] = item
				}
			}
			continue
		}
		if !info.Mode().IsRegular() || !filter.relAllowed(rel) {
			removePrefix(rel)
			continue
		}
		item := scanFile{RelPath: rel, Size: info.Size(), Mtime: info.ModTime().Unix()}
		old, exists := localWatch.files[rel]
		if !exists || old.Size != item.Size || old.Mtime != item.Mtime {
			if cache != nil {
				if sha1Value, _ := cache.cachedHash(rel, item.Size, item.Mtime); sha1Value != "" {
					item.Sha1 = sha1Value
				}
			}
			localWatch.files[rel] = item
			changed[rel] = item
		}
	}
	changedList := make([]scanFile, 0, len(changed))
	for _, item := range changed {
		changedList = append(changedList, item)
	}
	sort.Slice(changedList, func(i, j int) bool { return changedList[i].RelPath < changedList[j].RelPath })
	deletedList := make([]string, 0, len(deleted))
	for rel := range deleted {
		deletedList = append(deletedList, rel)
	}
	sort.Strings(deletedList)
	if truncated {
		return nil, nil, true, true, true
	}
	return changedList, deletedList, false, false, true
}

func ensureWithinRoot(root, target string) bool {
	relative, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	relative = filepath.ToSlash(relative)
	if relative == ".." || strings.HasPrefix(relative, "../") {
		return false
	}
	return true
}

const preHashSize = 128 * 1024

// computeFileHashes 计算完整文件 SHA1 与前 128KB SHA1（均为大写十六进制）。
func computeFileHashes(ctx context.Context, filePath string, size int64) (string, string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", "", err
	}
	defer file.Close()
	full := sha1.New()
	pre := sha1.New()
	buffer := make([]byte, 1024*1024)
	var read int64
	for {
		if ctx.Err() != nil {
			return "", "", ctx.Err()
		}
		n, readErr := file.Read(buffer)
		if n > 0 {
			chunk := buffer[:n]
			if read < preHashSize {
				remaining := preHashSize - read
				if int64(len(chunk)) <= remaining {
					pre.Write(chunk)
				} else {
					pre.Write(chunk[:remaining])
				}
			}
			full.Write(chunk)
			read += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return "", "", readErr
		}
		if size >= 0 && read >= size {
			break
		}
	}
	return strings.ToUpper(hex.EncodeToString(full.Sum(nil))), strings.ToUpper(hex.EncodeToString(pre.Sum(nil))), nil
}

func computeRangeSHA1(filePath string, start, end int64) (string, error) {
	if start < 0 || end < start {
		return "", errBadRequest("签名校验范围无效")
	}
	file, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()
	if _, err := file.Seek(start, io.SeekStart); err != nil {
		return "", err
	}
	length := end - start + 1
	hash := sha1.New()
	if _, err := io.CopyN(hash, file, length); err != nil {
		return "", err
	}
	return strings.ToUpper(hex.EncodeToString(hash.Sum(nil))), nil
}
