package main

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type browseItem struct {
	Name     string `json:"name"`
	Path     string `json:"path"`
	IsDir    bool   `json:"is_dir"`
	Size     int64  `json:"size"`
	Modified string `json:"modified"`
	FID      string `json:"fid"`
}

type cloudFileEntry struct {
	Path     string `json:"path"`
	Size     int64  `json:"size"`
	SHA1     string `json:"sha1"`
	Modified string `json:"modified"`
}

type cloudDirectoryEntry struct {
	Path   string `json:"path"`
	Parent string `json:"parent"`
	Name   string `json:"name"`
}

func formatCloudTime(timestamp int64) string {
	if timestamp <= 0 {
		return ""
	}
	return time.Unix(timestamp, 0).Format("2006-01-02 15:04:05")
}

func (c *cloudClient) resolveDir(ctx context.Context, dirPath string) (string, error) {
	cleaned, err := cleanMountPath(dirPath)
	if err != nil {
		return "", err
	}
	if cleaned == "/" {
		return "0", nil
	}
	c.pathMu.Lock()
	defer c.pathMu.Unlock()
	cid := "0"
	for _, segment := range strings.Split(strings.Trim(cleaned, "/"), "/") {
		entries, err := c.listDir(ctx, cid)
		if err != nil {
			return "", err
		}
		found := false
		for _, entry := range entries {
			if entry.IsDir() && entry.Fn == segment {
				cid = entry.Fid
				found = true
				break
			}
		}
		if !found {
			return "", errBadRequest("云端目录不存在：" + cleaned)
		}
	}
	return cid, nil
}

func (c *cloudClient) resolveDirCreate(ctx context.Context, dirPath string) (string, int, error) {
	cleaned, err := cleanMountPath(dirPath)
	if err != nil {
		return "", 0, err
	}
	if cleaned == "/" {
		return "0", 0, nil
	}
	c.pathMu.Lock()
	defer c.pathMu.Unlock()
	cid := "0"
	created := 0
	for _, segment := range strings.Split(strings.Trim(cleaned, "/"), "/") {
		entries, err := c.listDir(ctx, cid)
		if err != nil {
			return "", created, err
		}
		found := false
		for _, entry := range entries {
			if entry.IsDir() && entry.Fn == segment {
				cid = entry.Fid
				found = true
				break
			}
		}
		if found {
			continue
		}
		newID, mkErr := c.mkdir(ctx, cid, segment)
		if mkErr != nil {
			return "", created, mkErr
		}
		created++
		cid = newID
	}
	return cid, created, nil
}

func (c *cloudClient) ensureDirPath(ctx context.Context, dirPath string) (string, error) {
	cid, _, err := c.resolveDirCreate(ctx, dirPath)
	return cid, err
}

func (c *cloudClient) renameFolder(ctx context.Context, dirPath, newName string) (map[string]any, error) {
	cleaned, err := cleanMountPath(dirPath)
	if err != nil {
		return nil, err
	}
	if cleaned == "/" {
		return nil, errBadRequest("不能重命名根目录")
	}
	newName = strings.TrimSpace(newName)
	if newName == "" || newName == "." || newName == ".." || len([]byte(newName)) > 255 || strings.ContainsAny(newName, "/\\\x00") {
		return nil, errBadRequest("新目录名称无效")
	}
	parentPath := path.Dir(cleaned)
	oldName := path.Base(cleaned)
	parentID, err := c.resolveDir(ctx, parentPath)
	if err != nil {
		return nil, err
	}
	entries, err := c.listDir(ctx, parentID)
	if err != nil {
		return nil, err
	}
	var target *cloudFile
	for i := range entries {
		if entries[i].Fn == oldName {
			if !entries[i].IsDir() {
				return nil, errBadRequest("目标不是云端目录：" + cleaned)
			}
			target = &entries[i]
			break
		}
	}
	if target == nil {
		return nil, errBadRequest("云端目录不存在：" + cleaned)
	}
	if target.Fn == newName {
		return map[string]any{"path": cleaned, "name": newName, "file_id": target.Fid, "changed": false}, nil
	}
	for _, entry := range entries {
		if entry.Fn == newName && entry.Fid != target.Fid {
			return nil, errBadRequest("同一目录下已存在同名文件或目录：" + newName)
		}
	}
	var resp struct {
		FileName flexString `json:"file_name"`
	}
	form := url.Values{"file_id": {target.Fid}, "file_name": {newName}, "star": {""}}
	if err := c.authRequest(ctx, http.MethodPost, apiBaseURL+"/open/ufile/update", nil, form, &resp); err != nil {
		return nil, err
	}
	c.clearListCache()
	return map[string]any{
		"path":      path.Join(parentPath, newName),
		"name":      newName,
		"file_id":   target.Fid,
		"parent_id": parentID,
		"changed":   true,
	}, nil
}

func (c *cloudClient) browse(ctx context.Context, dirPath string) (map[string]any, error) {
	cleaned, err := cleanMountPath(dirPath)
	if err != nil {
		return nil, err
	}
	cid, err := c.resolveDir(ctx, cleaned)
	if err != nil {
		return nil, err
	}
	entries, err := c.listDir(ctx, cid)
	if err != nil {
		return nil, err
	}
	items := make([]browseItem, 0, len(entries))
	for _, entry := range entries {
		items = append(items, browseItem{
			Name:     entry.Fn,
			Path:     path.Join(cleaned, entry.Fn),
			IsDir:    entry.IsDir(),
			Size:     entry.FS,
			Modified: formatCloudTime(entry.Upt),
			FID:      entry.Fid,
		})
	}
	parent := path.Dir(cleaned)
	if cleaned == "/" {
		parent = "/"
	}
	return map[string]any{"path": cleaned, "parent": parent, "items": items}, nil
}

func (c *cloudClient) cloudList(ctx context.Context, rootPath string, maxDirectories int) (map[string]any, error) {
	cleaned, err := cleanMountPath(rootPath)
	if err != nil {
		return nil, err
	}
	rootCID, err := c.resolveDir(ctx, cleaned)
	if err != nil {
		return nil, err
	}
	files := make([]cloudFileEntry, 0)
	directories := make([]cloudDirectoryEntry, 0)
	type queueItem struct {
		cid    string
		prefix string
	}
	queue := []queueItem{{cid: rootCID, prefix: ""}}
	visited := make(map[string]bool)
	truncated := false
	listedDirectories := 0
	for len(queue) > 0 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		current := queue[0]
		queue = queue[1:]
		if visited[current.cid] {
			continue
		}
		visited[current.cid] = true
		listedDirectories++
		entries, err := c.listDir(ctx, current.cid)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			relative := entry.Fn
			if current.prefix != "" {
				relative = path.Join(current.prefix, entry.Fn)
			}
			if entry.IsDir() {
				if maxDirectories <= 0 || len(directories) >= maxDirectories {
					truncated = true
					break
				}
				parent := path.Dir(relative)
				directories = append(directories, cloudDirectoryEntry{Path: relative, Parent: parent, Name: entry.Fn})
				queue = append(queue, queueItem{cid: entry.Fid, prefix: relative})
			} else {
				files = append(files, cloudFileEntry{
					Path:     relative,
					Size:     entry.FS,
					SHA1:     entry.Sha1,
					Modified: formatCloudTime(entry.Upt),
				})
			}
		}
		if truncated || (maxDirectories > 0 && listedDirectories >= maxDirectories) {
			truncated = true
			break
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	sort.Slice(directories, func(i, j int) bool { return directories[i].Path < directories[j].Path })
	return map[string]any{"files": files, "directories": directories, "truncated": truncated}, nil
}

func (c *cloudClient) deleteByPaths(ctx context.Context, paths []string) (int, error) {
	targets := make([]deleteTarget, 0, len(paths))
	touchedParents := make(map[string]bool)
	for _, raw := range paths {
		cleaned, err := cleanMountPath(raw)
		if err != nil {
			return 0, err
		}
		if cleaned == "/" {
			return 0, errBadRequest("不能删除根目录")
		}
		parentPath := path.Dir(cleaned)
		name := path.Base(cleaned)
		parentCID, err := c.resolveDir(ctx, parentPath)
		if err != nil {
			continue
		}
		entries, err := c.listDir(ctx, parentCID)
		if err != nil {
			return 0, err
		}
		matched := false
		for _, entry := range entries {
			if entry.Fn == name && !entry.IsDir() {
				targets = append(targets, deleteTarget{FID: entry.Fid, ParentID: parentCID})
				touchedParents[parentCID] = true
				matched = true
				break
			}
		}
		if !matched {
			touchedParents[parentCID] = true
		}
	}
	if len(targets) == 0 {
		return 0, nil
	}
	if err := c.deleteFiles(ctx, targets); err != nil {
		return 0, err
	}
	for parent := range touchedParents {
		c.invalidateDir(parent)
	}
	return len(targets), nil
}

func (c *cloudClient) downloadLink(ctx context.Context, filePath string) (map[string]any, error) {
	cleaned, err := cleanMountPath(filePath)
	if err != nil {
		return nil, err
	}
	if cleaned == "/" {
		return nil, errBadRequest("根目录没有下载链接")
	}
	parentCID, err := c.resolveDir(ctx, path.Dir(cleaned))
	if err != nil {
		return nil, err
	}
	entries, err := c.listDir(ctx, parentCID)
	if err != nil {
		return nil, err
	}
	name := path.Base(cleaned)
	for _, entry := range entries {
		if entry.IsDir() || entry.Fn != name {
			continue
		}
		if entry.Pc == "" {
			return nil, errUpstream("115 文件缺少提取码，无法生成下载链接")
		}
		url, err := c.downURL(ctx, entry.Pc)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"path":     cleaned,
			"name":     entry.Fn,
			"size":     entry.FS,
			"sha1":     entry.Sha1,
			"fid":      entry.Fid,
			"url":      url,
			"modified": formatCloudTime(entry.Upt),
		}, nil
	}
	return nil, errBadRequest("云端文件不存在：" + cleaned)
}

func (c *cloudClient) hashLocal(ctx context.Context, relPath, sourceSubdir string) (map[string]any, error) {
	clean, err := cleanRelativePath(relPath)
	if err != nil {
		return nil, err
	}
	root := effectiveSourceRoot()
	if strings.TrimSpace(sourceSubdir) != "" {
		resolved, resolveErr := resolveSourceWithSubdir(sourceSubdir)
		if resolveErr != nil {
			return nil, resolveErr
		}
		root = resolved
	}
	absolute := filepath.Join(root, filepath.FromSlash(clean))
	if !ensureWithinRoot(root, absolute) {
		return nil, errBadRequest("文件路径越界")
	}
	info, err := os.Lstat(absolute)
	if err != nil || !info.Mode().IsRegular() {
		return nil, errBadRequest("本地文件不存在或不是常规文件")
	}
	size, mtime := info.Size(), info.ModTime().Unix()
	sha1Value, preID := c.cachedHash(clean, size, mtime)
	cached := sha1Value != "" && preID != ""
	if !cached {
		sha1Value, preID, err = computeFileHashes(ctx, absolute, size)
		if err != nil {
			return nil, errUpstream("计算本地文件哈希失败")
		}
		c.rememberHash(clean, size, mtime, sha1Value, preID)
	}
	return map[string]any{"rel_path": clean, "size": size, "mtime": mtime, "sha1": sha1Value, "preid": preID, "cached": cached}, nil
}
