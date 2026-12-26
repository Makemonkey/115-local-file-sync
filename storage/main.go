package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	connectorVersion = "3.0.0"
	maxJSONBody      = 1 << 20
)

type service struct {
	internalToken string
	cloud         *cloudClient
	uploads       *uploadManager
	rcloneVersion string
	rcloneReady   bool
	startedAt     time.Time
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		os.Exit(runHealthcheck())
	}
	if len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "用法: sync115-storage [healthcheck]")
		os.Exit(2)
	}
	token := os.Getenv("SYNC115_INTERNAL_TOKEN")
	if token == "" {
		log.Print("SYNC115_INTERNAL_TOKEN 为必填环境变量")
		os.Exit(2)
	}
	root := os.Getenv("SYNC115_SOURCE_ROOT")
	if root == "" {
		root = "/source"
	}
	absoluteRoot, err := filepath.Abs(root)
	if err != nil || strings.ContainsRune(absoluteRoot, 0) {
		log.Print("SYNC115_SOURCE_ROOT 无效")
		os.Exit(2)
	}
	setSourceRoot(filepath.Clean(absoluteRoot))
	if localWatcherReady(effectiveSourceRoot()) {
		log.Print("本地文件变更监听已启动（inotify）")
	} else {
		log.Print("警告：本地文件变更监听不可用，将回退为定期全量扫描比对")
	}

	dataDir := os.Getenv("SYNC115_DATA_DIR")
	if dataDir == "" {
		dataDir = "/data"
	}
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		log.Printf("创建数据目录失败: %v", err)
		os.Exit(2)
	}
	stagingDir := os.Getenv("SYNC115_STAGING_DIR")
	if stagingDir == "" {
		stagingDir = filepath.Join(dataDir, "staging")
	}
	if err := os.MkdirAll(stagingDir, 0755); err != nil {
		log.Printf("创建暂存目录失败: %v", err)
		os.Exit(2)
	}
	rcloneBinary := os.Getenv("SYNC115_RCLONE_BINARY")
	if rcloneBinary == "" {
		rcloneBinary = "/usr/local/bin/rclone"
	}

	cloud := newCloudClient(dataDir)
	uploads := newUploadManager(cloud, dataDir, stagingDir, rcloneBinary)
	svc := &service{
		internalToken: token,
		cloud:         cloud,
		uploads:       uploads,
		startedAt:     time.Now(),
	}
	svc.rcloneVersion, svc.rcloneReady = detectRclone(rcloneBinary)
	if !svc.rcloneReady {
		log.Print("警告：rclone 不可用，暂存传输功能将不可用")
	}

	server := &http.Server{
		Addr:              "0.0.0.0:8080",
		Handler:           svc.handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("sync115-storage %s 监听 0.0.0.0:8080", connectorVersion)
		serverErr <- server.ListenAndServe()
	}()
	select {
	case <-ctx.Done():
		closeLocalWatcher()
		uploads.cancelAll()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("关闭服务失败: %v", err)
		}
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("监听失败: %v", err)
			os.Exit(1)
		}
	}
}

var rcloneVersionPattern = regexp.MustCompile(`v\d+\.\d+\.\d+`)

func detectRclone(binary string) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, binary, "version").Output()
	if err != nil {
		return "", false
	}
	match := rcloneVersionPattern.FindString(string(output))
	if match == "" {
		return "unknown", true
	}
	return strings.TrimPrefix(match, "v"), true
}

func runHealthcheck() int {
	client := &http.Client{Timeout: 2 * time.Second}
	response, err := client.Get("http://127.0.0.1:8080/healthz")
	if err != nil {
		return 1
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 1
	}
	var payload map[string]any
	if json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&payload) != nil || payload["ok"] != true {
		return 1
	}
	return 0
}

func (s *service) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/v1/", s.handleV1)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusNotFound, "接口不存在")
	})
	return mux
}

func (s *service) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, r, http.StatusMethodNotAllowed, "仅支持 GET")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                s.rcloneReady,
		"connector_ready":   true,
		"rclone":            s.rcloneReady,
		"version":           connectorVersion,
		"connector_version": connectorVersion,
		"rclone_version":    s.rcloneVersion,
	})
}

func (s *service) handleV1(w http.ResponseWriter, r *http.Request) {
	provided := r.Header.Get("X-Internal-Token")
	if provided == "" || subtle.ConstantTimeCompare([]byte(provided), []byte(s.internalToken)) != 1 {
		writeError(w, r, http.StatusUnauthorized, "内部通信认证失败")
		return
	}
	switch {
	case r.URL.Path == "/v1/storage" && r.Method == http.MethodGet:
		s.handleStorage(w, r)
	case r.URL.Path == "/v1/authorization" && r.Method == http.MethodPost:
		s.handleAuthorization(w, r)
	case r.URL.Path == "/v1/authorization" && r.Method == http.MethodDelete:
		s.handleDeleteAuthorization(w, r)
	case r.URL.Path == "/v1/account" && r.Method == http.MethodGet:
		s.handleAccount(w, r)
	case r.URL.Path == "/v1/browse" && r.Method == http.MethodGet:
		s.handleBrowse(w, r)
	case r.URL.Path == "/v1/cloud-list" && r.Method == http.MethodGet:
		s.handleCloudList(w, r)
	case r.URL.Path == "/v1/snapshot" && r.Method == http.MethodGet:
		s.handleCloudList(w, r)
	case r.URL.Path == "/v1/cloud-progress" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, s.cloud.cloudListProgress(r.URL.Query().Get("id")))
	case r.URL.Path == "/v1/local-browse" && r.Method == http.MethodGet:
		s.handleLocalBrowse(w, r)
	case r.URL.Path == "/v1/scan" && r.Method == http.MethodPost:
		s.handleScan(w, r)
	case r.URL.Path == "/v1/watch" && r.Method == http.MethodGet:
		s.handleWatch(w, r)
	case r.URL.Path == "/v1/directories" && r.Method == http.MethodPost:
		s.handleDirectories(w, r)
	case r.URL.Path == "/v1/folders/rename" && r.Method == http.MethodPost:
		s.handleRenameFolder(w, r)
	case r.URL.Path == "/v1/folders/delete" && r.Method == http.MethodPost:
		s.handleDeleteFolder(w, r)
	case r.URL.Path == "/v1/files/rename" && r.Method == http.MethodPost:
		s.handleRenameFile(w, r)
	case r.URL.Path == "/v1/files/move" && r.Method == http.MethodPost:
		s.handleMoveFile(w, r)
	case r.URL.Path == "/v1/upload" && r.Method == http.MethodPost:
		s.handleUpload(w, r)
	case strings.HasPrefix(r.URL.Path, "/v1/jobs/"):
		s.handleJob(w, r)
	case r.URL.Path == "/v1/link" && r.Method == http.MethodGet:
		s.handleLink(w, r)
	case r.URL.Path == "/v1/delete" && r.Method == http.MethodPost:
		s.handleDelete(w, r)
	case r.URL.Path == "/v1/hash" && (r.Method == http.MethodGet || r.Method == http.MethodPost):
		s.handleHash(w, r)
	case r.URL.Path == "/v1/settings" && r.Method == http.MethodPost:
		s.handleSettings(w, r)
	default:
		writeError(w, r, http.StatusNotFound, "接口不存在")
	}
}

func (s *service) handleStorage(w http.ResponseWriter, r *http.Request) {
	mount := sourceRoot()
	root := effectiveSourceRoot()
	disk, rootExists := sourceDisk(root)
	if _, err := os.Stat(root); err != nil {
		rootExists = false
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"source_root":       filepath.ToSlash(root),
		"mount_root":        filepath.ToSlash(mount),
		"source_subdir":     sourceSubdir(),
		"root_exists":       rootExists,
		"disk":              disk,
		"connector_version": connectorVersion,
		"rclone_version":    s.rcloneVersion,
		"connector_ready":   true,
		"rclone_ready":      s.rcloneReady,
		"watcher_ready":     localWatcherReady(root),
		"has_authorization": s.cloud.configured(),
	})
}

func (s *service) handleLocalBrowse(w http.ResponseWriter, r *http.Request) {
	result, err := browseLocal(r.URL.Query().Get("path"))
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *service) handleAuthorization(w http.ResponseWriter, r *http.Request) {
	var body struct {
		AccessToken  string  `json:"access_token"`
		RefreshToken string  `json:"refresh_token"`
		ClientID     string  `json:"client_id"`
		LimitRate    float64 `json:"limit_rate"`
		PageSize     int     `json:"page_size"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	body.AccessToken = strings.TrimSpace(body.AccessToken)
	body.RefreshToken = strings.TrimSpace(body.RefreshToken)
	if body.AccessToken == "" || body.RefreshToken == "" {
		writeError(w, r, http.StatusBadRequest, "access_token 和 refresh_token 必填")
		return
	}
	if body.LimitRate <= 0 {
		body.LimitRate = 1
	}
	if body.PageSize <= 0 {
		body.PageSize = 200
	}
	if body.PageSize > 1150 {
		body.PageSize = 1150
	}
	account, err := s.cloud.setCredentials(r.Context(), body.AccessToken, body.RefreshToken, body.ClientID, body.LimitRate, body.PageSize)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"configured": true,
		"account":    account,
		"custodian":  "storage",
	})
}

func (s *service) handleDeleteAuthorization(w http.ResponseWriter, r *http.Request) {
	s.cloud.deleteCredentials()
	if entries, err := os.ReadDir(s.uploads.uploadsDir); err == nil {
		for _, entry := range entries {
			if !entry.IsDir() {
				_ = os.Remove(filepath.Join(s.uploads.uploadsDir, entry.Name()))
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"configured": false, "account": nil})
}

func (s *service) handleAccount(w http.ResponseWriter, r *http.Request) {
	if !s.cloud.configured() {
		writeJSON(w, http.StatusOK, map[string]any{
			"configured": false,
			"connected":  false,
			"status":     "need_authorize",
			"detail":     "storage 尚未配置 115 授权",
			"account":    nil,
		})
		return
	}
	account, err := s.cloud.userInfo(r.Context())
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"configured": true,
		"connected":  true,
		"status":     "ready",
		"detail":     "",
		"account":    account,
	})
}

func (s *service) handleBrowse(w http.ResponseWriter, r *http.Request) {
	directory := r.URL.Query().Get("path")
	if directory == "" {
		directory = "/"
	}
	result, err := s.cloud.browse(r.Context(), directory)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *service) handleCloudList(w http.ResponseWriter, r *http.Request) {
	root := r.URL.Query().Get("path")
	if root == "" {
		root = "/"
	}
	maxDirectories := 10000
	if value := r.URL.Query().Get("max_directories"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 {
			writeError(w, r, http.StatusBadRequest, "max_directories 必须是非负整数")
			return
		}
		maxDirectories = parsed
	}
	result, err := s.cloud.cloudListWithProgress(r.Context(), root, maxDirectories, r.URL.Query().Get("progress_id"))
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *service) handleScan(w http.ResponseWriter, r *http.Request) {
	var body struct {
		ExcludeExtensions  []string `json:"exclude_extensions"`
		ExcludeDirKeywords []string `json:"exclude_dir_keywords"`
		IncludeExtensions  []string `json:"include_extensions"`
		SourceSubdir       string   `json:"source_subdir"`
		Incremental        bool     `json:"incremental"`
		ProgressID         string   `json:"progress_id"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	root := effectiveSourceRoot()
	if strings.TrimSpace(body.SourceSubdir) != "" {
		resolved, err := resolveSourceWithSubdir(body.SourceSubdir)
		if err != nil {
			writeUpstreamError(w, r, err)
			return
		}
		root = resolved
	}
	if body.Incremental {
		changed, deleted, fullRequired, truncated, watcherReady := scanSourceIncremental(
			r.Context(), root, body.ExcludeExtensions, body.ExcludeDirKeywords, body.IncludeExtensions, s.cloud,
		)
		if body.ProgressID != "" {
			livePaths := make([]cloudProgressItem, 0, len(changed)+len(deleted))
			for _, item := range changed {
				livePaths = append(livePaths, cloudProgressItem{Kind: "本地文件", Path: filepath.ToSlash(item.RelPath)})
			}
			for _, rel := range deleted {
				livePaths = append(livePaths, cloudProgressItem{Kind: "本地删除", Path: filepath.ToSlash(rel)})
			}
			s.cloud.setCloudListProgress(body.ProgressID, 0, len(changed), 0, true, livePaths)
		}
		if !fullRequired {
			disk, _ := sourceDisk(root)
			writeJSON(w, http.StatusOK, map[string]any{
				"files":         changed,
				"deleted":       deleted,
				"disk":          disk,
				"full":          false,
				"changed":       len(changed) > 0 || len(deleted) > 0,
				"watcher_ready": watcherReady,
				"truncated":     truncated,
			})
			return
		}
		files, directories, disk, truncated := scanSourceWithProgress(r.Context(), root, body.ExcludeExtensions, body.ExcludeDirKeywords, body.IncludeExtensions, s.cloud, body.ProgressID, nil)
		writeJSON(w, http.StatusOK, map[string]any{
			"files":         files,
			"directories":   directories,
			"deleted":       []string{},
			"disk":          disk,
			"full":          true,
			"changed":       true,
			"watcher_ready": watcherReady,
			"full_required": fullRequired,
			"truncated":     truncated,
		})
		return
	}
	files, directories, disk, truncated := scanSourceWithProgress(r.Context(), root, body.ExcludeExtensions, body.ExcludeDirKeywords, body.IncludeExtensions, s.cloud, body.ProgressID, nil)
	writeJSON(w, http.StatusOK, map[string]any{
		"files":         files,
		"directories":   directories,
		"deleted":       []string{},
		"disk":          disk,
		"full":          true,
		"changed":       true,
		"watcher_ready": localWatcherReady(root),
		"truncated":     truncated,
	})
}

func (s *service) handleWatch(w http.ResponseWriter, r *http.Request) {
	afterVersion, err := strconv.ParseInt(r.URL.Query().Get("after_version"), 10, 64)
	if err != nil || afterVersion < 0 {
		writeError(w, r, http.StatusBadRequest, "after_version 必须是非负整数")
		return
	}
	timeout := 25
	if rawTimeout := r.URL.Query().Get("timeout"); rawTimeout != "" {
		parsed, parseErr := strconv.Atoi(rawTimeout)
		if parseErr != nil || parsed < 1 || parsed > 60 {
			writeError(w, r, http.StatusBadRequest, "timeout 必须是 1..60 的整数")
			return
		}
		timeout = parsed
	}
	result := localWatch.watch(r.Context(), effectiveSourceRoot(), afterVersion, time.Duration(timeout)*time.Second)
	writeJSON(w, http.StatusOK, result)
}

func (s *service) handleDirectories(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Paths []string `json:"paths"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	if len(body.Paths) > 10000 {
		writeError(w, r, http.StatusBadRequest, "目录数量超过限制")
		return
	}
	paths := make([]string, 0, len(body.Paths))
	seen := make(map[string]bool)
	for _, raw := range body.Paths {
		cleaned, err := cleanMountPath(raw)
		if err != nil {
			writeUpstreamError(w, r, err)
			return
		}
		if seen[cleaned] {
			continue
		}
		seen[cleaned] = true
		paths = append(paths, cleaned)
	}
	sort.Slice(paths, func(i, j int) bool {
		leftDepth := strings.Count(paths[i], "/")
		rightDepth := strings.Count(paths[j], "/")
		if leftDepth != rightDepth {
			return leftDepth < rightDepth
		}
		return paths[i] < paths[j]
	})
	created := 0
	for _, directory := range paths {
		_, count, err := s.cloud.resolveDirCreate(r.Context(), directory)
		created += count
		if err != nil {
			writeUpstreamError(w, r, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"created": len(seen), "directories_created": created})
}

func (s *service) handleRenameFolder(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Path    string `json:"path"`
		NewName string `json:"new_name"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	result, err := s.cloud.renameFolder(r.Context(), body.Path, body.NewName)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *service) handleDeleteFolder(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Path string `json:"path"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	result, err := s.cloud.deleteEmptyFolder(r.Context(), body.Path)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *service) handleRenameFile(w http.ResponseWriter, r *http.Request) {
	s.handleFileRelocation(w, r, "重命名", s.cloud.renameFile)
}

func (s *service) handleMoveFile(w http.ResponseWriter, r *http.Request) {
	s.handleFileRelocation(w, r, "移动", s.cloud.moveFile)
}

func (s *service) handleFileRelocation(w http.ResponseWriter, r *http.Request, operation string, relocate func(context.Context, string, string) (map[string]any, error)) {
	var body struct {
		FileID     string `json:"file_id"`
		TargetPath string `json:"target_path"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	result, err := relocate(r.Context(), body.FileID, body.TargetPath)
	if err != nil {
		log.Printf("云端文件%s失败 file_id=%s target_path=%s: %v", operation, body.FileID, body.TargetPath, err)
		writeUpstreamError(w, r, err)
		return
	}
	log.Printf("云端文件%s成功 file_id=%s target_path=%s", operation, body.FileID, body.TargetPath)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "file": result})
}

func (s *service) handleUpload(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RelPath      string `json:"rel_path"`
		TargetPath   string `json:"target_path"`
		Stage        bool   `json:"stage"`
		PartSizeMB   int    `json:"part_size_mb"`
		SourceSubdir string `json:"source_subdir"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	relPath, err := cleanRelativePath(body.RelPath)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	targetPath, err := cleanMountPath(body.TargetPath)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	if targetPath == "/" {
		writeError(w, r, http.StatusBadRequest, "上传目标路径不能是根目录")
		return
	}
	root := effectiveSourceRoot()
	if strings.TrimSpace(body.SourceSubdir) != "" {
		resolved, resolveErr := resolveSourceWithSubdir(body.SourceSubdir)
		if resolveErr != nil {
			writeUpstreamError(w, r, resolveErr)
			return
		}
		root = resolved
	}
	source := filepath.Join(root, filepath.FromSlash(relPath))
	if !ensureWithinRoot(root, source) {
		writeError(w, r, http.StatusBadRequest, "上传源路径越界")
		return
	}
	info, statErr := os.Lstat(source)
	if statErr != nil || !info.Mode().IsRegular() {
		writeError(w, r, http.StatusBadRequest, "上传源不是常规文件")
		return
	}
	if body.PartSizeMB < 0 || body.PartSizeMB > 5120 {
		writeError(w, r, http.StatusBadRequest, "分片大小超出范围")
		return
	}
	job, err := s.uploads.start(relPath, targetPath, source, body.Stage, body.PartSizeMB)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job_id": job.ID, "size": info.Size()})
}

func (s *service) handleJob(w http.ResponseWriter, r *http.Request) {
	remainder := strings.TrimPrefix(r.URL.Path, "/v1/jobs/")
	parts := strings.Split(remainder, "/")
	if len(parts) == 0 || parts[0] == "" {
		writeError(w, r, http.StatusNotFound, "任务不存在")
		return
	}
	jobID := parts[0]
	if len(jobID) > 128 || strings.ContainsAny(jobID, " \t\r\n") {
		writeError(w, r, http.StatusBadRequest, "任务 ID 无效")
		return
	}
	switch {
	case len(parts) == 1 && r.Method == http.MethodGet:
		job := s.uploads.get(jobID)
		if job == nil {
			writeError(w, r, http.StatusNotFound, "任务不存在")
			return
		}
		writeJSON(w, http.StatusOK, s.uploads.snapshot(job))
	case len(parts) == 2 && parts[1] == "cancel" && r.Method == http.MethodPost:
		job := s.uploads.get(jobID)
		if job == nil {
			writeError(w, r, http.StatusNotFound, "任务不存在")
			return
		}
		cancelled := s.uploads.cancel(jobID)
		writeJSON(w, http.StatusOK, map[string]any{"cancelled": cancelled})
	default:
		writeError(w, r, http.StatusNotFound, "接口不存在")
	}
}

func (s *service) handleLink(w http.ResponseWriter, r *http.Request) {
	filePath := r.URL.Query().Get("path")
	if filePath == "" {
		writeError(w, r, http.StatusBadRequest, "缺少 path 参数")
		return
	}
	result, err := s.cloud.downloadLink(r.Context(), filePath)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *service) handleDelete(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Paths []string `json:"paths"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	if len(body.Paths) == 0 {
		writeJSON(w, http.StatusOK, map[string]any{"deleted": 0})
		return
	}
	if len(body.Paths) > 10000 {
		writeError(w, r, http.StatusBadRequest, "删除路径数量超过限制")
		return
	}
	count, err := s.cloud.deleteByPaths(r.Context(), body.Paths)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": count})
}

func (s *service) handleHash(w http.ResponseWriter, r *http.Request) {
	var body struct {
		RelPath      string `json:"rel_path"`
		SourceSubdir string `json:"source_subdir"`
	}
	if r.Method == http.MethodGet {
		body.RelPath = r.URL.Query().Get("rel_path")
		body.SourceSubdir = r.URL.Query().Get("source_subdir")
	} else if !decodeJSON(w, r, &body) {
		return
	}
	result, err := s.cloud.hashLocal(r.Context(), body.RelPath, body.SourceSubdir)
	if err != nil {
		writeUpstreamError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *service) handleSettings(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LimitRate    float64 `json:"limit_rate"`
		PageSize     int     `json:"page_size"`
		SourceSubdir string  `json:"source_subdir"`
	}
	if !decodeJSON(w, r, &body) {
		return
	}
	if body.LimitRate < 0 || body.LimitRate > 3600 {
		writeError(w, r, http.StatusBadRequest, "limit_rate 超出范围")
		return
	}
	if body.PageSize < 0 || body.PageSize > 1150 {
		writeError(w, r, http.StatusBadRequest, "page_size 超出范围")
		return
	}
	if strings.TrimSpace(body.SourceSubdir) != "" {
		if err := setSourceSubdir(body.SourceSubdir); err != nil {
			writeUpstreamError(w, r, err)
			return
		}
	}
	s.cloud.setSettings(body.LimitRate, body.PageSize)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "source_subdir": sourceSubdir()})
}

func writeUpstreamError(w http.ResponseWriter, r *http.Request, err error) {
	var upstreamErr *apiError
	if errors.As(err, &upstreamErr) {
		writeError(w, r, upstreamErr.status, upstreamErr.detail)
		return
	}
	var ossErr *ossServiceError
	if errors.As(err, &ossErr) {
		writeError(w, r, http.StatusBadGateway, truncateText(ossErr.Error(), 300))
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		writeError(w, r, http.StatusBadGateway, "请求已取消或超时")
		return
	}
	writeError(w, r, http.StatusBadGateway, "上游服务处理失败")
}

func writeError(w http.ResponseWriter, r *http.Request, status int, detail string) {
	if status != http.StatusBadRequest && status != http.StatusUnauthorized && status != http.StatusNotFound && status != http.StatusTooManyRequests && status != http.StatusBadGateway {
		if status >= 500 {
			status = http.StatusBadGateway
		} else {
			status = http.StatusBadRequest
		}
	}
	writeJSON(w, status, map[string]any{"detail": detail})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, destination any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxJSONBody))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		writeError(w, r, http.StatusBadRequest, "请求 JSON 格式或字段无效")
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeError(w, r, http.StatusBadRequest, "请求只能包含一个 JSON 对象")
		return false
	}
	return true
}
