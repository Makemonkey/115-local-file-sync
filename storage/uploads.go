package main

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	phasePending   = "pending"
	phaseStaging   = "staging"
	phaseHashing   = "hashing"
	phaseUploading = "uploading"
	phaseDone      = "done"
	phaseFailed    = "failed"
	phaseCancelled = "cancelled"
)

var errRestartUpload = errors.New("restart upload")

type uploadResumeState struct {
	Key         string         `json:"key"`
	SHA1        string         `json:"sha1"`
	FileName    string         `json:"file_name"`
	TargetCID   string         `json:"target_cid"`
	Size        int64          `json:"size"`
	Bucket      string         `json:"bucket"`
	Object      string         `json:"object"`
	UploadID    string         `json:"upload_id"`
	Callback    string         `json:"callback"`
	CallbackVar string         `json:"callback_var"`
	Parts       map[int]string `json:"parts"`
	UpdatedAt   string         `json:"updated_at"`
}

type uploadJob struct {
	ID         string    `json:"id"`
	RelPath    string    `json:"rel_path"`
	TargetPath string    `json:"target_path"`
	SourcePath string    `json:"-"`
	Size       int64     `json:"size"`
	Phase      string    `json:"phase"`
	Bytes      int64     `json:"bytes"`
	Finished   bool      `json:"finished"`
	Success    bool      `json:"success"`
	Rapid      bool      `json:"rapid"`
	Resumed    bool      `json:"resumed"`
	Error      string    `json:"error"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	cancel     context.CancelFunc
}

type uploadManager struct {
	cloud        *cloudClient
	oss          *ossContext
	uploadsDir   string
	stagingDir   string
	rcloneBinary string
	rcloneConfig string

	mu   sync.Mutex
	seq  uint64
	jobs map[string]*uploadJob
}

func newUploadManager(cloud *cloudClient, dataDir, stagingDir, rcloneBinary string) *uploadManager {
	uploadsDir := filepath.Join(dataDir, "uploads")
	_ = os.MkdirAll(uploadsDir, 0700)
	rcloneConfig := filepath.Join(dataDir, "rclone.conf")
	if _, err := os.Stat(rcloneConfig); err != nil {
		_ = os.WriteFile(rcloneConfig, []byte("# 仅用于本地暂存传输，不保存 115 凭据\n"), 0600)
	}
	if stagingDir == "" {
		stagingDir = filepath.Join(os.TempDir(), "sync115-staging")
	}
	_ = os.MkdirAll(stagingDir, 0755)
	return &uploadManager{
		cloud:        cloud,
		oss:          newOSSContext(),
		uploadsDir:   uploadsDir,
		stagingDir:   stagingDir,
		rcloneBinary: rcloneBinary,
		rcloneConfig: rcloneConfig,
		jobs:         make(map[string]*uploadJob),
	}
}

func (m *uploadManager) start(relPath, targetPath, sourcePath string, stage bool, partSizeMB int) (*uploadJob, error) {
	m.mu.Lock()
	m.seq++
	id := fmt.Sprintf("u%d-%d", time.Now().UnixNano(), m.seq)
	ctx, cancel := context.WithCancel(context.Background())
	job := &uploadJob{
		ID:         id,
		RelPath:    relPath,
		TargetPath: targetPath,
		SourcePath: sourcePath,
		Phase:      phasePending,
		StartedAt:  time.Now(),
		cancel:     cancel,
	}
	m.jobs[id] = job
	if len(m.jobs) > 1000 {
		for key, item := range m.jobs {
			if item.Finished && len(m.jobs) > 500 {
				delete(m.jobs, key)
			}
		}
	}
	m.mu.Unlock()
	go m.execute(job, ctx, stage, partSizeMB)
	return job, nil
}

func (m *uploadManager) snapshot(job *uploadJob) map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := map[string]any{
		"finished": job.Finished,
		"success":  job.Success,
		"error":    job.Error,
		"bytes":    job.Bytes,
		"size":     job.Size,
		"phase":    job.Phase,
		"rapid":    job.Rapid,
		"resumed":  job.Resumed,
	}
	if !job.StartedAt.IsZero() {
		end := job.FinishedAt
		if end.IsZero() {
			end = time.Now()
		}
		result["duration"] = end.Sub(job.StartedAt).Seconds()
	}
	return result
}

func (m *uploadManager) get(id string) *uploadJob {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.jobs[id]
}

func (m *uploadManager) cancel(id string) bool {
	m.mu.Lock()
	job := m.jobs[id]
	if job != nil && !job.Finished && job.cancel != nil {
		cancel := job.cancel
		m.mu.Unlock()
		cancel()
		return true
	}
	m.mu.Unlock()
	return false
}

func (m *uploadManager) cancelAll() {
	m.mu.Lock()
	cancels := make([]context.CancelFunc, 0)
	for _, job := range m.jobs {
		if !job.Finished && job.cancel != nil {
			cancels = append(cancels, job.cancel)
		}
	}
	m.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

func (m *uploadManager) setPhase(job *uploadJob, phase string) {
	m.mu.Lock()
	job.Phase = phase
	m.mu.Unlock()
}

func (m *uploadManager) setSize(job *uploadJob, size int64) {
	m.mu.Lock()
	job.Size = size
	m.mu.Unlock()
}

func (m *uploadManager) setBytes(job *uploadJob, bytes int64) {
	m.mu.Lock()
	if bytes > job.Bytes {
		job.Bytes = bytes
	}
	m.mu.Unlock()
}

func (m *uploadManager) markRapid(job *uploadJob) {
	m.mu.Lock()
	job.Rapid = true
	m.mu.Unlock()
}

func (m *uploadManager) markResumed(job *uploadJob) {
	m.mu.Lock()
	job.Resumed = true
	m.mu.Unlock()
}

func sanitizeUploadError(err error) string {
	if err == nil {
		return ""
	}
	var apiErr *apiError
	if errors.As(err, &apiErr) {
		return truncateText(apiErr.detail, 500)
	}
	var ossErr *ossServiceError
	if errors.As(err, &ossErr) {
		return truncateText(ossErr.Error(), 500)
	}
	return truncateText(err.Error(), 500)
}

func (m *uploadManager) execute(job *uploadJob, ctx context.Context, stage bool, partSizeMB int) {
	var err error
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("上传任务异常：%v", recovered)
		}
		m.mu.Lock()
		job.Finished = true
		job.FinishedAt = time.Now()
		if err == nil {
			job.Success = true
			job.Phase = phaseDone
			job.Bytes = job.Size
			job.Error = ""
		} else if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
			job.Success = false
			job.Phase = phaseCancelled
			job.Error = "已取消，已保留断点信息，下次运行会继续"
		} else {
			job.Success = false
			job.Phase = phaseFailed
			job.Error = sanitizeUploadError(err)
		}
		m.mu.Unlock()
	}()
	err = m.runUpload(job, ctx, stage, partSizeMB)
}

func (m *uploadManager) runUpload(job *uploadJob, ctx context.Context, stage bool, partSizeMB int) error {
	info, err := os.Lstat(job.SourcePath)
	if err != nil {
		return errBadRequest("上传源不存在或不可访问")
	}
	if !info.Mode().IsRegular() {
		return errBadRequest("上传源不是常规文件")
	}
	size := info.Size()
	mtime := info.ModTime().Unix()
	m.setSize(job, size)

	uploadPath := job.SourcePath
	if stage {
		m.setPhase(job, phaseStaging)
		staged := filepath.Join(m.stagingDir, job.ID, filepath.Base(uploadPath))
		if err := m.stageWithRclone(ctx, uploadPath, staged, job); err != nil {
			_ = os.RemoveAll(filepath.Join(m.stagingDir, job.ID))
			return err
		}
		defer os.RemoveAll(filepath.Join(m.stagingDir, job.ID))
		uploadPath = staged
	}

	target, err := cleanMountPath(job.TargetPath)
	if err != nil {
		return err
	}
	name := path.Base(target)
	parentPath := path.Dir(target)
	if name == "/" || name == "." || name == "" {
		return errBadRequest("目标路径缺少文件名")
	}

	m.setPhase(job, phaseHashing)
	sha1Value, preID := m.cloud.cachedHash(job.RelPath, size, mtime)
	if sha1Value == "" || preID == "" {
		sha1Value, preID, err = computeFileHashes(ctx, uploadPath, size)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return context.Canceled
			}
			return errUpstream("计算本地文件哈希失败")
		}
		m.cloud.rememberHash(job.RelPath, size, mtime, sha1Value, preID)
	}
	if ctx.Err() != nil {
		return context.Canceled
	}

	parentCID, err := m.cloud.ensureDirPath(ctx, parentPath)
	if err != nil {
		return err
	}

	m.setPhase(job, phaseUploading)
	initResp, err := m.cloud.uploadInit(ctx, name, size, parentCID, sha1Value, preID, "", "")
	if err != nil {
		return err
	}
	if initResp.Status.Int64() == 2 {
		m.markRapid(job)
		return nil
	}
	if initResp.Status.Int64() == 6 || initResp.Status.Int64() == 7 || initResp.Status.Int64() == 8 {
		start, end, parseErr := parseSignCheck(initResp.SignCheck.String())
		if parseErr != nil {
			return parseErr
		}
		signValue, hashErr := computeRangeSHA1(uploadPath, start, end)
		if hashErr != nil {
			return errUpstream("计算上传校验哈希失败")
		}
		initResp, err = m.cloud.uploadInit(ctx, name, size, parentCID, sha1Value, preID, initResp.SignKey.String(), signValue)
		if err != nil {
			return err
		}
		if initResp.Status.Int64() == 2 {
			m.markRapid(job)
			return nil
		}
	}

	basePartSize := int64(20 * 1024 * 1024)
	if partSizeMB > 0 {
		basePartSize = int64(partSizeMB) * 1024 * 1024
	}
	if basePartSize < 1024*1024 {
		basePartSize = 1024 * 1024
	}
	if size <= basePartSize {
		return m.singleUpload(ctx, job, initResp, uploadPath, size)
	}
	chunkSize := calPartSize(size, basePartSize)
	stateKey := uploadStateKey(name, parentCID, size, sha1Value)
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		lastErr = m.multipartUpload(ctx, job, initResp, uploadPath, size, sha1Value, name, parentCID, chunkSize, stateKey)
		if errors.Is(lastErr, errRestartUpload) {
			_ = os.Remove(m.statePath(stateKey))
			m.mu.Lock()
			job.Resumed = false
			job.Bytes = 0
			m.mu.Unlock()
			continue
		}
		return lastErr
	}
	return lastErr
}

func parseSignCheck(value string) (int64, int64, error) {
	parts := strings.Split(strings.TrimSpace(value), "-")
	if len(parts) != 2 {
		return 0, 0, errUpstream("115 返回的上传校验范围无效")
	}
	start, err1 := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	end, err2 := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	if err1 != nil || err2 != nil || start < 0 || end < start {
		return 0, 0, errUpstream("115 返回的上传校验范围无效")
	}
	return start, end, nil
}

func calPartSize(fileSize, partSize int64) int64 {
	if fileSize > 1<<40 {
		return 5 << 30
	}
	if fileSize > 768<<30 {
		return 109951163
	}
	if fileSize > 512<<30 {
		return 82463373
	}
	if fileSize > 384<<30 {
		return 54975582
	}
	if fileSize > 256<<30 {
		return 41231687
	}
	if fileSize > 128<<30 {
		return 27487791
	}
	return partSize
}

func uploadStateKey(name, targetCID string, size int64, sha1Value string) string {
	sum := sha1.Sum([]byte(name + "|" + targetCID + "|" + strconv.FormatInt(size, 10) + "|" + sha1Value))
	return hex.EncodeToString(sum[:16])
}

func (m *uploadManager) statePath(key string) string {
	return filepath.Join(m.uploadsDir, key+".json")
}

func (m *uploadManager) loadState(key string) *uploadResumeState {
	data, err := os.ReadFile(m.statePath(key))
	if err != nil {
		return nil
	}
	var state uploadResumeState
	if json.Unmarshal(data, &state) != nil {
		return nil
	}
	if state.UploadID == "" || state.Object == "" || state.Bucket == "" {
		return nil
	}
	if state.Parts == nil {
		state.Parts = make(map[int]string)
	}
	return &state
}

func (m *uploadManager) saveState(state *uploadResumeState) error {
	state.UpdatedAt = formatNow()
	if state.Parts == nil {
		state.Parts = make(map[int]string)
	}
	payload, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	target := m.statePath(state.Key)
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, payload, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, target)
}

type progressReader struct {
	reader io.Reader
	ctx    context.Context
	job    *uploadJob
	mgr    *uploadManager
	base   int64
	read   int64
}

func (p *progressReader) Read(buffer []byte) (int, error) {
	if p.ctx.Err() != nil {
		return 0, p.ctx.Err()
	}
	n, err := p.reader.Read(buffer)
	if n > 0 {
		p.read += int64(n)
		p.mgr.setBytes(p.job, p.base+p.read)
	}
	return n, err
}

func (m *uploadManager) freshToken(ctx context.Context) (*uploadTokenResp, error) {
	token, err := m.cloud.uploadToken(ctx)
	if err != nil {
		return nil, err
	}
	if token.Endpoint == "" {
		return nil, errUpstream("115 上传地址为空")
	}
	return token, nil
}

func (m *uploadManager) withTokenRetry(ctx context.Context, cred **uploadTokenResp, action func(cred *uploadTokenResp) error) error {
	err := action(*cred)
	if err != nil && isOSSTokenExpired(err) {
		token, tokenErr := m.freshToken(ctx)
		if tokenErr != nil {
			return tokenErr
		}
		*cred = token
		err = action(*cred)
	}
	return err
}

func (m *uploadManager) singleUpload(ctx context.Context, job *uploadJob, initResp *uploadInitResp, filePath string, size int64) error {
	if initResp.Bucket.String() == "" || initResp.Object.String() == "" {
		return errUpstream("115 上传初始化响应缺少存储信息")
	}
	cred, err := m.freshToken(ctx)
	if err != nil {
		return err
	}
	callback := initResp.callback()
	return m.withTokenRetry(ctx, &cred, func(token *uploadTokenResp) error {
		file, openErr := os.Open(filePath)
		if openErr != nil {
			return errUpstream("无法读取上传源文件")
		}
		defer file.Close()
		reader := &progressReader{reader: io.LimitReader(file, size), ctx: ctx, job: job, mgr: m}
		err := m.oss.putObject(ctx, token, initResp.Bucket.String(), initResp.Object.String(), reader, size, callback)
		if err != nil && errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		return err
	})
}

func (m *uploadManager) multipartUpload(
	ctx context.Context,
	job *uploadJob,
	initResp *uploadInitResp,
	filePath string,
	size int64,
	sha1Value, name, parentCID string,
	chunkSize int64,
	stateKey string,
) error {
	if initResp.Bucket.String() == "" || initResp.Object.String() == "" {
		return errUpstream("115 上传初始化响应缺少存储信息")
	}
	cred, err := m.freshToken(ctx)
	if err != nil {
		return err
	}
	callback := initResp.callback()
	state := m.loadState(stateKey)
	if state != nil && (state.SHA1 != sha1Value || state.Size != size || state.FileName != name || state.TargetCID != parentCID) {
		state = nil
	}
	if state != nil && len(state.Parts) > 0 {
		m.markResumed(job)
	} else {
		uploadID, initErr := m.oss.initiateMultipart(ctx, cred, initResp.Bucket.String(), initResp.Object.String())
		if initErr != nil {
			return initErr
		}
		state = &uploadResumeState{
			Key:         stateKey,
			SHA1:        sha1Value,
			FileName:    name,
			TargetCID:   parentCID,
			Size:        size,
			Bucket:      initResp.Bucket.String(),
			Object:      initResp.Object.String(),
			UploadID:    uploadID,
			Callback:    callback.Callback,
			CallbackVar: callback.CallbackVar,
			Parts:       make(map[int]string),
		}
		if saveErr := m.saveState(state); saveErr != nil {
			return errUpstream("保存断点状态失败")
		}
	}
	state.Callback = callback.Callback
	state.CallbackVar = callback.CallbackVar

	partCount := int((size + chunkSize - 1) / chunkSize)
	completedBytes := int64(0)
	for partNumber := 1; partNumber <= partCount; partNumber++ {
		partStart := int64(partNumber-1) * chunkSize
		partSize := chunkSize
		if partNumber == partCount {
			partSize = size - partStart
		}
		if _, done := state.Parts[partNumber]; done {
			completedBytes += partSize
			m.setBytes(job, completedBytes)
			continue
		}
		var partErr error
		for attempt := 0; attempt < 3; attempt++ {
			if ctx.Err() != nil {
				return context.Canceled
			}
			if attempt > 0 {
				if err := m.sleep(ctx, time.Duration(attempt)*time.Second); err != nil {
					return err
				}
				if isOSSTokenExpired(partErr) {
					token, tokenErr := m.freshToken(ctx)
					if tokenErr != nil {
						return tokenErr
					}
					cred = token
				}
			}
			partErr = m.uploadOnePart(ctx, job, &cred, state, filePath, partNumber, partStart, partSize, completedBytes)
			if partErr == nil {
				break
			}
			if errors.Is(partErr, context.Canceled) {
				return context.Canceled
			}
		}
		if partErr != nil {
			if isNoSuchUpload(partErr) {
				return errRestartUpload
			}
			return partErr
		}
		completedBytes += partSize
		m.setBytes(job, completedBytes)
	}

	parts := make([]ossPart, 0, partCount)
	for partNumber := 1; partNumber <= partCount; partNumber++ {
		etag, ok := state.Parts[partNumber]
		if !ok {
			return errUpstream("分片上传状态不完整")
		}
		parts = append(parts, ossPart{PartNumber: partNumber, ETag: etag})
	}
	callback = callbackInfo{Callback: state.Callback, CallbackVar: state.CallbackVar}
	var completeErr error
	for attempt := 0; attempt < 2; attempt++ {
		completeErr = m.oss.completeMultipart(ctx, cred, state.Bucket, state.Object, state.UploadID, parts, callback)
		if completeErr == nil {
			break
		}
		if errors.Is(completeErr, context.Canceled) || ctx.Err() != nil {
			return context.Canceled
		}
		if isNoSuchUpload(completeErr) {
			return errRestartUpload
		}
		if isOSSTokenExpired(completeErr) {
			token, tokenErr := m.freshToken(ctx)
			if tokenErr != nil {
				return tokenErr
			}
			cred = token
			continue
		}
		return completeErr
	}
	if completeErr != nil {
		return completeErr
	}
	_ = os.Remove(m.statePath(stateKey))
	return nil
}

func (m *uploadManager) uploadOnePart(ctx context.Context, job *uploadJob, cred **uploadTokenResp, state *uploadResumeState, filePath string, partNumber int, partStart, partSize, completedBytes int64) error {
	file, err := os.Open(filePath)
	if err != nil {
		return errUpstream("无法读取上传源文件")
	}
	defer file.Close()
	if _, err := file.Seek(partStart, io.SeekStart); err != nil {
		return errUpstream("无法定位分片读取位置")
	}
	return m.withTokenRetry(ctx, cred, func(token *uploadTokenResp) error {
		if _, seekErr := file.Seek(partStart, io.SeekStart); seekErr != nil {
			return errUpstream("无法定位分片读取位置")
		}
		reader := &progressReader{reader: io.LimitReader(file, partSize), ctx: ctx, job: job, mgr: m, base: completedBytes}
		etag, partErr := m.oss.uploadPart(ctx, token, state.Bucket, state.Object, state.UploadID, partNumber, reader, partSize)
		if partErr != nil {
			return partErr
		}
		m.mu.Lock()
		state.Parts[partNumber] = etag
		m.mu.Unlock()
		if saveErr := m.saveState(state); saveErr != nil {
			return errUpstream("保存断点状态失败")
		}
		return nil
	})
}

func (m *uploadManager) sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Canceled
	case <-timer.C:
		return nil
	}
}

func (m *uploadManager) stageWithRclone(ctx context.Context, source, destination string, job *uploadJob) error {
	if m.rcloneBinary == "" {
		return errUpstream("rclone 不可用，无法执行暂存复制")
	}
	if err := os.MkdirAll(filepath.Dir(destination), 0755); err != nil {
		return errUpstream("创建暂存目录失败")
	}
	cmd := exec.CommandContext(ctx, m.rcloneBinary, "copyto", "--config", m.rcloneConfig, "--stats", "0", "--log-level", "ERROR", source, destination)
	output := &limitedBuffer{limit: 2048}
	cmd.Stdout = output
	cmd.Stderr = output
	if err := cmd.Start(); err != nil {
		return errUpstream("启动 rclone 暂存复制失败")
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-done
			return context.Canceled
		case <-ticker.C:
			if info, err := os.Stat(destination); err == nil && info.Size() > 0 {
				m.setBytes(job, info.Size())
			}
		case err := <-done:
			if err != nil {
				if ctx.Err() != nil {
					return context.Canceled
				}
				detail := strings.TrimSpace(output.String())
				if detail == "" {
					detail = "rclone 暂存复制失败"
				}
				return errUpstream("rclone 暂存复制失败：" + truncateText(detail, 200))
			}
			if info, statErr := os.Stat(destination); statErr == nil {
				m.setBytes(job, info.Size())
			}
			return nil
		}
	}
}

type limitedBuffer struct {
	mu    sync.Mutex
	data  []byte
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	remaining := b.limit - len(b.data)
	if remaining > 0 {
		if len(p) > remaining {
			b.data = append(b.data, p[:remaining]...)
		} else {
			b.data = append(b.data, p...)
		}
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.data)
}
