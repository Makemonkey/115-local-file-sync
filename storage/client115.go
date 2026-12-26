package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	passportBaseURL = "https://passportapi.115.com"
	apiBaseURL      = "https://proapi.115.com"
	userAgent       = "Sync115-Storage/3.0"
)

// ---------- 错误模型 ----------

type apiError struct {
	status int
	code   string
	detail string
}

func (e *apiError) Error() string { return e.detail }

func errAuth(detail string) *apiError {
	if detail == "" {
		detail = "115 授权已失效，请重新扫码"
	}
	return &apiError{status: http.StatusUnauthorized, code: "upstream_auth_expired", detail: detail}
}

func errRateLimit(detail string) *apiError {
	if detail == "" {
		detail = "115 请求触发限流"
	}
	return &apiError{status: http.StatusTooManyRequests, code: "upstream_rate_limited", detail: detail}
}

func errUpstream(detail string) *apiError {
	if detail == "" {
		detail = "115 服务返回错误"
	}
	return &apiError{status: http.StatusBadGateway, code: "upstream_error", detail: detail}
}

func errBadRequest(detail string) *apiError {
	return &apiError{status: http.StatusBadRequest, code: "invalid_request", detail: detail}
}

// ---------- 灵活 JSON 类型 ----------

type flexString string

func (f *flexString) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		*f = ""
		return nil
	}
	if data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		*f = flexString(s)
		return nil
	}
	*f = flexString(string(data))
	return nil
}

func (f flexString) String() string { return string(f) }

type flexInt64 int64

func (f *flexInt64) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		*f = 0
		return nil
	}
	text := string(data)
	if data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		text = s
	}
	text = strings.TrimSpace(text)
	if text == "" {
		*f = 0
		return nil
	}
	if n, err := strconv.ParseInt(text, 10, 64); err == nil {
		*f = flexInt64(n)
		return nil
	}
	if v, err := strconv.ParseFloat(text, 64); err == nil {
		*f = flexInt64(int64(v))
		return nil
	}
	return nil
}

func (f flexInt64) Int64() int64 { return int64(f) }

// ---------- 凭据状态 ----------

type tokenState struct {
	ClientID     string  `json:"client_id,omitempty"`
	AccessToken  string  `json:"access_token"`
	RefreshToken string  `json:"refresh_token"`
	ExpiresAt    int64   `json:"expires_at"`
	Kicked       bool    `json:"kicked"`
	UpdatedAt    string  `json:"updated_at"`
	LimitRate    float64 `json:"limit_rate,omitempty"`
	PageSize     int     `json:"page_size,omitempty"`
}

type cloudClient struct {
	http *http.Client

	mu       sync.Mutex
	tokens   tokenState
	gen      int
	authPath string
	hasAuth  bool

	rateMu      sync.Mutex
	lastCall    time.Time
	minInterval time.Duration
	pageSize    int

	cacheMu   sync.Mutex
	listCache map[string]listCacheEntry

	hashMu    sync.Mutex
	hashPath  string
	hashCache map[string]hashCacheEntry

	pathMu     sync.Mutex
	mutationMu sync.Mutex

	progressMu sync.Mutex
	progresses map[string]*cloudListProgress
}

type cloudListProgress struct {
	Directories int                 `json:"directories"`
	Files       int                 `json:"files"`
	Pending     int                 `json:"pending"`
	Running     bool                `json:"running"`
	LivePaths   []cloudProgressItem `json:"live_paths"`
}

type cloudProgressItem struct {
	Kind string `json:"kind"`
	Path string `json:"path"`
}

type listCacheEntry struct {
	entries  []cloudFile
	expires  time.Time
	complete bool
}

type hashCacheEntry struct {
	Size  int64  `json:"size"`
	Mtime int64  `json:"mtime"`
	SHA1  string `json:"sha1"`
	PreID string `json:"preid"`
}

type cloudFile struct {
	Fid  string `json:"fid"`
	Pid  string `json:"pid"`
	Fc   string `json:"fc"`
	Fn   string `json:"fn"`
	Pc   string `json:"pc"`
	Upt  int64  `json:"upt"`
	UpPt int64  `json:"uppt"`
	Sha1 string `json:"sha1"`
	FS   int64  `json:"fs"`
	Ico  string `json:"ico"`
}

func (f cloudFile) IsDir() bool { return f.Fc == "0" }

func newCloudClient(dataDir string) *cloudClient {
	c := &cloudClient{
		http: &http.Client{
			Timeout: 120 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		authPath:    filepath.Join(dataDir, "auth.json"),
		hashPath:    filepath.Join(dataDir, "hash-cache.json"),
		minInterval: time.Second,
		pageSize:    200,
		listCache:   make(map[string]listCacheEntry),
		hashCache:   make(map[string]hashCacheEntry),
	}
	c.loadTokens()
	c.loadHashCache()
	return c
}

func (c *cloudClient) loadTokens() {
	data, err := os.ReadFile(c.authPath)
	if err != nil {
		return
	}
	var state tokenState
	if json.Unmarshal(data, &state) != nil {
		return
	}
	if state.RefreshToken == "" && state.AccessToken == "" {
		return
	}
	c.tokens = state
	c.hasAuth = true
	c.gen = 1
	if state.LimitRate > 0 {
		c.minInterval = time.Duration(state.LimitRate * float64(time.Second))
	}
	if state.PageSize > 0 {
		c.pageSize = state.PageSize
	}
}

func (c *cloudClient) persistLocked() error {
	if c.authPath == "" {
		return nil
	}
	payload, err := json.MarshalIndent(c.tokens, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(c.authPath)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp := c.authPath + ".tmp"
	if err := os.WriteFile(tmp, payload, 0600); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, c.authPath)
}

func formatNow() string {
	return time.Now().UTC().Format(time.RFC3339)
}

func (c *cloudClient) configured() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hasAuth && (c.tokens.RefreshToken != "" || c.tokens.AccessToken != "")
}

func (c *cloudClient) kicked() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tokens.Kicked
}

func (c *cloudClient) setSettings(limitRate float64, pageSize int) {
	c.mu.Lock()
	if limitRate > 0 {
		c.tokens.LimitRate = limitRate
		c.minInterval = time.Duration(limitRate * float64(time.Second))
	}
	if pageSize > 0 {
		if pageSize > 1150 {
			pageSize = 1150
		}
		c.tokens.PageSize = pageSize
		c.pageSize = pageSize
	}
	if c.hasAuth {
		_ = c.persistLocked()
	}
	c.mu.Unlock()
}

// setCredentials 先用提供的凭据验证可用性（必要时刷新并持久化轮换后的令牌），通过后再落盘。
func (c *cloudClient) setCredentials(ctx context.Context, accessToken, refreshToken, clientID string, limitRate float64, pageSize int) (map[string]any, error) {
	state := tokenState{
		ClientID:     strings.TrimSpace(clientID),
		AccessToken:  strings.TrimSpace(accessToken),
		RefreshToken: strings.TrimSpace(refreshToken),
		UpdatedAt:    formatNow(),
		LimitRate:    limitRate,
		PageSize:     pageSize,
	}
	probe := &cloudClient{
		http:        c.http,
		tokens:      state,
		hasAuth:     true,
		gen:         1,
		minInterval: 0,
		pageSize:    200,
		listCache:   make(map[string]listCacheEntry),
	}
	if probe.tokens.AccessToken == "" && probe.tokens.RefreshToken != "" {
		if err := probe.refreshLocked(ctx); err != nil {
			return nil, err
		}
	}
	account, err := probe.userInfo(ctx)
	if err != nil {
		if aerr, ok := err.(*apiError); ok && aerr.status == http.StatusUnauthorized && probe.tokens.RefreshToken != "" {
			if refreshErr := probe.refreshLocked(ctx); refreshErr == nil {
				account, err = probe.userInfo(ctx)
			} else {
				err = refreshErr
			}
		}
	}
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.tokens = probe.tokens
	c.tokens.Kicked = false
	c.tokens.UpdatedAt = formatNow()
	c.gen++
	if c.tokens.LimitRate > 0 {
		c.minInterval = time.Duration(c.tokens.LimitRate * float64(time.Second))
	}
	if c.tokens.PageSize > 0 {
		ps := c.tokens.PageSize
		if ps > 1150 {
			ps = 1150
		}
		c.pageSize = ps
	}
	c.hasAuth = true
	if err := c.persistLocked(); err != nil {
		c.mu.Unlock()
		return nil, errUpstream("保存 115 凭据失败")
	}
	c.mu.Unlock()
	c.clearListCache()
	return account, nil
}

func (c *cloudClient) deleteCredentials() {
	c.mu.Lock()
	c.tokens = tokenState{}
	c.hasAuth = false
	c.gen++
	_ = os.Remove(c.authPath)
	c.mu.Unlock()
	c.clearListCache()
}

// ---------- 限速 ----------

func (c *cloudClient) waitLimit(ctx context.Context) error {
	c.rateMu.Lock()
	interval := c.minInterval
	if interval <= 0 {
		c.rateMu.Unlock()
		return nil
	}
	wait := time.Until(c.lastCall.Add(interval))
	if wait < 0 {
		wait = 0
	}
	c.lastCall = time.Now().Add(wait)
	c.rateMu.Unlock()
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ---------- 响应解析 ----------

type envelope struct {
	State   json.RawMessage `json:"state"`
	Code    json.RawMessage `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
	Error   string          `json:"error"`
	Errno   int             `json:"errno"`
}

func rawScalar(raw json.RawMessage) string {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return ""
	}
	if text[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return strings.TrimSpace(s)
		}
	}
	return text
}

func stateTruthy(raw json.RawMessage) bool {
	text := strings.ToLower(rawScalar(raw))
	return text == "" || text == "true" || text == "1" || text == "1.0"
}

func looksAuthError(code, message string) bool {
	if code == "99" || strings.HasPrefix(code, "401") {
		return true
	}
	text := strings.ToLower(message)
	for _, keyword := range []string{
		"40140109", "40140110", "40140116", "access token", "refresh token",
		"token expired", "token invalid", "invalid token", "unauthorized",
		"授权", "登录", "登陆", "令牌",
	} {
		if strings.Contains(text, keyword) {
			return true
		}
	}
	return false
}

func looksRateLimit(code, message string) bool {
	if code == "406" || code == "770004" {
		return true
	}
	text := strings.ToLower(message)
	for _, keyword := range []string{
		"频繁", "限流", "访问上限", "访问次数", "请求过多", "too many", "rate limit", "frequency", "频率",
	} {
		if strings.Contains(text, keyword) {
			return true
		}
	}
	return false
}

func httpStatusError(status int, code, message string) *apiError {
	if status == http.StatusUnauthorized || looksAuthError(code, message) {
		return errAuth("115 授权已失效，请重新扫码")
	}
	if status == http.StatusTooManyRequests || status == http.StatusForbidden || status == http.StatusMethodNotAllowed || status == http.StatusTeapot || looksRateLimit(code, message) {
		return errRateLimit("115 请求触发限流")
	}
	detail := strings.TrimSpace(message)
	if detail == "" {
		detail = fmt.Sprintf("115 服务返回异常（HTTP %d）", status)
	}
	return errUpstream("115 接口返回错误：" + truncateText(detail, 200))
}

func truncateText(text string, limit int) string {
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	return string(runes[:limit])
}

func parseEnvelope(body []byte, status int) (*envelope, *apiError) {
	var env envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, httpStatusError(status, "", "115 响应不是有效 JSON")
	}
	code := rawScalar(env.Code)
	message := env.Message
	if message == "" {
		message = env.Error
	}
	if status < 200 || status >= 300 {
		return &env, httpStatusError(status, code, message)
	}
	success := stateTruthy(env.State) && (code == "" || code == "0") && env.Error == ""
	if !success {
		if looksAuthError(code, message) {
			return &env, errAuth("115 授权已失效，请重新扫码")
		}
		if looksRateLimit(code, message) {
			return &env, errRateLimit("115 请求触发限流")
		}
		detail := strings.TrimSpace(message)
		if detail == "" {
			detail = fmt.Sprintf("115 接口返回错误（%s）", code)
		}
		return &env, &apiError{status: http.StatusBadGateway, code: code, detail: "115 接口返回错误：" + truncateText(detail, 200)}
	}
	return &env, nil
}

// ---------- 令牌刷新 ----------

func (c *cloudClient) refreshLocked(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasAuth || c.tokens.RefreshToken == "" {
		c.tokens.Kicked = true
		_ = c.persistLocked()
		return errAuth("115 授权已失效，请重新扫码")
	}
	form := url.Values{"refresh_token": {c.tokens.RefreshToken}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, passportBaseURL+"/open/refreshToken", strings.NewReader(form.Encode()))
	if err != nil {
		return errUpstream("刷新 115 授权请求创建失败")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", userAgent)
	resp, err := c.http.Do(req)
	if err != nil {
		return errUpstream("无法连接 115 授权服务")
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil {
		return errUpstream("读取 115 授权服务响应失败")
	}
	env, perr := parseEnvelope(body, resp.StatusCode)
	if perr != nil {
		if perr.status == http.StatusUnauthorized {
			c.tokens.Kicked = true
			_ = c.persistLocked()
			c.gen++
			return errAuth("115 授权已失效，请重新扫码")
		}
		return perr
	}
	var data struct {
		AccessToken  flexString `json:"access_token"`
		RefreshToken flexString `json:"refresh_token"`
		ExpiresIn    flexInt64  `json:"expires_in"`
	}
	if len(env.Data) > 0 && json.Unmarshal(env.Data, &data) != nil {
		return errUpstream("115 刷新令牌响应格式异常")
	}
	if data.AccessToken.String() == "" {
		c.tokens.Kicked = true
		_ = c.persistLocked()
		c.gen++
		return errAuth("115 授权已失效，请重新扫码")
	}
	c.tokens.AccessToken = data.AccessToken.String()
	if data.RefreshToken.String() != "" {
		c.tokens.RefreshToken = data.RefreshToken.String()
	}
	if data.ExpiresIn.Int64() > 0 {
		c.tokens.ExpiresAt = time.Now().Unix() + data.ExpiresIn.Int64()
	}
	c.tokens.Kicked = false
	c.tokens.UpdatedAt = formatNow()
	c.gen++
	// 115 刷新令牌为一次性使用，必须立即持久化，避免进程重启后丢失轮换后的令牌
	if err := c.persistLocked(); err != nil {
		return errUpstream("保存刷新后的 115 令牌失败")
	}
	return nil
}

// refreshIfStale 仅当令牌代际未变化时才真正刷新，避免并发请求重复使用一次性 refresh token。
func (c *cloudClient) refreshIfStale(ctx context.Context, staleGen int) error {
	c.mu.Lock()
	if c.gen != staleGen {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	return c.refreshLocked(ctx)
}

// ---------- 通用请求 ----------

func (c *cloudClient) currentToken() (string, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tokens.AccessToken, c.gen
}

func (c *cloudClient) rawRequest(ctx context.Context, method, endpoint string, form url.Values, accessToken string) ([]byte, int, error) {
	for attempt := 0; attempt < 3; attempt++ {
		if err := c.waitLimit(ctx); err != nil {
			return nil, 0, err
		}
		var reader io.Reader
		if form != nil {
			reader = strings.NewReader(form.Encode())
		}
		req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
		if err != nil {
			return nil, 0, errUpstream("115 请求创建失败")
		}
		req.Header.Set("User-Agent", userAgent)
		if form != nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		if accessToken != "" {
			req.Header.Set("Authorization", "Bearer "+accessToken)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, 0, ctx.Err()
			}
			if method == http.MethodGet && attempt < 2 {
				if err := waitRetry(ctx, time.Duration(attempt+1)*time.Second); err != nil {
					return nil, 0, err
				}
				continue
			}
			return nil, 0, errUpstream("无法连接 115 服务")
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		resp.Body.Close()
		if readErr != nil {
			if method == http.MethodGet && attempt < 2 {
				if err := waitRetry(ctx, time.Duration(attempt+1)*time.Second); err != nil {
					return nil, 0, err
				}
				continue
			}
			return nil, resp.StatusCode, errUpstream("读取 115 响应失败")
		}
		if method == http.MethodGet && attempt < 2 && (resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout) {
			if err := waitRetry(ctx, time.Duration(attempt+1)*time.Second); err != nil {
				return nil, 0, err
			}
			continue
		}
		return body, resp.StatusCode, nil
	}
	return nil, 0, errUpstream("无法连接 115 服务")
}

func waitRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// authRequest 调用需要 access token 的开放接口，遇到授权错误自动刷新一次并重试。
func (c *cloudClient) authRequest(ctx context.Context, method, endpoint string, query url.Values, form url.Values, out any) error {
	if !c.configured() {
		return errAuth("storage 尚未配置 115 授权，请先扫码授权")
	}
	if query != nil {
		sep := "?"
		if strings.Contains(endpoint, "?") {
			sep = "&"
		}
		endpoint = endpoint + sep + query.Encode()
	}
	token, gen := c.currentToken()
	if token == "" {
		if err := c.refreshLocked(ctx); err != nil {
			return err
		}
		token, gen = c.currentToken()
	}
	body, status, err := c.rawRequest(ctx, method, endpoint, form, token)
	if err != nil {
		return err
	}
	env, perr := parseEnvelope(body, status)
	if perr != nil {
		if perr.status != http.StatusUnauthorized {
			return perr
		}
		if err := c.refreshIfStale(ctx, gen); err != nil {
			return err
		}
		token, _ = c.currentToken()
		if token == "" {
			return errAuth("115 授权已失效，请重新扫码")
		}
		body, status, err = c.rawRequest(ctx, method, endpoint, form, token)
		if err != nil {
			return err
		}
		env, perr = parseEnvelope(body, status)
		if perr != nil {
			return perr
		}
	}
	if out != nil && len(env.Data) > 0 && !bytes.Equal(bytes.TrimSpace(env.Data), []byte("null")) {
		if err := json.Unmarshal(env.Data, out); err != nil {
			return errUpstream("115 响应数据格式异常")
		}
	}
	return nil
}

// ---------- 账号接口 ----------

type userInfoResult struct {
	UserID   flexString `json:"user_id"`
	UserName string     `json:"user_name"`
	VIPInfo  struct {
		LevelName string     `json:"level_name"`
		VIPLevel  flexString `json:"vip_level"`
		Expire    flexInt64  `json:"expire"`
	} `json:"vip_info"`
	RtSpaceInfo map[string]json.RawMessage `json:"rt_space_info"`
}

func extractSpaceSize(raw json.RawMessage) int64 {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return 0
	}
	if raw[0] == '{' {
		var obj map[string]json.RawMessage
		if json.Unmarshal(raw, &obj) == nil {
			if value, ok := obj["size"]; ok {
				var n flexInt64
				if n.UnmarshalJSON(value) == nil {
					return n.Int64()
				}
			}
		}
		return 0
	}
	var n flexInt64
	_ = n.UnmarshalJSON(raw)
	return n.Int64()
}

func (c *cloudClient) userInfo(ctx context.Context) (map[string]any, error) {
	var info userInfoResult
	if err := c.authRequest(ctx, http.MethodGet, apiBaseURL+"/open/user/info", nil, nil, &info); err != nil {
		return nil, err
	}
	total := extractSpaceSize(info.RtSpaceInfo["all_total"])
	used := extractSpaceSize(info.RtSpaceInfo["all_use"])
	remain := extractSpaceSize(info.RtSpaceInfo["all_remain"])
	name := strings.TrimSpace(info.UserName)
	if name == "" {
		name = "115 用户"
	}
	return map[string]any{
		"user_id":    info.UserID.String(),
		"user_name":  name,
		"level_name": info.VIPInfo.LevelName,
		"vip_level":  info.VIPInfo.VIPLevel.String(),
		"expire":     info.VIPInfo.Expire.Int64(),
		"space": map[string]any{
			"total":  total,
			"used":   used,
			"remain": remain,
		},
	}, nil
}

// ---------- 文件接口 ----------

type filesPage struct {
	Count  int64       `json:"count"`
	Offset int64       `json:"offset"`
	Limit  flexInt64   `json:"limit"`
	Files  []cloudFile `json:"-"`
}

// listDirRaw 读取单个目录的一页条目，不缓存。
func (c *cloudClient) listDirPage(ctx context.Context, cid string, offset int64) ([]cloudFile, int64, error) {
	c.mu.Lock()
	pageSize := c.pageSize
	c.mu.Unlock()
	if pageSize <= 0 {
		pageSize = 200
	}
	if pageSize > 1150 {
		pageSize = 1150
	}
	query := url.Values{
		"cid":      {cid},
		"limit":    {strconv.Itoa(pageSize)},
		"offset":   {strconv.FormatInt(offset, 10)},
		"show_dir": {"1"},
		"o":        {"file_name"},
		"asc":      {"1"},
	}
	// 该接口把 count/limit/offset 放在顶层，data 为文件数组，这里先取原始数据再自行解析
	token, gen := c.currentToken()
	if token == "" {
		if err := c.refreshLocked(ctx); err != nil {
			return nil, 0, err
		}
		token, gen = c.currentToken()
	}
	endpoint := apiBaseURL + "/open/ufile/files?" + query.Encode()
	body, status, err := c.rawRequest(ctx, http.MethodGet, endpoint, nil, token)
	if err != nil {
		return nil, 0, err
	}
	env, perr := parseEnvelope(body, status)
	if perr != nil {
		if perr.status != http.StatusUnauthorized {
			return nil, 0, perr
		}
		if err := c.refreshIfStale(ctx, gen); err != nil {
			return nil, 0, err
		}
		token, _ = c.currentToken()
		if token == "" {
			return nil, 0, errAuth("115 授权已失效，请重新扫码")
		}
		body, status, err = c.rawRequest(ctx, http.MethodGet, endpoint, nil, token)
		if err != nil {
			return nil, 0, err
		}
		env, perr = parseEnvelope(body, status)
		if perr != nil {
			return nil, 0, perr
		}
	}
	var top struct {
		Count int64       `json:"count"`
		Data  []cloudFile `json:"data"`
	}
	if err := json.Unmarshal(body, &top); err != nil {
		return nil, 0, errUpstream("115 文件列表响应格式异常")
	}
	if len(env.Data) > 0 && len(top.Data) == 0 {
		var inner struct {
			Data  []cloudFile `json:"data"`
			Count int64       `json:"count"`
		}
		if json.Unmarshal(env.Data, &inner) == nil && len(inner.Data) > 0 {
			top.Data = inner.Data
			if top.Count == 0 {
				top.Count = inner.Count
			}
		}
	}
	return top.Data, top.Count, nil
}

// listDir 返回目录完整条目（带短时缓存，减少重复查询）。
func (c *cloudClient) listDir(ctx context.Context, cid string) ([]cloudFile, error) {
	c.cacheMu.Lock()
	if entry, ok := c.listCache[cid]; ok && entry.complete && time.Now().Before(entry.expires) {
		files := append([]cloudFile(nil), entry.entries...)
		c.cacheMu.Unlock()
		return files, nil
	}
	c.cacheMu.Unlock()
	all := make([]cloudFile, 0)
	seen := make(map[string]bool)
	var offset int64
	for page := 0; ; page++ {
		if page > 2000 {
			return nil, errUpstream("115 目录分页超过限制")
		}
		items, count, err := c.listDirPage(ctx, cid, offset)
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			if item.Fn == "" || item.Fn == "." || item.Fn == ".." || strings.ContainsAny(item.Fn, "/\\") {
				return nil, errUpstream("115 返回了无效文件名")
			}
			key := item.Fn
			if item.IsDir() {
				key = "d:" + item.Fn
			} else {
				key = "f:" + item.Fn
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			all = append(all, item)
		}
		offset += int64(len(items))
		if len(items) == 0 || offset >= count {
			break
		}
	}
	c.cacheMu.Lock()
	c.listCache[cid] = listCacheEntry{entries: append([]cloudFile(nil), all...), expires: time.Now().Add(45 * time.Second), complete: true}
	c.cacheMu.Unlock()
	return all, nil
}

func (c *cloudClient) clearListCache() {
	c.cacheMu.Lock()
	c.listCache = make(map[string]listCacheEntry)
	c.cacheMu.Unlock()
}

func (c *cloudClient) invalidateDir(cid string) {
	c.cacheMu.Lock()
	delete(c.listCache, cid)
	c.cacheMu.Unlock()
}

func (c *cloudClient) mkdir(ctx context.Context, pid, name string) (string, error) {
	var resp struct {
		FileName flexString `json:"file_name"`
		FileID   flexString `json:"file_id"`
	}
	form := url.Values{"pid": {pid}, "file_name": {name}}
	if err := c.authRequest(ctx, http.MethodPost, apiBaseURL+"/open/folder/add", nil, form, &resp); err != nil {
		return "", err
	}
	if resp.FileID.String() == "" {
		return "", errUpstream("创建 115 目录后未返回目录 ID")
	}
	c.invalidateDir(pid)
	return resp.FileID.String(), nil
}

type downEntry struct {
	FileName string `json:"file_name"`
	FileSize int64  `json:"file_size"`
	PickCode string `json:"pick_code"`
	Sha1     string `json:"sha1"`
	URL      struct {
		URL string `json:"url"`
	} `json:"url"`
}

func (c *cloudClient) downURL(ctx context.Context, pickCode string) (string, error) {
	var raw map[string]downEntry
	form := url.Values{"pick_code": {pickCode}}
	if err := c.authRequest(ctx, http.MethodPost, apiBaseURL+"/open/ufile/downurl", nil, form, &raw); err != nil {
		return "", err
	}
	for _, entry := range raw {
		if entry.URL.URL != "" {
			return entry.URL.URL, nil
		}
	}
	return "", errUpstream("115 未返回下载链接")
}

type deleteTarget struct {
	FID      string
	ParentID string
}

func (c *cloudClient) deleteFiles(ctx context.Context, targets []deleteTarget) error {
	groups := make(map[string][]string)
	for _, target := range targets {
		groups[target.ParentID] = append(groups[target.ParentID], target.FID)
	}
	parents := make([]string, 0, len(groups))
	for parent := range groups {
		parents = append(parents, parent)
	}
	sort.Strings(parents)
	for _, parent := range parents {
		ids := groups[parent]
		sort.Strings(ids)
		form := url.Values{"file_ids": {strings.Join(ids, ",")}, "parent_id": {parent}}
		if err := c.authRequest(ctx, http.MethodPost, apiBaseURL+"/open/ufile/delete", nil, form, nil); err != nil {
			return err
		}
		c.invalidateDir(parent)
	}
	return nil
}

// ---------- 上传接口 ----------

type callbackInfo struct {
	Callback    string `json:"callback"`
	CallbackVar string `json:"callback_var"`
}

type callbackList struct {
	Items []callbackInfo
}

func (c *callbackList) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		return nil
	}
	if data[0] == '[' {
		return json.Unmarshal(data, &c.Items)
	}
	var single callbackInfo
	if err := json.Unmarshal(data, &single); err != nil {
		return err
	}
	c.Items = []callbackInfo{single}
	return nil
}

type uploadInitResp struct {
	PickCode  flexString   `json:"pick_code"`
	Status    flexInt64    `json:"status"`
	SignKey   flexString   `json:"sign_key"`
	SignCheck flexString   `json:"sign_check"`
	FileID    flexString   `json:"file_id"`
	Target    flexString   `json:"target"`
	Bucket    flexString   `json:"bucket"`
	Object    flexString   `json:"object"`
	Callback  callbackList `json:"callback"`
}

func (r *uploadInitResp) callback() callbackInfo {
	if len(r.Callback.Items) > 0 {
		return r.Callback.Items[0]
	}
	return callbackInfo{}
}

func (c *cloudClient) uploadInit(ctx context.Context, fileName string, fileSize int64, targetCID, fileSHA1, preID, signKey, signVal string) (*uploadInitResp, error) {
	form := url.Values{
		"file_name": {fileName},
		"file_size": {strconv.FormatInt(fileSize, 10)},
		"target":    {"U_1_" + targetCID},
		"fileid":    {fileSHA1},
		"preid":     {preID},
	}
	if signKey != "" {
		form.Set("sign_key", signKey)
	}
	if signVal != "" {
		form.Set("sign_val", signVal)
	}
	var resp uploadInitResp
	if err := c.authRequest(ctx, http.MethodPost, apiBaseURL+"/open/upload/init", nil, form, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

type uploadTokenResp struct {
	Endpoint        string `json:"endpoint"`
	AccessKeyID     string `json:"AccessKeyId"`
	AccessKeySecret string `json:"AccessKeySecret"`
	SecurityToken   string `json:"SecurityToken"`
	Expiration      string `json:"expiration"`
}

func (c *cloudClient) uploadToken(ctx context.Context) (*uploadTokenResp, error) {
	var resp uploadTokenResp
	if err := c.authRequest(ctx, http.MethodGet, apiBaseURL+"/open/upload/get_token", nil, nil, &resp); err != nil {
		return nil, err
	}
	if resp.Endpoint == "" || resp.AccessKeyID == "" || resp.AccessKeySecret == "" || resp.SecurityToken == "" {
		return nil, errUpstream("115 上传凭据不完整")
	}
	return &resp, nil
}

// ---------- 哈希缓存 ----------

func (c *cloudClient) loadHashCache() {
	data, err := os.ReadFile(c.hashPath)
	if err != nil {
		return
	}
	var cache map[string]hashCacheEntry
	if json.Unmarshal(data, &cache) == nil && cache != nil {
		c.hashCache = cache
	}
}

func (c *cloudClient) saveHashCacheLocked() {
	payload, err := json.Marshal(c.hashCache)
	if err != nil {
		return
	}
	tmp := c.hashPath + ".tmp"
	if os.WriteFile(tmp, payload, 0600) == nil {
		_ = os.Rename(tmp, c.hashPath)
	}
}

func (c *cloudClient) cachedHash(relPath string, size, mtime int64) (string, string) {
	c.hashMu.Lock()
	defer c.hashMu.Unlock()
	entry, ok := c.hashCache[relPath]
	if !ok || entry.Size != size || entry.Mtime != mtime {
		return "", ""
	}
	return entry.SHA1, entry.PreID
}

func (c *cloudClient) rememberHash(relPath string, size, mtime int64, sha1, preid string) {
	c.hashMu.Lock()
	defer c.hashMu.Unlock()
	if len(c.hashCache) > 500000 {
		return
	}
	c.hashCache[relPath] = hashCacheEntry{Size: size, Mtime: mtime, SHA1: sha1, PreID: preid}
	c.saveHashCacheLocked()
}
