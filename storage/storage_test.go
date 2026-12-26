package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type recordedForm struct {
	Path   string
	Method string
	Form   url.Values
}

func newTestCloud(t *testing.T, directories map[string][]cloudFile) (*cloudClient, *[]recordedForm) {
	t.Helper()
	client := newCloudClient(t.TempDir())
	client.hasAuth = true
	client.tokens.AccessToken = "test-token"
	client.gen = 1
	client.minInterval = 0
	records := make([]recordedForm, 0)
	client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		var payload any
		switch request.URL.Path {
		case "/open/ufile/files":
			cid := request.URL.Query().Get("cid")
			entries, ok := directories[cid]
			if !ok {
				return nil, fmt.Errorf("测试目录不存在：%s", cid)
			}
			if entries == nil {
				entries = []cloudFile{}
			}
			payload = map[string]any{"state": true, "code": 0, "count": len(entries), "data": entries}
		case "/open/ufile/update", "/open/ufile/move":
			if err := request.ParseForm(); err != nil {
				return nil, err
			}
			records = append(records, recordedForm{Path: request.URL.Path, Method: request.Method, Form: request.PostForm})
			payload = map[string]any{"state": true, "code": 0, "data": map[string]any{}}
		default:
			return nil, fmt.Errorf("非预期上游请求：%s", request.URL.Path)
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(string(body))),
			Request:    request,
		}, nil
	})
	return client, &records
}

func testDirectories() map[string][]cloudFile {
	return map[string][]cloudFile{
		"0": {
			{Fid: "100", Pid: "0", Fc: "0", Fn: "one"},
			{Fid: "200", Pid: "0", Fc: "0", Fn: "two"},
		},
		"100": {
			{Fid: "300", Pid: "100", Fc: "1", Fn: "old.txt", FS: 5, Sha1: "ABC123"},
		},
		"200": {},
	}
}

func TestRenameFileByIDAcrossDirectories(t *testing.T) {
	client, records := newTestCloud(t, testDirectories())
	result, err := client.renameFile(context.Background(), "300", "/two/new.txt")
	if err != nil {
		t.Fatalf("重命名失败：%v", err)
	}
	if result["path"] != "/two/new.txt" || result["file_id"] != "300" || result["changed"] != true {
		t.Fatalf("重命名响应不正确：%#v", result)
	}
	if len(*records) != 2 {
		t.Fatalf("预期更新名称并移动，实际请求：%#v", *records)
	}
	if (*records)[0].Path != "/open/ufile/update" || (*records)[0].Form.Get("file_id") != "300" || (*records)[0].Form.Get("file_name") != "new.txt" {
		t.Fatalf("重命名请求不正确：%#v", (*records)[0])
	}
	if (*records)[1].Path != "/open/ufile/move" || (*records)[1].Form.Get("file_ids") != "300" || (*records)[1].Form.Get("to_cid") != "200" {
		t.Fatalf("移动请求不正确：%#v", (*records)[1])
	}
}

func TestMoveFileByID(t *testing.T) {
	client, records := newTestCloud(t, testDirectories())
	result, err := client.moveFile(context.Background(), "300", "/two/old.txt")
	if err != nil {
		t.Fatalf("移动失败：%v", err)
	}
	if result["path"] != "/two/old.txt" || result["changed"] != true {
		t.Fatalf("移动响应不正确：%#v", result)
	}
	if len(*records) != 1 || (*records)[0].Path != "/open/ufile/move" {
		t.Fatalf("移动不应重命名，实际请求：%#v", *records)
	}
}

func TestRenameDirectoryByID(t *testing.T) {
	client, records := newTestCloud(t, testDirectories())
	result, err := client.renameFile(context.Background(), "100", "/one/renamed")
	if err != nil {
		t.Fatalf("目录同级重命名失败：%v", err)
	}
	if result["path"] != "/one/renamed" || result["is_dir"] != true || result["file_id"] != "100" {
		t.Fatalf("目录重命名响应不正确：%#v", result)
	}
	if len(*records) != 1 || (*records)[0].Path != "/open/ufile/update" {
		t.Fatalf("目录同级重命名只需更新名称：%#v", *records)
	}
}

func TestRenameDirectoryOnlyWithinSameParent(t *testing.T) {
	client, records := newTestCloud(t, testDirectories())
	_, err := client.renameFile(context.Background(), "100", "/two/renamed")
	if err == nil || err.Error() != "目录仅支持同级重命名" {
		t.Fatalf("预期拒绝跨目录重命名，实际错误：%v", err)
	}
	if len(*records) != 0 {
		t.Fatalf("拒绝请求不应调用上游：%#v", *records)
	}
}

func TestMoveRejectsDirectory(t *testing.T) {
	client, records := newTestCloud(t, testDirectories())
	_, err := client.moveFile(context.Background(), "100", "/two/one")
	if err == nil || err.Error() != "移动接口仅支持文件，目录只能同级重命名" {
		t.Fatalf("预期拒绝移动目录，实际错误：%v", err)
	}
	if len(*records) != 0 {
		t.Fatalf("拒绝请求不应调用上游：%#v", *records)
	}
}

func TestRenameRejectsTargetConflict(t *testing.T) {
	directories := testDirectories()
	directories["200"] = []cloudFile{{Fid: "301", Pid: "200", Fc: "1", Fn: "new.txt"}}
	client, records := newTestCloud(t, directories)
	_, err := client.renameFile(context.Background(), "300", "/two/new.txt")
	if err == nil || !strings.Contains(err.Error(), "已存在同名") {
		t.Fatalf("预期同名冲突，实际错误：%v", err)
	}
	if len(*records) != 0 {
		t.Fatalf("冲突请求不应调用上游：%#v", *records)
	}
}

func TestRenameMissingFileAndParent(t *testing.T) {
	client, records := newTestCloud(t, testDirectories())
	if _, err := client.renameFile(context.Background(), "999", "/two/new.txt"); err == nil {
		t.Fatal("预期不存在的 file_id 报错")
	}
	if _, err := client.renameFile(context.Background(), "300", "/missing/new.txt"); err == nil {
		t.Fatal("预期不存在的目标父目录报错")
	}
	if len(*records) != 0 {
		t.Fatalf("失败请求不应调用修改接口：%#v", *records)
	}
}

func TestRenameUnchangedPathDoesNotCallUpstream(t *testing.T) {
	client, records := newTestCloud(t, testDirectories())
	result, err := client.renameFile(context.Background(), "300", "/one/old.txt")
	if err != nil {
		t.Fatalf("同名同路径重命名失败：%v", err)
	}
	if result["changed"] != false || len(*records) != 0 {
		t.Fatalf("无变更请求不应调用上游：%#v %#v", result, *records)
	}
}

func TestSnapshotIncludesCloudIDs(t *testing.T) {
	client, _ := newTestCloud(t, testDirectories())
	result, err := client.cloudList(context.Background(), "/", 100)
	if err != nil {
		t.Fatalf("获取 snapshot 失败：%v", err)
	}
	files := result["files"].([]cloudFileEntry)
	directories := result["directories"].([]cloudDirectoryEntry)
	if len(files) != 1 || files[0].FileID != "300" || files[0].Path != "one/old.txt" {
		t.Fatalf("snapshot 文件 ID 缺失：%#v", files)
	}
	if len(directories) != 2 {
		t.Fatalf("snapshot 目录数量不正确：%#v", directories)
	}
	for _, directory := range directories {
		if directory.ID == "" {
			t.Fatalf("snapshot 目录 ID 缺失：%#v", directory)
		}
	}
}

func TestFileRelocationHTTPContract(t *testing.T) {
	client, _ := newTestCloud(t, testDirectories())
	service := &service{internalToken: "internal", cloud: client}
	request := httptest.NewRequest(http.MethodPost, "/v1/files/rename", strings.NewReader(`{"file_id":"300","target_path":"/two/new.txt"}`))
	request.Header.Set("X-Internal-Token", "internal")
	response := httptest.NewRecorder()
	service.handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("接口状态码错误：%d %s", response.Code, response.Body.String())
	}
	var payload struct {
		OK   bool `json:"ok"`
		File struct {
			Path   string `json:"path"`
			FileID string `json:"file_id"`
		} `json:"file"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatalf("接口响应不是有效 JSON：%v", err)
	}
	if !payload.OK || payload.File.Path != "/two/new.txt" || payload.File.FileID != "300" {
		t.Fatalf("接口响应字段不正确：%#v", payload)
	}
}

func TestFileRelocationRequiresInternalToken(t *testing.T) {
	client, _ := newTestCloud(t, testDirectories())
	service := &service{internalToken: "internal", cloud: client}
	request := httptest.NewRequest(http.MethodPost, "/v1/files/move", strings.NewReader(`{"file_id":"300","target_path":"/two/old.txt"}`))
	response := httptest.NewRecorder()
	service.handler().ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("预期未认证返回 401，实际：%d", response.Code)
	}
}

func TestGetHashReturnsSizeAndSHA1(t *testing.T) {
	setSourceRoot(t.TempDir())
	t.Cleanup(func() { setSourceRoot("/source") })
	setSourceSubdir("/")
	t.Cleanup(func() { setSourceSubdir("/") })
	if err := os.WriteFile(filepath.Join(sourceRoot(), "sample.txt"), []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	client, _ := newTestCloud(t, testDirectories())
	service := &service{internalToken: "internal", cloud: client}
	request := httptest.NewRequest(http.MethodGet, "/v1/hash?rel_path=sample.txt", nil)
	request.Header.Set("X-Internal-Token", "internal")
	response := httptest.NewRecorder()
	service.handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("哈希接口状态码错误：%d %s", response.Code, response.Body.String())
	}
	var payload struct {
		Size int64  `json:"size"`
		SHA1 string `json:"sha1"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Size != 3 || payload.SHA1 != "A9993E364706816ABA3E25717850C26C9CD0D89D" {
		t.Fatalf("哈希响应不正确：%#v", payload)
	}
}

func TestRawRequestRetriesTransientGETFailure(t *testing.T) {
	client := newCloudClient(t.TempDir())
	client.minInterval = 0
	var calls int32
	client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return nil, fmt.Errorf("临时网络异常")
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(`{"state":true}`)),
			Header:     make(http.Header),
		}, nil
	})
	body, status, err := client.rawRequest(context.Background(), http.MethodGet, "https://example.test/probe", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if status != http.StatusOK || string(body) != `{"state":true}` || calls != 2 {
		t.Fatalf("GET 重试结果不正确：status=%d body=%s calls=%d", status, body, calls)
	}
}
