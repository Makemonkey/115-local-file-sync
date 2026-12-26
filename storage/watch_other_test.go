//go:build !linux

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWatchUnavailableReturnsImmediately(t *testing.T) {
	root := t.TempDir()
	setSourceRoot(root)
	resetLocalWatcher()
	t.Cleanup(func() {
		resetLocalWatcher()
		setSourceRoot("/source")
	})

	service := &service{internalToken: "internal"}
	request := httptest.NewRequest(http.MethodGet, "/v1/watch?after_version=0&timeout=25", nil)
	request.Header.Set("X-Internal-Token", "internal")
	response := httptest.NewRecorder()
	started := time.Now()
	service.handler().ServeHTTP(response, request)
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("watcher 不可用时不应等待：%v", elapsed)
	}
	if response.Code != http.StatusOK {
		t.Fatalf("接口状态码错误：%d %s", response.Code, response.Body.String())
	}
	var payload watchResult
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.WatcherReady || !payload.FullRequired || len(payload.Paths) != 0 {
		t.Fatalf("不可用响应不正确：%#v", payload)
	}
}
