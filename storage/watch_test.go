package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWatchEventLogVersionsAndImmediateReturn(t *testing.T) {
	log := newWatchEventLog(1, false)
	log.add([]string{"a.txt"}, false)
	log.add([]string{"b.txt"}, false)

	result, _ := log.peek(1)
	if result.Version != 3 || result.FullRequired || len(result.Paths) != 2 || result.Paths[0] != "a.txt" || result.Paths[1] != "b.txt" {
		t.Fatalf("版本或立即返回事件不正确：%#v", result)
	}
	result, _ = log.peek(3)
	if result.Version != 3 || result.FullRequired || len(result.Paths) != 0 {
		t.Fatalf("已消费游标不应返回旧事件：%#v", result)
	}
	result, _ = log.peek(4)
	if !result.FullRequired {
		t.Fatalf("未来游标应要求全量扫描：%#v", result)
	}
}

func TestWatchEventLogWaitsAndWakes(t *testing.T) {
	log := newWatchEventLog(1, false)
	type response struct {
		result watchResult
	}
	responses := make(chan response, 1)
	go func() {
		responses <- response{result: log.wait(context.Background(), 1, time.Second, func() bool { return true })}
	}()

	select {
	case got := <-responses:
		t.Fatalf("无事件时不应立即返回：%#v", got.result)
	case <-time.After(20 * time.Millisecond):
	}
	log.add([]string{"new.txt"}, false)
	select {
	case got := <-responses:
		if got.result.Version != 2 || len(got.result.Paths) != 1 || got.result.Paths[0] != "new.txt" || !got.result.WatcherReady {
			t.Fatalf("等待后的事件不正确：%#v", got.result)
		}
	case <-time.After(time.Second):
		t.Fatal("事件未唤醒长轮询")
	}
}

func TestWatchEventLogTimeout(t *testing.T) {
	log := newWatchEventLog(1, false)
	started := time.Now()
	result := log.wait(context.Background(), 1, 20*time.Millisecond, func() bool { return true })
	if elapsed := time.Since(started); elapsed < 15*time.Millisecond {
		t.Fatalf("长轮询过早返回：%v", elapsed)
	}
	if result.Version != 1 || result.FullRequired || len(result.Paths) != 0 || !result.WatcherReady {
		t.Fatalf("超时响应不正确：%#v", result)
	}
}

func TestWatchEventLogExpiredCursor(t *testing.T) {
	log := newWatchEventLog(1, false)
	for index := 0; index < maxWatchEvents+1; index++ {
		log.add([]string{"file.txt"}, false)
	}
	result, _ := log.peek(1)
	if !result.FullRequired {
		t.Fatalf("超出保留窗口的游标应要求全量扫描：%#v", result)
	}
	result, _ = log.peek(maxWatchEvents)
	if result.FullRequired || len(result.Paths) != 1 {
		t.Fatalf("保留窗口内的事件应可读取：%#v", result)
	}
}

func TestWatchEventLogRestartRequiresFullScan(t *testing.T) {
	log := newWatchEventLog(4, true)
	result, _ := log.peek(3)
	if result.Version != 4 || !result.FullRequired || len(result.Paths) != 0 {
		t.Fatalf("watcher 重启应要求全量扫描：%#v", result)
	}
}

func TestWatchRejectsInvalidParameters(t *testing.T) {
	service := &service{internalToken: "internal"}
	for _, target := range []string{
		"/v1/watch",
		"/v1/watch?after_version=-1",
		"/v1/watch?after_version=abc",
		"/v1/watch?after_version=0&timeout=0",
		"/v1/watch?after_version=0&timeout=61",
		"/v1/watch?after_version=0&timeout=abc",
	} {
		request := httptest.NewRequest(http.MethodGet, target, nil)
		request.Header.Set("X-Internal-Token", "internal")
		response := httptest.NewRecorder()
		service.handler().ServeHTTP(response, request)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("无效参数 %s 应返回 400，实际 %d：%s", target, response.Code, response.Body.String())
		}
	}
}
