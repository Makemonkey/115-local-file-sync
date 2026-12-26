package main

import (
	"context"
	"sort"
	"sync"
	"time"
)

const (
	maxWatchEvents     = 1024
	maxWatchEventPaths = 16384
)

type watchResult struct {
	Version      int64    `json:"version"`
	Paths        []string `json:"paths"`
	FullRequired bool     `json:"full_required"`
	WatcherReady bool     `json:"watcher_ready"`
}

type watchEvent struct {
	version      int64
	paths        []string
	fullRequired bool
}

type watchEventLog struct {
	mu        sync.Mutex
	version   int64
	events    []watchEvent
	pathCount int
	changed   chan struct{}
}

func newWatchEventLog(version int64, restarted bool) *watchEventLog {
	log := &watchEventLog{
		version: version,
		changed: make(chan struct{}),
	}
	if version < 1 {
		log.version = 1
	}
	log.events = append(log.events, watchEvent{
		version:      log.version,
		fullRequired: restarted,
	})
	return log
}

func (l *watchEventLog) currentVersion() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.version
}

func (l *watchEventLog) add(paths []string, fullRequired bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.version++
	if !fullRequired && len(paths) > maxWatchEventPaths {
		fullRequired = true
		paths = nil
	}
	if fullRequired {
		paths = nil
	} else {
		paths = append([]string(nil), paths...)
		sort.Strings(paths)
	}
	l.events = append(l.events, watchEvent{version: l.version, paths: paths, fullRequired: fullRequired})
	l.pathCount += len(paths)
	for len(l.events) > maxWatchEvents || l.pathCount > maxWatchEventPaths {
		if len(l.events) == 1 {
			l.pathCount -= len(l.events[0].paths)
			l.events[0].paths = nil
			l.events[0].fullRequired = true
			l.pathCount = 0
			break
		}
		l.pathCount -= len(l.events[0].paths)
		l.events[0] = watchEvent{}
		l.events = l.events[1:]
	}
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *watchEventLog) notify() {
	l.mu.Lock()
	defer l.mu.Unlock()
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *watchEventLog) peek(afterVersion int64) (watchResult, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	result := watchResult{Version: l.version, Paths: []string{}}
	if afterVersion > l.version {
		result.FullRequired = true
		return result, l.changed
	}
	if afterVersion < l.version {
		paths := make(map[string]struct{})
		for _, event := range l.events {
			if event.version <= afterVersion {
				continue
			}
			result.FullRequired = result.FullRequired || event.fullRequired
			for _, eventPath := range event.paths {
				paths[eventPath] = struct{}{}
			}
		}
		if len(l.events) > 0 && afterVersion < l.events[0].version-1 {
			result.FullRequired = true
		}
		for eventPath := range paths {
			result.Paths = append(result.Paths, eventPath)
		}
		sort.Strings(result.Paths)
		if result.FullRequired || len(result.Paths) > 0 {
			return result, l.changed
		}
	}
	return result, l.changed
}

func (l *watchEventLog) wait(ctx context.Context, afterVersion int64, timeout time.Duration, ready func() bool) watchResult {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		result, changed := l.peek(afterVersion)
		watcherReady := ready()
		result.WatcherReady = watcherReady
		if !watcherReady {
			result.Paths = []string{}
			result.FullRequired = true
			return result
		}
		if result.FullRequired || len(result.Paths) > 0 {
			return result
		}
		select {
		case <-waitCtx.Done():
			result, _ = l.peek(afterVersion)
			result.WatcherReady = ready()
			if !result.WatcherReady {
				result.Paths = []string{}
				result.FullRequired = true
			}
			return result
		case <-changed:
		}
	}
}
