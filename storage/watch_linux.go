//go:build linux

package main

import (
	"context"
	"log"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const watchMask = syscall.IN_CREATE | syscall.IN_DELETE | syscall.IN_MODIFY |
	syscall.IN_CLOSE_WRITE | syscall.IN_MOVED_FROM | syscall.IN_MOVED_TO |
	syscall.IN_ATTRIB | syscall.IN_DELETE_SELF | syscall.IN_MOVE_SELF

// changeTracker 通过 Linux inotify 监听本地目录的增量变化。
type changeTracker struct {
	mu        sync.Mutex
	root      string
	fd        int
	wdToRel   map[int]string
	dirty     map[string]bool
	overflow  bool
	readyFlag bool
	closed    bool
	events    *watchEventLog
	stopCh    chan struct{}
	doneCh    chan struct{}
}

func newChangeTracker(root string, version int64, restarted bool) *changeTracker {
	t := &changeTracker{
		root:   filepath.Clean(root),
		fd:     -1,
		events: newWatchEventLog(version, restarted),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	fd, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	if err != nil {
		log.Printf("inotify_init1 失败：%v", err)
		return t
	}
	t.fd = fd
	t.wdToRel = make(map[int]string)
	t.dirty = make(map[string]bool)
	if err := t.addRecursive("."); err != nil {
		log.Printf("inotify 监听目录 %s 失败：%v", t.root, err)
		_ = syscall.Close(fd)
		t.fd = -1
		return t
	}
	t.readyFlag = true
	go t.loop()
	return t
}

func (t *changeTracker) ready() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.readyFlag
}

func (t *changeTracker) close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if !t.readyFlag || t.closed {
		t.mu.Unlock()
		return
	}
	t.readyFlag = false
	t.closed = true
	close(t.stopCh)
	fd := t.fd
	t.fd = -1
	t.events.notify()
	t.mu.Unlock()
	if fd >= 0 {
		_ = syscall.Close(fd)
	}
	select {
	case <-t.doneCh:
	case <-time.After(500 * time.Millisecond):
	}
}

func (t *changeTracker) currentVersion() int64 {
	if t == nil {
		return 0
	}
	return t.events.currentVersion()
}

func (t *changeTracker) watch(ctx context.Context, afterVersion int64, timeout time.Duration) watchResult {
	if t == nil {
		return watchResult{Paths: []string{}, FullRequired: true}
	}
	return t.events.wait(ctx, afterVersion, timeout, t.ready)
}

func (t *changeTracker) addRecursive(relDir string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.addRecursiveLocked(relDir)
}

func (t *changeTracker) addRecursiveLocked(relDir string) error {
	abs := t.root
	if relDir != "." && relDir != "" {
		abs = filepath.Join(t.root, filepath.FromSlash(relDir))
	}
	first := true
	return filepath.WalkDir(abs, func(current string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			if current == abs {
				return walkErr
			}
			return nil
		}
		if !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			if current == abs {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(t.root, current)
		if err != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if rel == "" {
			rel = "."
		}
		wd, err := syscall.InotifyAddWatch(t.fd, current, watchMask)
		if err != nil {
			if first {
				log.Printf("inotify_add_watch 失败 %s：%v", current, err)
				return err
			}
			log.Printf("inotify_add_watch 跳过 %s：%v", current, err)
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		first = false
		t.wdToRel[wd] = path.Clean(rel)
		return nil
	})
}

func (t *changeTracker) loop() {
	defer close(t.doneCh)
	fd := t.fd
	buffer := make([]byte, 64*1024)
	for {
		select {
		case <-t.stopCh:
			return
		default:
		}
		count, err := syscall.Read(fd, buffer)
		if err != nil {
			if err == syscall.EAGAIN || err == syscall.EINTR || err == syscall.EWOULDBLOCK {
				select {
				case <-t.stopCh:
					return
				case <-time.After(120 * time.Millisecond):
				}
				continue
			}
			t.mu.Lock()
			t.readyFlag = false
			t.events.notify()
			t.mu.Unlock()
			return
		}
		if count <= 0 {
			select {
			case <-t.stopCh:
				return
			case <-time.After(120 * time.Millisecond):
			}
			continue
		}
		offset := 0
		for offset+syscall.SizeofInotifyEvent <= count {
			raw := (*syscall.InotifyEvent)(unsafe.Pointer(&buffer[offset]))
			nameLength := int(raw.Len)
			end := offset + syscall.SizeofInotifyEvent + nameLength
			if end > count {
				break
			}
			name := strings.TrimRight(string(buffer[offset+syscall.SizeofInotifyEvent:end]), "\x00")
			t.handleEvent(int(raw.Wd), uint32(raw.Mask), name)
			offset = end
		}
	}
}

func (t *changeTracker) handleEvent(wd int, mask uint32, name string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if mask&syscall.IN_Q_OVERFLOW != 0 {
		t.overflow = true
		t.dirty = make(map[string]bool)
		t.events.add(nil, true)
		return
	}
	wdRel, ok := t.wdToRel[wd]
	if mask&syscall.IN_IGNORED != 0 {
		delete(t.wdToRel, wd)
		if ok && wdRel != "." {
			t.dirty[wdRel] = true
			t.events.add([]string{wdRel}, false)
		} else if ok {
			t.overflow = true
			t.events.add(nil, true)
		}
		return
	}
	if !ok {
		return
	}
	if name != "" {
		rel := path.Clean(path.Join(wdRel, name))
		if rel == "." {
			t.overflow = true
			t.events.add(nil, true)
			return
		}
		t.dirty[rel] = true
		t.events.add([]string{rel}, false)
		if mask&syscall.IN_ISDIR != 0 && mask&(syscall.IN_CREATE|syscall.IN_MOVED_TO) != 0 {
			_ = t.addRecursiveLocked(rel)
		}
		return
	}
	if mask&(syscall.IN_DELETE_SELF|syscall.IN_MOVE_SELF|syscall.IN_ATTRIB) != 0 {
		if wdRel == "." {
			t.overflow = true
			t.events.add(nil, true)
		} else {
			t.dirty[wdRel] = true
			t.events.add([]string{wdRel}, false)
		}
	}
}

// popChanges 取出并清空当前累积的变更路径；overflow 表示事件队列溢出，需要全量扫描。
func (t *changeTracker) popChanges() ([]string, bool) {
	if t == nil || !t.ready() {
		return nil, true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.readyFlag {
		return nil, true
	}
	if t.overflow {
		t.overflow = false
		t.dirty = make(map[string]bool)
		return nil, true
	}
	if len(t.dirty) == 0 {
		return nil, false
	}
	paths := make([]string, 0, len(t.dirty))
	for rel := range t.dirty {
		if rel != "" && rel != "." {
			paths = append(paths, rel)
		}
	}
	t.dirty = make(map[string]bool)
	return paths, false
}
