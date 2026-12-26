//go:build linux

package main

import "syscall"

func sourceDisk(root string) (map[string]any, bool) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(root, &stat); err != nil {
		return nil, false
	}
	total := int64(stat.Blocks) * int64(stat.Bsize)
	free := int64(stat.Bavail) * int64(stat.Bsize)
	used := total - int64(stat.Bfree)*int64(stat.Bsize)
	return map[string]any{"total": total, "used": used, "free": free}, true
}
