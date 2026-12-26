//go:build !linux

package main

import (
	"context"
	"time"
)

type changeTracker struct{}

func newChangeTracker(string, int64, bool) *changeTracker { return &changeTracker{} }

func (t *changeTracker) ready() bool                  { return false }
func (t *changeTracker) currentVersion() int64        { return 0 }
func (t *changeTracker) close()                       {}
func (t *changeTracker) popChanges() ([]string, bool) { return nil, true }
func (t *changeTracker) watch(context.Context, int64, time.Duration) watchResult {
	return watchResult{Paths: []string{}, FullRequired: true}
}
