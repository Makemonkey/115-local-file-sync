//go:build !linux

package main

type changeTracker struct{}

func newChangeTracker(string) *changeTracker { return &changeTracker{} }

func (t *changeTracker) ready() bool         { return false }
func (t *changeTracker) close()              {}
func (t *changeTracker) popChanges() ([]string, bool) { return nil, true }
