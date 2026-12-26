//go:build !linux

package main

func sourceDisk(string) (map[string]any, bool) { return nil, false }
