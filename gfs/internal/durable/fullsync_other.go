//go:build !darwin

package durable

import "os"

// fullSync is fsync(2). On Linux, fsync already asks the drive to flush its
// write cache, so it gives the same guarantee as F_FULLFSYNC on macOS.
func fullSync(f *os.File) error { return f.Sync() }
