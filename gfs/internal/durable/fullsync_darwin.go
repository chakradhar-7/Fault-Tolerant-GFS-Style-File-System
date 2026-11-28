//go:build darwin

package durable

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// fullSync flushes f to stable storage. On macOS, fsync(2) only hands the
// data to the drive, whose volatile cache can still lose it on power failure;
// fcntl(F_FULLFSYNC) also flushes that cache. Go's os.File.Sync does exactly
// this on macOS (src/internal/poll/fd_fsync_darwin.go in the Go source); it is
// spelled out here so that the behaviour is visible in this repository.
func fullSync(f *os.File) error {
	for {
		_, err := unix.FcntlInt(f.Fd(), unix.F_FULLFSYNC, 0)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.ENOTSUP):
			// Some file systems (e.g. SMB mounts) do not support it.
			return unix.Fsync(int(f.Fd()))
		}
		return err
	}
}
