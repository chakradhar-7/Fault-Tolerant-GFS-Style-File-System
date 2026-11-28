// Package durable selects how hard the system pushes data to stable storage.
//
//	full   on macOS fcntl(F_FULLFSYNC), which also flushes the drive's cache
//	       and survives power loss (see fullsync_darwin.go); on Linux
//	       fsync(2). Default.
//	fsync  plain fsync(2): survives process and operating-system crashes. On
//	       macOS it does not flush the drive's volatile cache.
//	none   no syncing; survives process crashes only (data sits in the OS
//	       page cache). For measuring the cost of durability.
package durable

import (
	"fmt"
	"os"
	"syscall"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

type Mode int

const (
	Full Mode = iota
	Fsync
	None
)

func (m Mode) String() string {
	return [...]string{"full", "fsync", "none"}[m]
}

// Parse parses a mode name.
func Parse(s string) (Mode, error) {
	switch s {
	case "", "full":
		return Full, nil
	case "fsync":
		return Fsync, nil
	case "none":
		return None, nil
	}
	return Full, fmt.Errorf("unknown durability %q (want full, fsync or none)", s)
}

// Sync makes f's written data durable according to the mode.
func (m Mode) Sync(f *os.File) error {
	switch m {
	case Full:
		return fullSync(f)
	case Fsync:
		return syscall.Fsync(int(f.Fd()))
	}
	return nil
}

// BoltNoSync reports whether a bbolt database should skip its own syncing.
// bbolt syncs with os.File.Sync, which on macOS issues fcntl(F_FULLFSYNC)
// (src/internal/poll/fd_fsync_darwin.go in the Go source), i.e. the "full"
// behaviour; the other modes turn it off and sync the file themselves.
func (m Mode) BoltNoSync() bool { return m != Full }

// FileSyncer syncs an extra handle on a bbolt file after commits made with
// NoSync, giving bbolt the "fsync" behaviour.
type FileSyncer struct {
	mode Mode
	f    *os.File
}

// NewFileSyncer opens path for syncing (nil for modes that need no help).
func NewFileSyncer(path string, m Mode) (*FileSyncer, error) {
	if m != Fsync {
		return nil, nil
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	return &FileSyncer{mode: m, f: f}, nil
}

// Sync flushes the file (no-op on a nil syncer).
func (s *FileSyncer) Sync() error {
	if s == nil {
		return nil
	}
	return s.mode.Sync(s.f)
}

// RaftStore wraps the Raft log/stable store so every write is synced
// according to the mode before Raft considers it persisted.
type RaftStore struct {
	*raftboltdb.BoltStore
	syncer *FileSyncer
}

// OpenRaftStore opens the bbolt-backed Raft log at path.
func OpenRaftStore(path string, m Mode) (*RaftStore, error) {
	bs, err := raftboltdb.New(raftboltdb.Options{Path: path, NoSync: m.BoltNoSync()})
	if err != nil {
		return nil, err
	}
	sy, err := NewFileSyncer(path, m)
	if err != nil {
		bs.Close()
		return nil, err
	}
	return &RaftStore{BoltStore: bs, syncer: sy}, nil
}

func (s *RaftStore) StoreLog(l *raft.Log) error {
	if err := s.BoltStore.StoreLog(l); err != nil {
		return err
	}
	return s.syncer.Sync()
}

func (s *RaftStore) StoreLogs(ls []*raft.Log) error {
	if err := s.BoltStore.StoreLogs(ls); err != nil {
		return err
	}
	return s.syncer.Sync()
}

func (s *RaftStore) DeleteRange(min, max uint64) error {
	if err := s.BoltStore.DeleteRange(min, max); err != nil {
		return err
	}
	return s.syncer.Sync()
}

func (s *RaftStore) Set(k, v []byte) error {
	if err := s.BoltStore.Set(k, v); err != nil {
		return err
	}
	return s.syncer.Sync()
}

func (s *RaftStore) SetUint64(k []byte, v uint64) error {
	if err := s.BoltStore.SetUint64(k, v); err != nil {
		return err
	}
	return s.syncer.Sync()
}
