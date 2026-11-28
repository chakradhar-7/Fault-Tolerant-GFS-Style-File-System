package client

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"os"
	"sync"

	"gfs/internal/durable"
)

// Log line types.
const (
	TypeClient = "client" // first line: the client's ID
	TypeIntent = "intent" // written (fsync) before a request is first sent
	TypeAcked  = "acked"  // written (fsync) after the master acknowledged it
	TypeGaveUp = "gaveup" // the client stopped retrying; outcome unknown
)

// LogEntry is one line of the client's durable request log (JSON lines).
type LogEntry struct {
	T        string  `json:"t"`
	ID       string  `json:"id,omitempty"`
	Seq      uint64  `json:"seq,omitempty"`
	Req      string  `json:"req,omitempty"`
	Path     string  `json:"path,omitempty"`
	Len      uint32  `json:"len,omitempty"` // framed record length
	CRC      uint32  `json:"crc,omitempty"`
	SHA      string  `json:"sha,omitempty"` // SHA-256 of the payload
	Chunk    uint64  `json:"chunk,omitempty"`
	Offset   *uint64 `json:"off,omitempty"`
	Attempts int     `json:"attempts,omitempty"`
	Dedup    bool    `json:"dedup,omitempty"`
	TS       int64   `json:"ts"`
	Err      string  `json:"err,omitempty"`
}

// ReqLog is an append-only, fsync'd log of a client's requests.
type ReqLog struct {
	mu   sync.Mutex
	f    *os.File
	mode durable.Mode
}

// ReadLog parses a log file. A torn last line (crash mid-write) is ignored;
// valid reports the byte length of the intact prefix.
func ReadLog(path string) (entries []LogEntry, valid int64, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, err
	}
	r := bufio.NewReader(bytes.NewReader(data))
	for {
		line, err := r.ReadBytes('\n')
		if err == io.EOF {
			break // no trailing newline: torn line, ignore
		}
		if err != nil {
			return entries, valid, err
		}
		var e LogEntry
		if json.Unmarshal(line, &e) != nil {
			break
		}
		entries = append(entries, e)
		valid += int64(len(line))
	}
	return entries, valid, nil
}

// OpenLog opens or creates a log, dropping any torn tail, and returns the
// entries already in it.
func OpenLog(path string, mode durable.Mode) (*ReqLog, []LogEntry, error) {
	var entries []LogEntry
	if _, err := os.Stat(path); err == nil {
		var valid int64
		entries, valid, err = ReadLog(path)
		if err != nil {
			return nil, nil, err
		}
		if err := os.Truncate(path, valid); err != nil {
			return nil, nil, err
		}
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, nil, err
	}
	return &ReqLog{f: f, mode: mode}, entries, nil
}

// Append writes one entry and fsyncs it before returning.
func (l *ReqLog) Append(e LogEntry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.f.Write(b); err != nil {
		return err
	}
	return l.mode.Sync(l.f)
}

func (l *ReqLog) Close() error { return l.f.Close() }
