// Package chunkserver stores chunk replicas and serves the data path.
package chunkserver

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"go.etcd.io/bbolt"

	"gfs/internal/durable"
	"gfs/internal/failpoint"
	"gfs/internal/netx"
	"gfs/internal/record"
	pb "gfs/proto/gfspb"
)

// Store keeps chunk data in plain files and, in a bbolt database, a journal
// of which record (or padding) occupies each reserved offset. A data write is
// made durable (fsync) before its journal entry, so the journal never points
// at bytes that are not on disk.
type Store struct {
	dir    string
	db     *bbolt.DB
	mode   durable.Mode
	dbSync *durable.FileSyncer

	mu     sync.Mutex
	chunks map[uint64]*chunk
}

type chunk struct {
	handle uint64
	f      *os.File

	mu      sync.Mutex
	version uint64
	idx     map[uint64]idxEntry

	ranges netx.KeyedMutex[uint64] // serialises writes/pads to the same offset
}

type idxEntry struct {
	Kind    uint8  `json:"k"`
	ReqID   string `json:"r"`
	Attempt uint32 `json:"a"`
	Length  uint32 `json:"l"`
	CRC     uint32 `json:"c"`
}

var bucketMeta = []byte("chunks")

func idxBucket(h uint64) []byte { return []byte("idx-" + strconv.FormatUint(h, 10)) }

func u64(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

// OpenStore opens (or creates) a store and loads its journal.
func OpenStore(dir string, mode durable.Mode) (*Store, error) {
	if err := os.MkdirAll(filepath.Join(dir, "chunks"), 0o755); err != nil {
		return nil, err
	}
	jpath := filepath.Join(dir, "journal.db")
	db, err := bbolt.Open(jpath, 0o600, &bbolt.Options{Timeout: 2 * time.Second, NoSync: mode.BoltNoSync()})
	if err != nil {
		return nil, fmt.Errorf("journal: %w", err)
	}
	db.MaxBatchDelay = 500 * time.Microsecond
	sy, err := durable.NewFileSyncer(jpath, mode)
	if err != nil {
		db.Close()
		return nil, err
	}
	s := &Store{dir: dir, db: db, mode: mode, dbSync: sy, chunks: map[uint64]*chunk{}}
	err = db.Update(func(tx *bbolt.Tx) error {
		meta, err := tx.CreateBucketIfNotExists(bucketMeta)
		if err != nil {
			return err
		}
		return meta.ForEach(func(k, v []byte) error {
			h := binary.BigEndian.Uint64(k)
			c := &chunk{handle: h, version: binary.BigEndian.Uint64(v), idx: map[uint64]idxEntry{}}
			if b := tx.Bucket(idxBucket(h)); b != nil {
				if err := b.ForEach(func(k, v []byte) error {
					var e idxEntry
					if err := json.Unmarshal(v, &e); err != nil {
						return err
					}
					c.idx[binary.BigEndian.Uint64(k)] = e
					return nil
				}); err != nil {
					return err
				}
			}
			f, err := os.OpenFile(s.path(h), os.O_RDWR|os.O_CREATE, 0o644)
			if err != nil {
				return err
			}
			c.f = f
			s.chunks[h] = c
			return nil
		})
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) path(h uint64) string {
	return filepath.Join(s.dir, "chunks", strconv.FormatUint(h, 10)+".chunk")
}

// Close closes the store.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.chunks {
		c.f.Close()
	}
	return s.db.Close()
}

func (s *Store) get(h uint64) *chunk {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.chunks[h]
}

// open returns the chunk, creating it on first use, and raises its version.
func (s *Store) open(h, version uint64) (*chunk, error) {
	s.mu.Lock()
	c := s.chunks[h]
	if c == nil {
		f, err := os.OpenFile(s.path(h), os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		c = &chunk{handle: h, f: f, idx: map[uint64]idxEntry{}}
		s.chunks[h] = c
	}
	s.mu.Unlock()
	return c, s.raiseVersion(c, version)
}

func (s *Store) raiseVersion(c *chunk, version uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if version <= c.version && c.version != 0 {
		return nil
	}
	if version > c.version {
		c.version = version
	}
	v := c.version
	return s.batch(func(tx *bbolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(idxBucket(c.handle)); err != nil {
			return err
		}
		return tx.Bucket(bucketMeta).Put(u64(c.handle), u64(v))
	})
}

func (s *Store) sync(f *os.File) error { return s.mode.Sync(f) }

// batch runs a journal transaction and makes it durable.
func (s *Store) batch(fn func(tx *bbolt.Tx) error) error {
	if err := s.db.Batch(fn); err != nil {
		return err
	}
	return s.dbSync.Sync()
}

func (s *Store) journal(c *chunk, off uint64, e idxEntry) error {
	v, _ := json.Marshal(e)
	if err := s.batch(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(idxBucket(c.handle))
		if err != nil {
			return err
		}
		return b.Put(u64(off), v)
	}); err != nil {
		return err
	}
	c.mu.Lock()
	c.idx[off] = e
	c.mu.Unlock()
	return nil
}

// WriteRecord durably writes a framed record at off. It is idempotent: the
// same request attempt at the same offset succeeds again. It is fenced: once
// recovery padded the range, the write is rejected.
//
// tornCrash simulates crash point S1: half the record reaches the disk, then
// the process dies before the journal entry is written.
func (s *Store) WriteRecord(h, version, off uint64, rec []byte, hdr record.Header, tornCrash bool) (pb.Code, error) {
	c, err := s.open(h, version)
	if err != nil {
		return pb.Code_INTERNAL, err
	}
	unlock := c.ranges.Lock(off)
	defer unlock()

	c.mu.Lock()
	e, exists := c.idx[off]
	c.mu.Unlock()
	if exists {
		switch {
		case e.Kind == record.KindPad:
			return pb.Code_FENCED, nil
		case e.ReqID == hdr.ReqID() && e.Attempt == hdr.Attempt && e.CRC == hdr.CRC && e.Length == hdr.Length:
			return pb.Code_OK, nil
		default:
			return pb.Code_CONFLICT, nil
		}
	}
	if tornCrash {
		c.f.WriteAt(rec[:len(rec)/2], int64(off))
		c.f.Sync()
		failpoint.Crash("S1")
	}
	if _, err := c.f.WriteAt(rec, int64(off)); err != nil {
		return pb.Code_INTERNAL, err
	}
	if err := s.sync(c.f); err != nil {
		return pb.Code_INTERNAL, err
	}
	err = s.journal(c, off, idxEntry{Kind: record.KindData, ReqID: hdr.ReqID(), Attempt: hdr.Attempt, Length: hdr.Length, CRC: hdr.CRC})
	if err != nil {
		return pb.Code_INTERNAL, err
	}
	return pb.Code_OK, nil
}

// Pad overwrites [off, off+length) with a padding record and fences the range.
func (s *Store) Pad(h, version, off uint64, length uint32, reqID string, attempt uint32) error {
	client, seq, err := record.SplitReqID(reqID)
	if err != nil {
		return err
	}
	cid, err := record.ParseClientID(client)
	if err != nil {
		return err
	}
	c, err := s.open(h, version)
	if err != nil {
		return err
	}
	unlock := c.ranges.Lock(off)
	defer unlock()
	pad := record.EncodePad(length, cid, seq, attempt)
	if _, err := c.f.WriteAt(pad, int64(off)); err != nil {
		return err
	}
	if err := s.sync(c.f); err != nil {
		return err
	}
	hdr, _ := record.DecodeHeader(pad)
	return s.journal(c, off, idxEntry{Kind: record.KindPad, ReqID: reqID, Attempt: attempt, Length: length, CRC: hdr.CRC})
}

// Query describes what the replica holds at off and whether the bytes on
// disk are intact.
func (s *Store) Query(h, off uint64) *pb.QueryRangeResponse {
	resp := &pb.QueryRangeResponse{Code: pb.Code_OK, State: pb.QueryRangeResponse_EMPTY}
	c := s.get(h)
	if c == nil {
		return resp
	}
	unlock := c.ranges.Lock(off)
	defer unlock()
	c.mu.Lock()
	e, ok := c.idx[off]
	c.mu.Unlock()
	if !ok {
		return resp
	}
	resp.ReqId, resp.Attempt, resp.Length, resp.Crc = e.ReqID, e.Attempt, e.Length, e.CRC
	resp.State = pb.QueryRangeResponse_RECORD
	if e.Kind == record.KindPad {
		resp.State = pb.QueryRangeResponse_PAD
	}
	buf := make([]byte, e.Length)
	if _, err := c.f.ReadAt(buf, int64(off)); err == nil {
		hdr, _, err := record.Decode(buf)
		resp.Valid = err == nil && hdr.Kind == e.Kind && hdr.ReqID() == e.ReqID &&
			hdr.Attempt == e.Attempt && hdr.Length == e.Length
	}
	return resp
}

// Read returns up to length bytes at off.
func (s *Store) Read(h, off uint64, length uint32) ([]byte, error) {
	c := s.get(h)
	if c == nil {
		return nil, os.ErrNotExist
	}
	buf := make([]byte, length)
	n, err := c.f.ReadAt(buf, int64(off))
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf[:n], nil
}

// Install replaces the chunk with data copied from another replica (used by
// re-replication) and rebuilds its journal from the records in data.
func (s *Store) Install(h, version uint64, data []byte) error {
	recs, err := record.ParseAll(data, 0)
	if err != nil {
		return fmt.Errorf("copied data does not parse: %w", err)
	}
	tmp := s.path(h) + ".tmp"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := s.sync(f); err != nil {
		f.Close()
		return err
	}
	idx := map[uint64]idxEntry{}
	for _, r := range recs {
		idx[r.Offset] = idxEntry{Kind: r.Kind, ReqID: r.ReqID(), Attempt: r.Attempt, Length: r.Length, CRC: r.CRC}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if old := s.chunks[h]; old != nil {
		old.f.Close()
	}
	if err := os.Rename(tmp, s.path(h)); err != nil {
		f.Close()
		return err
	}
	err = s.db.Update(func(tx *bbolt.Tx) error {
		_ = tx.DeleteBucket(idxBucket(h))
		b, err := tx.CreateBucket(idxBucket(h))
		if err != nil {
			return err
		}
		for off, e := range idx {
			v, _ := json.Marshal(e)
			if err := b.Put(u64(off), v); err != nil {
				return err
			}
		}
		return tx.Bucket(bucketMeta).Put(u64(h), u64(version))
	})
	if err != nil {
		f.Close()
		return err
	}
	s.chunks[h] = &chunk{handle: h, f: f, version: version, idx: idx}
	return nil
}

// Delete removes a chunk replica (garbage collection).
func (s *Store) Delete(h uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.chunks[h]
	if c == nil {
		return nil
	}
	delete(s.chunks, h)
	c.f.Close()
	os.Remove(s.path(h))
	return s.db.Update(func(tx *bbolt.Tx) error {
		_ = tx.DeleteBucket(idxBucket(h))
		return tx.Bucket(bucketMeta).Delete(u64(h))
	})
}

// List reports every chunk with its version.
func (s *Store) List() []*pb.ChunkReport {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*pb.ChunkReport, 0, len(s.chunks))
	for h, c := range s.chunks {
		c.mu.Lock()
		out = append(out, &pb.ChunkReport{Handle: h, Version: c.version})
		c.mu.Unlock()
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Handle < out[j].Handle })
	return out
}
