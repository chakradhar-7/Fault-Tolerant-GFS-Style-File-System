package master

import (
	"bytes"
	"testing"

	"github.com/hashicorp/raft"

	pb "gfs/proto/gfspb"
)

const testChunk = 1024

var reps = []string{"cs1", "cs2", "cs3"}

func newTestFSM(t *testing.T) *FSM {
	f := NewFSM()
	if r := f.ApplyCommand(&Command{Op: OpCreateFile, Path: "/f"}); r.Code != pb.Code_OK {
		t.Fatal(r.Code)
	}
	return f
}

func prepare(f *FSM, client string, seq uint64, length uint32, opts ...func(*Command)) *Result {
	c := &Command{Op: OpPrepare, Path: "/f", ClientID: client, Seq: seq, Length: length, CRC: 7,
		ChunkSize: testChunk, NewReplicas: reps, Now: 1000}
	for _, o := range opts {
		o(c)
	}
	return f.ApplyCommand(c)
}

func commit(f *FSM, client string, seq uint64, r *Result) *Result {
	return f.ApplyCommand(&Command{Op: OpCommit, ClientID: client, Seq: seq, Chunk: r.Chunk, Offset: r.Offset, Attempt: r.Attempt})
}

func abort(f *FSM, client string, seq uint64, r *Result) *Result {
	return f.ApplyCommand(&Command{Op: OpAbort, ClientID: client, Seq: seq, Chunk: r.Chunk, Offset: r.Offset, Attempt: r.Attempt})
}

func TestPrepareCommitDedup(t *testing.T) {
	f := newTestFSM(t)
	r1 := prepare(f, "c", 1, 100)
	if r1.Code != pb.Code_OK || !r1.New || r1.Offset != 0 || r1.Attempt != 1 {
		t.Fatalf("first prepare: %+v", r1)
	}
	// A retry while pending gets the same reservation, not a new one.
	r2 := prepare(f, "c", 1, 100)
	if r2.New || r2.Offset != r1.Offset || r2.Chunk != r1.Chunk || r2.Attempt != 1 {
		t.Fatalf("pending retry: %+v", r2)
	}
	if c := commit(f, "c", 1, r1); c.Code != pb.Code_OK {
		t.Fatalf("commit: %v", c.Code)
	}
	if c := commit(f, "c", 1, r1); c.Code != pb.Code_OK {
		t.Fatalf("repeated commit must be idempotent: %v", c.Code)
	}
	// A retry after commit is a dedup hit.
	r3 := prepare(f, "c", 1, 100)
	if !r3.Committed || r3.Offset != r1.Offset || r3.New {
		t.Fatalf("committed retry: %+v", r3)
	}
	f.Read(func(s *State) {
		ch := s.Chunks[r1.Chunk]
		if ch.Readable != 100 || len(ch.Open) != 0 || ch.Tail != 100 {
			t.Fatalf("chunk state %+v", ch)
		}
	})
}

func TestMismatchRejected(t *testing.T) {
	f := newTestFSM(t)
	prepare(f, "c", 1, 100)
	r := prepare(f, "c", 1, 100, func(c *Command) { c.CRC = 8 })
	if r.Code != pb.Code_MISMATCH {
		t.Fatalf("want MISMATCH, got %v", r.Code)
	}
}

func TestAbortPadAndRetry(t *testing.T) {
	f := newTestFSM(t)
	r1 := prepare(f, "c", 1, 100)
	r2 := prepare(f, "d", 1, 200) // behind r1 in the same chunk
	if a := abort(f, "c", 1, r1); a.Code != pb.Code_ABORTED {
		t.Fatalf("abort: %v", a.Code)
	}
	// The client's late commit loses to the abort.
	if c := commit(f, "c", 1, r1); c.Code != pb.Code_ABORTED {
		t.Fatalf("commit after abort: %v", c.Code)
	}
	// Abort after commit is a no-op that reports the commit.
	commit(f, "d", 1, r2)
	if a := abort(f, "d", 1, r2); !a.Committed {
		t.Fatalf("abort of committed range: %+v", a)
	}
	// Retry gets attempt 2 at a new offset.
	r3 := prepare(f, "c", 1, 100)
	if !r3.New || r3.Attempt != 2 || r3.Offset != 300 {
		t.Fatalf("retry after abort: %+v", r3)
	}
	f.Read(func(s *State) {
		if ch := s.Chunks[r1.Chunk]; ch.Readable != 0 {
			t.Fatalf("aborted-but-unpadded range must block readers, readable=%d", ch.Readable)
		}
	})
	p := f.ApplyCommand(&Command{Op: OpPadded, Chunk: r1.Chunk, Offset: r1.Offset, Remove: []string{"cs3"}})
	if p.Code != pb.Code_OK {
		t.Fatalf("padded: %v", p.Code)
	}
	f.Read(func(s *State) {
		ch := s.Chunks[r1.Chunk]
		if ch.Readable != 300 || !ch.Sealed || len(ch.Replicas) != 2 || ch.Version != 2 {
			t.Fatalf("after padding: readable=%d sealed=%v replicas=%v version=%d", ch.Readable, ch.Sealed, ch.Replicas, ch.Version)
		}
	})
}

func TestChunkRollover(t *testing.T) {
	f := newTestFSM(t)
	var last *Result
	for seq := uint64(1); seq <= 5; seq++ {
		last = prepare(f, "c", seq, 250)
	}
	// 4 x 250 fills the 1024-byte chunk; the 5th record opens chunk 2.
	if last.Chunk != 2 || last.Offset != 0 {
		t.Fatalf("rollover: %+v", last)
	}
	if r := prepare(f, "c", 6, 300); r.Code != pb.Code_TOO_LARGE {
		t.Fatalf("record over chunk/4 must be rejected, got %v", r.Code)
	}
	// No live servers: a new chunk cannot be created.
	for seq := uint64(7); seq <= 9; seq++ {
		prepare(f, "c", seq, 250)
	}
	r := prepare(f, "c", 10, 250, func(c *Command) { c.NewReplicas = nil })
	if r.Code != pb.Code_UNAVAILABLE {
		t.Fatalf("want UNAVAILABLE, got %v", r.Code)
	}
}

func TestNoDedupBaseline(t *testing.T) {
	f := newTestFSM(t)
	noDedup := func(c *Command) { c.NoDedup = true }
	r1 := prepare(f, "c", 1, 100, noDedup)
	commit(f, "c", 1, r1)
	r2 := prepare(f, "c", 1, 100, noDedup)
	if r2.Committed || !r2.New || r2.Offset == r1.Offset {
		t.Fatalf("baseline must create a duplicate reservation: %+v", r2)
	}
}

func TestSessionGC(t *testing.T) {
	f := newTestFSM(t)
	r1 := prepare(f, "c", 1, 100)
	commit(f, "c", 1, r1)
	prepare(f, "c", 2, 100, func(c *Command) { c.AckedThrough = 1 })
	f.Read(func(s *State) {
		if _, ok := s.Sessions["c"].Entries[1]; ok {
			t.Fatal("entry 1 should be collected")
		}
	})
	if r := prepare(f, "c", 1, 100); r.Code != pb.Code_STALE {
		t.Fatalf("want STALE, got %v", r.Code)
	}
}

func TestReplaceReplicaNeedsResolvedChunk(t *testing.T) {
	f := newTestFSM(t)
	r1 := prepare(f, "c", 1, 100)
	f.ApplyCommand(&Command{Op: OpSeal, Chunk: r1.Chunk})
	if r := f.ApplyCommand(&Command{Op: OpReplaceReplica, Chunk: r1.Chunk, Add: "cs4", Remove: []string{"cs1"}}); r.Code != pb.Code_UNAVAILABLE {
		t.Fatalf("copy of a chunk with open ranges must be refused: %v", r.Code)
	}
	commit(f, "c", 1, r1)
	if r := f.ApplyCommand(&Command{Op: OpReplaceReplica, Chunk: r1.Chunk, Add: "cs4", Remove: []string{"cs1"}}); r.Code != pb.Code_OK {
		t.Fatalf("replace: %v", r.Code)
	}
	f.Read(func(s *State) {
		ch := s.Chunks[r1.Chunk]
		if len(ch.Replicas) != 3 || contains(ch.Replicas, "cs1") || !contains(ch.Replicas, "cs4") || ch.Version != 2 {
			t.Fatalf("replicas %v version %d", ch.Replicas, ch.Version)
		}
	})
}

type memSink struct{ bytes.Buffer }

func (m *memSink) ID() string    { return "mem" }
func (m *memSink) Cancel() error { return nil }
func (m *memSink) Close() error  { return nil }

var _ raft.SnapshotSink = (*memSink)(nil)

func TestSnapshotRestoreAndDeterminism(t *testing.T) {
	build := func() *FSM {
		f := newTestFSM(t)
		for seq := uint64(1); seq <= 20; seq++ {
			r := prepare(f, "c", seq, 120)
			switch seq % 3 {
			case 0:
				commit(f, "c", seq, r)
			case 1:
				abort(f, "c", seq, r)
			}
		}
		return f
	}
	a, b := build(), build()
	ia, ha, _ := a.Digest()
	ib, hb, _ := b.Digest()
	if ia != ib || ha != hb {
		t.Fatalf("same commands, different state: %d/%s vs %d/%s", ia, ha, ib, hb)
	}
	snap, err := a.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var sink memSink
	if err := snap.Persist(&sink); err != nil {
		t.Fatal(err)
	}
	c := NewFSM()
	if err := c.Restore(nopCloser{&sink.Buffer}); err != nil {
		t.Fatal(err)
	}
	ic, hc, _ := c.Digest()
	if ic != ia || hc != ha {
		t.Fatalf("restore changed state: %d/%s vs %d/%s", ic, hc, ia, ha)
	}
}

type nopCloser struct{ *bytes.Buffer }

func (nopCloser) Close() error { return nil }
