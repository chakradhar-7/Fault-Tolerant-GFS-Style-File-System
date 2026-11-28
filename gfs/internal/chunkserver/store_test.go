package chunkserver

import (
	"bytes"
	"testing"

	"gfs/internal/durable"
	"gfs/internal/record"
	pb "gfs/proto/gfspb"
)

func rec(t *testing.T, seq uint64, attempt uint32, payload string) ([]byte, record.Header) {
	var c record.ClientID
	copy(c[:], "client-0123456789")
	b := record.EncodeData(c, seq, attempt, []byte(payload))
	h, _, err := record.Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	return b, h
}

func TestWriteIdempotentAndFenced(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir, durable.None)
	if err != nil {
		t.Fatal(err)
	}
	b1, h1 := rec(t, 1, 1, "first")
	if code, err := s.WriteRecord(7, 1, 0, b1, h1, false); code != pb.Code_OK || err != nil {
		t.Fatalf("write: %v %v", code, err)
	}
	if code, _ := s.WriteRecord(7, 1, 0, b1, h1, false); code != pb.Code_OK {
		t.Fatalf("retry of the same attempt must succeed, got %v", code)
	}
	b2, h2 := rec(t, 2, 1, "other")
	if code, _ := s.WriteRecord(7, 1, 0, b2, h2, false); code != pb.Code_CONFLICT {
		t.Fatalf("different record at same offset: want CONFLICT, got %v", code)
	}

	// Recovery pads the range of seq 3; a late write for it is fenced.
	b3, h3 := rec(t, 3, 1, "late")
	off := uint64(len(b1))
	if err := s.Pad(7, 1, off, uint32(len(b3)), h3.ReqID(), 1); err != nil {
		t.Fatal(err)
	}
	if code, _ := s.WriteRecord(7, 1, off, b3, h3, false); code != pb.Code_FENCED {
		t.Fatalf("write after pad: want FENCED, got %v", code)
	}
	q := s.Query(7, off)
	if q.State != pb.QueryRangeResponse_PAD || !q.Valid {
		t.Fatalf("query after pad: %+v", q)
	}
	q = s.Query(7, 0)
	if q.State != pb.QueryRangeResponse_RECORD || !q.Valid || q.ReqId != h1.ReqID() {
		t.Fatalf("query record: %+v", q)
	}
	if q := s.Query(7, 9999); q.State != pb.QueryRangeResponse_EMPTY {
		t.Fatalf("query empty: %+v", q)
	}

	// Journal survives a restart.
	s.Close()
	s, err = OpenStore(dir, durable.None)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if code, _ := s.WriteRecord(7, 1, off, b3, h3, false); code != pb.Code_FENCED {
		t.Fatalf("fence lost across restart: %v", code)
	}
	data, err := s.Read(7, 0, uint32(off)+uint32(len(b3)))
	if err != nil {
		t.Fatal(err)
	}
	recs, err := record.ParseAll(data, 0)
	if err != nil || len(recs) != 2 || recs[1].Kind != record.KindPad {
		t.Fatalf("parse after restart: %v %+v", err, recs)
	}
}

func TestTornBytesAreOverwrittenByPad(t *testing.T) {
	s, err := OpenStore(t.TempDir(), durable.None)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b, h := rec(t, 1, 1, "a record that will be torn in half")
	c, _ := s.open(1, 1)
	c.f.WriteAt(b[:len(b)/2], 0) // what crash point S1 leaves behind
	if q := s.Query(1, 0); q.State != pb.QueryRangeResponse_EMPTY {
		t.Fatalf("torn bytes without a journal entry must read as EMPTY: %+v", q)
	}
	if err := s.Pad(1, 1, 0, uint32(len(b)), h.ReqID(), 1); err != nil {
		t.Fatal(err)
	}
	data, _ := s.Read(1, 0, uint32(len(b)))
	recs, err := record.ParseAll(data, 0)
	if err != nil || len(recs) != 1 || recs[0].Kind != record.KindPad {
		t.Fatalf("pad did not replace torn bytes: %v", err)
	}
	if bytes.Contains(data, []byte("torn")) {
		t.Fatal("torn payload still on disk")
	}
}

func TestInstallRebuildsJournal(t *testing.T) {
	s, err := OpenStore(t.TempDir(), durable.None)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b1, h1 := rec(t, 1, 1, "x")
	_, h2 := rec(t, 2, 1, "yy")
	pad := record.EncodePad(80, h2.Client, 2, 1)
	data := append(append([]byte{}, b1...), pad...)
	if err := s.Install(9, 3, data); err != nil {
		t.Fatal(err)
	}
	if q := s.Query(9, 0); q.ReqId != h1.ReqID() || !q.Valid {
		t.Fatalf("installed record: %+v", q)
	}
	if code, _ := s.WriteRecord(9, 3, uint64(len(b1)), b1, h1, false); code != pb.Code_FENCED {
		t.Fatalf("installed pad must fence: %v", code)
	}
	if l := s.List(); len(l) != 1 || l[0].Version != 3 {
		t.Fatalf("list: %+v", l)
	}
}
