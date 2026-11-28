// Package client is the GFS client library. Every append gets a request ID
// (client ID, sequence number) that is written to a durable log before the
// request is first sent and reused on every retry, so retries are
// deduplicated by the master.
package client

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	mrand "math/rand"
	"sync"
	"time"

	"gfs/internal/durable"
	"gfs/internal/failpoint"
	"gfs/internal/netx"
	"gfs/internal/record"
	pb "gfs/proto/gfspb"
)

// Options configures a client.
type Options struct {
	Masters       []string
	LogPath       string
	AppendTimeout time.Duration // give up (and log "gaveup") after this long
	RPCTimeout    time.Duration
	Durability    durable.Mode // how the request log is synced
}

// Client talks to the master leader and chunk servers.
type Client struct {
	opts Options
	pool *netx.Pool
	log  *ReqLog
	id   record.ClientID
	hex  string

	mu           sync.Mutex
	nextSeq      uint64
	acked        map[uint64]bool
	ackedThrough uint64
	master       int
	pending      []LogEntry // intents without an outcome, found at open
}

// AppendResult describes a completed append.
type AppendResult struct {
	Seq      uint64
	ReqID    string
	Chunk    uint64
	Offset   uint64
	Attempts int  // reservations used
	Dedup    bool // the master reported the request as already committed
	Prepare  time.Duration
	Write    time.Duration
	Commit   time.Duration
}

var (
	ErrTimeout  = errors.New("append timed out; outcome unknown")
	ErrNoLeader = errors.New("no master leader reachable")
)

// Open creates a client, recovering its ID and sequence numbers from the log.
func Open(opts Options) (*Client, error) {
	if opts.AppendTimeout == 0 {
		opts.AppendTimeout = 60 * time.Second
	}
	if opts.RPCTimeout == 0 {
		opts.RPCTimeout = 3 * time.Second
	}
	l, entries, err := OpenLog(opts.LogPath, opts.Durability)
	if err != nil {
		return nil, err
	}
	c := &Client{opts: opts, pool: netx.NewPool(), log: l, acked: map[uint64]bool{}, nextSeq: 1,
		master: mrand.Intn(len(opts.Masters))}
	intents := map[uint64]LogEntry{}
	for _, e := range entries {
		switch e.T {
		case TypeClient:
			id, err := record.ParseClientID(e.ID)
			if err != nil {
				return nil, err
			}
			c.id, c.hex = id, e.ID
		case TypeIntent:
			intents[e.Seq] = e
			if e.Seq >= c.nextSeq {
				c.nextSeq = e.Seq + 1
			}
		case TypeAcked:
			c.acked[e.Seq] = true
			delete(intents, e.Seq)
		}
	}
	if c.hex == "" {
		if _, err := rand.Read(c.id[:]); err != nil {
			return nil, err
		}
		c.hex = c.id.String()
		if err := l.Append(LogEntry{T: TypeClient, ID: c.hex, TS: time.Now().UnixMilli()}); err != nil {
			return nil, err
		}
	}
	for seq := uint64(1); seq < c.nextSeq; seq++ {
		if _, ok := intents[seq]; ok {
			c.pending = append(c.pending, intents[seq])
		}
	}
	c.advanceAcked()
	return c, nil
}

// ID returns the client's ID (32 hex characters).
func (c *Client) ID() string { return c.hex }

// Pending returns intents from earlier runs that never got an outcome.
func (c *Client) Pending() []LogEntry { return c.pending }

// Close releases resources.
func (c *Client) Close() {
	c.log.Close()
	c.pool.Close()
}

func (c *Client) advanceAcked() {
	for c.acked[c.ackedThrough+1] {
		delete(c.acked, c.ackedThrough+1)
		c.ackedThrough++
	}
}

func (c *Client) ackedThroughNow() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ackedThrough
}

// ------------------------------------------------------------- masters

func (c *Client) currentMaster() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opts.Masters[c.master%len(c.opts.Masters)]
}

func (c *Client) rotate(hint string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if hint != "" {
		for i, a := range c.opts.Masters {
			if a == hint {
				c.master = i
				return
			}
		}
	}
	c.master++
}

// callMaster runs fn against the leader, following NOT_LEADER hints and
// rotating through masters on transport errors. It keeps trying (with
// backoff once every master has failed) until ctx ends, so a call made
// during a leader election simply waits for the new leader.
func (c *Client) callMaster(ctx context.Context, fn func(ctx context.Context, m pb.MasterClient) (pb.Code, string, error)) error {
	return c.callMasterOpts(ctx, false, fn)
}

// callMasterOpts is callMaster; with failFast it returns the first transport
// error instead of retrying. A transport error leaves the outcome unknown
// (the request may have been applied), and some callers must then go back
// to the start of the protocol rather than repeat the same step.
func (c *Client) callMasterOpts(ctx context.Context, failFast bool, fn func(ctx context.Context, m pb.MasterClient) (pb.Code, string, error)) error {
	n := len(c.opts.Masters)
	var last error = ErrNoLeader
	bo := backoff{}
	for try := 1; ctx.Err() == nil; try++ {
		if try%n == 0 {
			bo.wait(ctx) // a full round failed: an election is probably running
		}
		cl, err := c.pool.Master(c.currentMaster())
		if err != nil {
			c.rotate("")
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, c.opts.RPCTimeout)
		code, hint, err := fn(rctx, cl)
		cancel()
		if err != nil {
			last = err
			c.rotate("")
			if failFast {
				return err
			}
			continue
		}
		if code == pb.Code_NOT_LEADER {
			c.rotate(hint)
			continue
		}
		return nil
	}
	if last == ErrNoLeader {
		return ctx.Err()
	}
	return last
}

// Create creates a file; it succeeds if the file already exists.
func (c *Client) Create(ctx context.Context, path string) error {
	var code pb.Code
	err := c.callMaster(ctx, func(ctx context.Context, m pb.MasterClient) (pb.Code, string, error) {
		r, err := m.CreateFile(ctx, &pb.CreateFileRequest{Path: path})
		if err != nil {
			return 0, "", err
		}
		code = r.Code
		return r.Code, r.LeaderHint, nil
	})
	if err != nil {
		return err
	}
	if code != pb.Code_OK && code != pb.Code_ALREADY_EXISTS {
		return fmt.Errorf("create %s: %s", path, code)
	}
	return nil
}

// List returns all file paths.
func (c *Client) List(ctx context.Context) ([]string, error) {
	var out []string
	err := c.callMaster(ctx, func(ctx context.Context, m pb.MasterClient) (pb.Code, string, error) {
		r, err := m.ListFiles(ctx, &pb.ListFilesRequest{})
		if err != nil {
			return 0, "", err
		}
		out = r.Paths
		return r.Code, r.LeaderHint, nil
	})
	return out, err
}

// -------------------------------------------------------------- append

// Append appends payload as one record and returns once the append is
// acknowledged: the record is on disk on every replica of its chunk and its
// COMMITTED status is in the Raft log of a majority of masters.
func (c *Client) Append(ctx context.Context, path string, payload []byte) (*AppendResult, error) {
	return c.AppendSeq(ctx, c.NewSeq(), path, payload)
}

// NewSeq assigns the next request sequence number. Callers that derive the
// payload from the request ID use NewSeq + AppendSeq.
func (c *Client) NewSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	seq := c.nextSeq
	c.nextSeq++
	return seq
}

// Issued returns how many sequence numbers this client has used so far.
func (c *Client) Issued() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nextSeq - 1
}

// AppendSeq appends with a sequence number obtained from NewSeq.
func (c *Client) AppendSeq(ctx context.Context, seq uint64, path string, payload []byte) (*AppendResult, error) {
	return c.appendSeq(ctx, seq, path, payload, true)
}

// Abandon logs an intent and reserves a range for it (and, with writeData,
// also writes the record to every replica), then walks away as if the client
// had crashed. Used to create unfinished appends for recovery experiments:
// without data recovery aborts and pads them, with data it rolls them forward.
func (c *Client) Abandon(ctx context.Context, seq uint64, path string, payload []byte, writeData bool) error {
	length := uint32(record.HeaderSize + len(payload))
	crc := record.Checksum(payload)
	sum := sha256.Sum256(payload)
	reqID := record.ReqID(c.hex, seq)
	if err := c.log.Append(LogEntry{T: TypeIntent, Seq: seq, Req: reqID, Path: path, Len: length,
		CRC: crc, SHA: hex.EncodeToString(sum[:]), TS: time.Now().UnixMilli()}); err != nil {
		return err
	}
	var prep *pb.PrepareResponse
	err := c.callMaster(ctx, func(ctx context.Context, m pb.MasterClient) (pb.Code, string, error) {
		r, err := m.PrepareAppend(ctx, &pb.PrepareRequest{ClientId: c.hex, Seq: seq, Path: path,
			Length: length, Crc: crc, AckedThrough: c.ackedThroughNow()})
		if err != nil {
			return 0, "", err
		}
		prep = r
		return r.Code, r.LeaderHint, nil
	})
	if err != nil {
		return err
	}
	if prep.Code != pb.Code_OK {
		return fmt.Errorf("prepare: %s", prep.Code)
	}
	if writeData {
		code, err := c.write(ctx, prep, record.EncodeData(c.id, seq, prep.Attempt, payload))
		if err == nil && code != pb.Code_OK {
			err = fmt.Errorf("write: %s", code)
		}
		return err
	}
	return nil
}

// Resume retries an intent left over from an earlier run with its original
// request ID. payload must be the same bytes.
func (c *Client) Resume(ctx context.Context, e LogEntry, payload []byte) (*AppendResult, error) {
	sum := sha256.Sum256(payload)
	if hex.EncodeToString(sum[:]) != e.SHA {
		return nil, errors.New("resume: payload does not match the logged hash")
	}
	return c.appendSeq(ctx, e.Seq, e.Path, payload, false)
}

func (c *Client) appendSeq(ctx context.Context, seq uint64, path string, payload []byte, logIntent bool) (*AppendResult, error) {
	length := uint32(record.HeaderSize + len(payload))
	crc := record.Checksum(payload)
	res := &AppendResult{Seq: seq, ReqID: record.ReqID(c.hex, seq)}
	if logIntent {
		sum := sha256.Sum256(payload)
		if err := c.log.Append(LogEntry{T: TypeIntent, Seq: seq, Req: res.ReqID, Path: path, Len: length,
			CRC: crc, SHA: hex.EncodeToString(sum[:]), TS: time.Now().UnixMilli()}); err != nil {
			return nil, err
		}
	}
	failpoint.Inject("C1") // intent logged, nothing sent

	ctx, cancel := context.WithTimeout(ctx, c.opts.AppendTimeout)
	defer cancel()
	bo := backoff{}
	writeFailed, failedAttempt, leaseRejected := false, uint32(0), false
	for ctx.Err() == nil {
		// 1. Prepare: dedup lookup or reservation.
		t0 := time.Now()
		var prep *pb.PrepareResponse
		err := c.callMaster(ctx, func(ctx context.Context, m pb.MasterClient) (pb.Code, string, error) {
			r, err := m.PrepareAppend(ctx, &pb.PrepareRequest{ClientId: c.hex, Seq: seq, Path: path,
				Length: length, Crc: crc, AckedThrough: c.ackedThroughNow(),
				WriteFailed: writeFailed, FailedAttempt: failedAttempt, LeaseRejected: leaseRejected})
			if err != nil {
				return 0, "", err
			}
			prep = r
			return r.Code, r.LeaderHint, nil
		})
		res.Prepare += time.Since(t0)
		if err != nil {
			bo.wait(ctx)
			continue
		}
		switch prep.Code {
		case pb.Code_OK:
		case pb.Code_UNAVAILABLE:
			bo.wait(ctx)
			continue
		default:
			return nil, fmt.Errorf("prepare %s: %s %s", res.ReqID, prep.Code, prep.Detail)
		}
		if prep.Committed {
			res.Dedup = true
			return c.ack(res, prep.Chunk, prep.Offset)
		}
		res.Attempts++
		writeFailed, leaseRejected = false, false
		failpoint.Inject("C4") // range reserved, data not written

		// 2. Write the record to the primary, which forwards to secondaries.
		t1 := time.Now()
		rec := record.EncodeData(c.id, seq, prep.Attempt, payload)
		code, err := c.write(ctx, prep, rec)
		res.Write += time.Since(t1)
		if err != nil || code != pb.Code_OK {
			if code == pb.Code_NOT_PRIMARY {
				leaseRejected = true
				continue
			}
			writeFailed, failedAttempt = true, prep.Attempt
			bo.wait(ctx)
			continue
		}
		failpoint.Inject("C3") // data on every replica, metadata still PENDING

		// 3. Commit through the master. If the reply is lost (the leader
		// crashed, crash point M4) the outcome is unknown, so the client
		// retries the whole append with the same request ID; the new
		// leader's dedup table answers with the original result.
		t2 := time.Now()
		var cr *pb.CommitResponse
		err = c.callMasterOpts(ctx, true, func(ctx context.Context, m pb.MasterClient) (pb.Code, string, error) {
			r, err := m.CommitAppend(ctx, &pb.CommitRequest{ClientId: c.hex, Seq: seq,
				Chunk: prep.Chunk, Offset: prep.Offset, Attempt: prep.Attempt})
			if err != nil {
				return 0, "", err
			}
			cr = r
			return r.Code, r.LeaderHint, nil
		})
		res.Commit += time.Since(t2)
		if err != nil {
			bo.wait(ctx) // outcome unknown: the next prepare will tell us
			continue
		}
		switch cr.Code {
		case pb.Code_OK:
			return c.ack(res, prep.Chunk, prep.Offset)
		case pb.Code_ABORTED:
			continue // recovery aborted this attempt; prepare a new one
		default:
			bo.wait(ctx)
		}
	}
	_ = c.log.Append(LogEntry{T: TypeGaveUp, Seq: seq, Req: res.ReqID, TS: time.Now().UnixMilli(), Err: ctx.Err().Error()})
	return nil, ErrTimeout
}

func (c *Client) write(ctx context.Context, prep *pb.PrepareResponse, rec []byte) (pb.Code, error) {
	cl, err := c.pool.Chunk(prep.Primary)
	if err != nil {
		return 0, err
	}
	wctx, cancel := context.WithTimeout(ctx, 2*c.opts.RPCTimeout)
	defer cancel()
	r, err := cl.Write(wctx, &pb.WriteRequest{Chunk: prep.Chunk, Version: prep.Version, Offset: prep.Offset,
		Record: rec, Primary: true, Secondaries: prep.Secondaries})
	if err != nil {
		return 0, err
	}
	return r.Code, nil
}

func (c *Client) ack(res *AppendResult, chunk, offset uint64) (*AppendResult, error) {
	failpoint.Inject("C2") // acknowledged, but not yet in the client's log
	res.Chunk, res.Offset = chunk, offset
	off := offset
	if err := c.log.Append(LogEntry{T: TypeAcked, Seq: res.Seq, Req: res.ReqID, Chunk: chunk, Offset: &off,
		Attempts: res.Attempts, Dedup: res.Dedup, TS: time.Now().UnixMilli()}); err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.acked[res.Seq] = true
	c.advanceAcked()
	c.mu.Unlock()
	return res, nil
}

// --------------------------------------------------------------- reads

// Read returns every data record of a file, in chunk and offset order. Only
// resolved bytes are read, so pending appends are never visible.
func (c *Client) Read(ctx context.Context, path string) ([]record.Record, error) {
	var info *pb.GetFileResponse
	err := c.callMaster(ctx, func(ctx context.Context, m pb.MasterClient) (pb.Code, string, error) {
		r, err := m.GetFile(ctx, &pb.GetFileRequest{Path: path})
		if err != nil {
			return 0, "", err
		}
		info = r
		return r.Code, r.LeaderHint, nil
	})
	if err != nil {
		return nil, err
	}
	if info.Code != pb.Code_OK {
		return nil, fmt.Errorf("read %s: %s", path, info.Code)
	}
	var out []record.Record
	for _, ch := range info.Chunks {
		var lastErr error
		ok := false
		for _, addr := range ch.Replicas {
			data, err := ReadRange(ctx, c.pool, addr, ch.Handle, 0, ch.Readable)
			if err != nil {
				lastErr = err
				continue
			}
			recs, err := record.ParseAll(data, 0)
			if err != nil {
				lastErr = err
				continue
			}
			for _, r := range recs {
				if r.Kind == record.KindData {
					out = append(out, r)
				}
			}
			ok = true
			break
		}
		if !ok && ch.Readable > 0 {
			return out, fmt.Errorf("chunk %d unreadable: %v", ch.Handle, lastErr)
		}
	}
	return out, nil
}

// ReadRange reads [off, off+n) of a chunk from one replica.
func ReadRange(ctx context.Context, pool *netx.Pool, addr string, handle, off, n uint64) ([]byte, error) {
	cl, err := pool.Chunk(addr)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, n)
	const piece = 4 << 20
	for done := uint64(0); done < n; {
		k := n - done
		if k > piece {
			k = piece
		}
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		r, err := cl.ReadChunk(rctx, &pb.ReadRequest{Chunk: handle, Offset: off + done, Length: uint32(k)})
		cancel()
		if err != nil {
			return nil, err
		}
		if r.Code != pb.Code_OK || uint64(len(r.Data)) != k {
			return nil, fmt.Errorf("short read of chunk %d at %d from %s", handle, off+done, addr)
		}
		out = append(out, r.Data...)
		done += k
	}
	return out, nil
}

// --------------------------------------------------------------- utils

type backoff struct{ d time.Duration }

func (b *backoff) wait(ctx context.Context) {
	if b.d == 0 {
		b.d = 20 * time.Millisecond
	} else if b.d < time.Second {
		b.d *= 2
	}
	jitter := time.Duration(mrand.Int63n(int64(b.d)/2 + 1))
	sleep(ctx, b.d/2+jitter)
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
