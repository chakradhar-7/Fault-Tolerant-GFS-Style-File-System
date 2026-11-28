package master

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/hashicorp/raft"

	"gfs/internal/record"
	pb "gfs/proto/gfspb"
)

// RangeState is the life cycle of one reserved byte range in a chunk:
//
//	PENDING -> COMMITTED                (client commit or recovery roll-forward)
//	PENDING -> ABORTED -> PADDED        (recovery abort, then padding written)
//
// COMMITTED and PADDED ranges are resolved; readers only see resolved bytes.
type RangeState uint8

const (
	RangePending RangeState = iota + 1
	RangeCommitted
	RangeAborted
	RangePadded
)

func (s RangeState) String() string {
	switch s {
	case RangePending:
		return "PENDING"
	case RangeCommitted:
		return "COMMITTED"
	case RangeAborted:
		return "ABORTED"
	case RangePadded:
		return "PADDED"
	}
	return "?"
}

func (s RangeState) resolved() bool { return s == RangeCommitted || s == RangePadded }

// EntryStatus is the completion status of a request ID (the dedup table).
type EntryStatus uint8

const (
	EntryPending EntryStatus = iota + 1
	EntryCommitted
	EntryAborted
)

// Range is one reservation: an attempt of a request owns [Offset, Offset+Length).
type Range struct {
	Offset     uint64
	Length     uint32
	ClientID   string
	Seq        uint64
	Attempt    uint32
	CRC        uint32
	State      RangeState
	Replicas   []string // replica set at reservation time (server IDs)
	Version    uint64
	CreatedAt  int64 // unix ms, from the leader's command
	ResolvedBy string
}

// Chunk is the metadata of one chunk.
type Chunk struct {
	Handle   uint64
	Path     string
	Index    int
	Version  uint64 // incremented whenever the replica set changes
	Capacity uint64
	Replicas []string // current replica set (server IDs)
	Tail     uint64   // bytes reserved so far
	Readable uint64   // [0, Readable) is resolved
	Sealed   bool     // no new reservations
	Open     []*Range // ranges at offsets >= Readable, in offset order
}

// File is a file in the namespace.
type File struct {
	Path    string
	Chunks  []uint64
	Created int64
}

// Entry is the persisted completion status of one request ID.
type Entry struct {
	Path        string
	Length      uint32
	CRC         uint32
	Status      EntryStatus
	Attempt     uint32
	Chunk       uint64
	Offset      uint64
	CreatedAt   int64
	CommittedAt int64
}

// Session holds one client's request entries.
type Session struct {
	AckedThrough uint64
	Entries      map[uint64]*Entry
}

// Server is a registered chunk server.
type Server struct {
	ID   string
	Addr string
}

// State is the complete replicated master state.
type State struct {
	Files      map[string]*File
	Chunks     map[uint64]*Chunk
	Sessions   map[string]*Session
	Servers    map[string]*Server
	NextHandle uint64
}

func newState() *State {
	return &State{
		Files:      map[string]*File{},
		Chunks:     map[uint64]*Chunk{},
		Sessions:   map[string]*Session{},
		Servers:    map[string]*Server{},
		NextHandle: 1,
	}
}

// Command is a Raft log entry. Every field the state machine needs, including
// the current time and placement decisions, is part of the command so that
// every replica computes exactly the same result.
type Command struct {
	Op  string `json:"op"`
	Now int64  `json:"now"`

	Path string `json:"path,omitempty"`

	// prepare
	ClientID     string   `json:"client,omitempty"`
	Seq          uint64   `json:"seq,omitempty"`
	Length       uint32   `json:"len,omitempty"`
	CRC          uint32   `json:"crc,omitempty"`
	AckedThrough uint64   `json:"acked,omitempty"`
	NewReplicas  []string `json:"newrep,omitempty"`
	SealHandle   uint64   `json:"seal,omitempty"`
	ChunkSize    uint64   `json:"csize,omitempty"`
	NoDedup      bool     `json:"nodedup,omitempty"`

	// commit / abort / padded / seal / replace
	Chunk   uint64   `json:"chunk,omitempty"`
	Offset  uint64   `json:"off,omitempty"`
	Attempt uint32   `json:"att,omitempty"`
	By      string   `json:"by,omitempty"`
	Remove  []string `json:"rm,omitempty"`
	Add     string   `json:"add,omitempty"`

	// register
	ServerID string `json:"sid,omitempty"`
	Addr     string `json:"addr,omitempty"`
}

const (
	OpCreateFile     = "create"
	OpPrepare        = "prepare"
	OpCommit         = "commit"
	OpAbort          = "abort"
	OpPadded         = "padded"
	OpSeal           = "seal"
	OpReplaceReplica = "replace"
	OpRegister       = "register"
)

// Result is what applying a command returns to the proposer.
type Result struct {
	Code      pb.Code
	Detail    string
	New       bool // prepare created a new reservation
	Committed bool // prepare found the request already committed
	Chunk     uint64
	Offset    uint64
	Attempt   uint32
	Version   uint64
	Replicas  []string
}

// FSM is the Raft state machine.
type FSM struct {
	mu        sync.RWMutex
	st        *State
	lastIndex uint64
}

func NewFSM() *FSM { return &FSM{st: newState()} }

// Apply implements raft.FSM.
func (f *FSM) Apply(l *raft.Log) interface{} {
	var c Command
	if err := json.Unmarshal(l.Data, &c); err != nil {
		return &Result{Code: pb.Code_INTERNAL, Detail: "bad command: " + err.Error()}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastIndex = l.Index
	return f.st.apply(&c)
}

// ApplyCommand applies a command outside Raft (unit tests).
func (f *FSM) ApplyCommand(c *Command) *Result {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastIndex++
	return f.st.apply(c)
}

func (s *State) apply(c *Command) *Result {
	switch c.Op {
	case OpCreateFile:
		return s.applyCreate(c)
	case OpPrepare:
		return s.applyPrepare(c)
	case OpCommit:
		return s.applyCommit(c)
	case OpAbort:
		return s.applyAbort(c)
	case OpPadded:
		return s.applyPadded(c)
	case OpSeal:
		if ch := s.Chunks[c.Chunk]; ch != nil {
			ch.Sealed = true
		}
		return &Result{Code: pb.Code_OK}
	case OpReplaceReplica:
		return s.applyReplace(c)
	case OpRegister:
		s.Servers[c.ServerID] = &Server{ID: c.ServerID, Addr: c.Addr}
		return &Result{Code: pb.Code_OK}
	}
	return &Result{Code: pb.Code_INTERNAL, Detail: "unknown op " + c.Op}
}

func (s *State) applyCreate(c *Command) *Result {
	if _, ok := s.Files[c.Path]; ok {
		return &Result{Code: pb.Code_ALREADY_EXISTS}
	}
	s.Files[c.Path] = &File{Path: c.Path, Created: c.Now}
	return &Result{Code: pb.Code_OK}
}

func (s *State) session(id string) *Session {
	sess := s.Sessions[id]
	if sess == nil {
		sess = &Session{Entries: map[uint64]*Entry{}}
		s.Sessions[id] = sess
	}
	return sess
}

// gc drops resolved entries the client has acknowledged and logged; the client
// will never retry them, so their dedup state is no longer needed.
func (sess *Session) gc(ackedThrough uint64) {
	if ackedThrough <= sess.AckedThrough {
		return
	}
	for seq, e := range sess.Entries {
		if seq <= ackedThrough && e.Status != EntryPending {
			delete(sess.Entries, seq)
		}
	}
	sess.AckedThrough = ackedThrough
}

func reservation(e *Entry, ch *Chunk, r *Range, committed, isNew bool) *Result {
	res := &Result{Code: pb.Code_OK, Committed: committed, New: isNew,
		Chunk: e.Chunk, Offset: e.Offset, Attempt: e.Attempt}
	if ch != nil {
		res.Version = ch.Version
	}
	if r != nil {
		res.Replicas = append([]string(nil), r.Replicas...)
		res.Version = r.Version
	}
	return res
}

func (s *State) applyPrepare(c *Command) *Result {
	f := s.Files[c.Path]
	if f == nil {
		return &Result{Code: pb.Code_NOT_FOUND}
	}
	sess := s.session(c.ClientID)
	sess.gc(c.AckedThrough)
	e := sess.Entries[c.Seq]
	if e == nil && c.Seq <= sess.AckedThrough {
		return &Result{Code: pb.Code_STALE}
	}
	if e != nil {
		if e.Path != c.Path || e.Length != c.Length || e.CRC != c.CRC {
			return &Result{Code: pb.Code_MISMATCH, Detail: "request id reused with different data"}
		}
		if !c.NoDedup {
			switch e.Status {
			case EntryCommitted:
				return reservation(e, s.Chunks[e.Chunk], nil, true, false)
			case EntryPending:
				ch := s.Chunks[e.Chunk]
				return reservation(e, ch, ch.find(e.Offset), false, false)
			}
		}
		// Aborted (or deduplication disabled): make a new attempt.
	}
	if c.ChunkSize == 0 || uint64(c.Length) > c.ChunkSize/4 || c.Length < record.HeaderSize {
		return &Result{Code: pb.Code_TOO_LARGE}
	}

	var ch *Chunk
	if n := len(f.Chunks); n > 0 {
		ch = s.Chunks[f.Chunks[n-1]]
	}
	if ch != nil && !ch.Sealed && (ch.Handle == c.SealHandle || ch.Tail+uint64(c.Length) > ch.Capacity) {
		ch.Sealed = true
	}
	if ch == nil || ch.Sealed {
		if len(c.NewReplicas) == 0 {
			return &Result{Code: pb.Code_UNAVAILABLE, Detail: "not enough live chunk servers"}
		}
		ch = &Chunk{
			Handle:   s.NextHandle,
			Path:     f.Path,
			Index:    len(f.Chunks),
			Version:  1,
			Capacity: c.ChunkSize,
			Replicas: append([]string(nil), c.NewReplicas...),
		}
		s.NextHandle++
		s.Chunks[ch.Handle] = ch
		f.Chunks = append(f.Chunks, ch.Handle)
	}

	if e == nil {
		e = &Entry{Path: c.Path, Length: c.Length, CRC: c.CRC}
		sess.Entries[c.Seq] = e
	}
	e.Attempt++
	e.Status = EntryPending
	e.Chunk = ch.Handle
	e.Offset = ch.Tail
	e.CreatedAt = c.Now
	r := &Range{
		Offset:    ch.Tail,
		Length:    c.Length,
		ClientID:  c.ClientID,
		Seq:       c.Seq,
		Attempt:   e.Attempt,
		CRC:       c.CRC,
		State:     RangePending,
		Replicas:  append([]string(nil), ch.Replicas...),
		Version:   ch.Version,
		CreatedAt: c.Now,
	}
	ch.Open = append(ch.Open, r)
	ch.Tail += uint64(c.Length)
	return reservation(e, ch, r, false, true)
}

// find returns the open range starting at off, or nil.
func (ch *Chunk) find(off uint64) *Range {
	i := sort.Search(len(ch.Open), func(i int) bool { return ch.Open[i].Offset >= off })
	if i < len(ch.Open) && ch.Open[i].Offset == off {
		return ch.Open[i]
	}
	return nil
}

// compact advances Readable over the resolved prefix of open ranges.
func (ch *Chunk) compact() {
	i := 0
	for i < len(ch.Open) && ch.Open[i].State.resolved() {
		ch.Readable = ch.Open[i].Offset + uint64(ch.Open[i].Length)
		i++
	}
	if i > 0 {
		ch.Open = append([]*Range(nil), ch.Open[i:]...)
	}
}

func (s *State) entry(client string, seq uint64) *Entry {
	if sess := s.Sessions[client]; sess != nil {
		return sess.Entries[seq]
	}
	return nil
}

func sameRequest(r *Range, c *Command) bool {
	return r.ClientID == c.ClientID && r.Seq == c.Seq && r.Attempt == c.Attempt
}

func (s *State) applyCommit(c *Command) *Result {
	ch := s.Chunks[c.Chunk]
	if ch == nil {
		return &Result{Code: pb.Code_NOT_FOUND}
	}
	r := ch.find(c.Offset)
	if r == nil {
		// Already resolved and compacted away; the entry tells us how.
		if e := s.entry(c.ClientID, c.Seq); e != nil && e.Status == EntryCommitted &&
			e.Attempt == c.Attempt && e.Chunk == c.Chunk && e.Offset == c.Offset {
			return &Result{Code: pb.Code_OK}
		}
		return &Result{Code: pb.Code_ABORTED, Detail: "range already resolved"}
	}
	if !sameRequest(r, c) {
		return &Result{Code: pb.Code_ABORTED, Detail: "range belongs to another attempt"}
	}
	switch r.State {
	case RangeCommitted:
		return &Result{Code: pb.Code_OK}
	case RangeAborted, RangePadded:
		return &Result{Code: pb.Code_ABORTED}
	}
	r.State = RangeCommitted
	r.ResolvedBy = c.By
	if e := s.entry(c.ClientID, c.Seq); e != nil && e.Attempt == r.Attempt {
		e.Status = EntryCommitted
		e.CommittedAt = c.Now
	}
	ch.compact()
	return &Result{Code: pb.Code_OK}
}

func (s *State) applyAbort(c *Command) *Result {
	ch := s.Chunks[c.Chunk]
	if ch == nil {
		return &Result{Code: pb.Code_NOT_FOUND}
	}
	r := ch.find(c.Offset)
	if r == nil || !sameRequest(r, c) {
		return &Result{Code: pb.Code_NOT_FOUND, Detail: "no such open range"}
	}
	switch r.State {
	case RangeCommitted:
		return &Result{Code: pb.Code_OK, Committed: true}
	case RangeAborted, RangePadded:
		return &Result{Code: pb.Code_ABORTED}
	}
	r.State = RangeAborted
	r.ResolvedBy = c.By
	if e := s.entry(c.ClientID, c.Seq); e != nil && e.Attempt == r.Attempt && e.Status == EntryPending {
		e.Status = EntryAborted
	}
	return &Result{Code: pb.Code_ABORTED}
}

func (s *State) applyPadded(c *Command) *Result {
	ch := s.Chunks[c.Chunk]
	if ch == nil {
		return &Result{Code: pb.Code_NOT_FOUND}
	}
	r := ch.find(c.Offset)
	if r == nil || r.State != RangeAborted {
		return &Result{Code: pb.Code_NOT_FOUND, Detail: "range is not awaiting padding"}
	}
	r.State = RangePadded
	if removeReplicas(ch, c.Remove) {
		ch.Sealed = true
	}
	ch.compact()
	return &Result{Code: pb.Code_OK}
}

// removeReplicas drops ids from the chunk's replica set, never emptying it.
func removeReplicas(ch *Chunk, ids []string) bool {
	changed := false
	for _, id := range ids {
		if len(ch.Replicas) <= 1 {
			break
		}
		for i, r := range ch.Replicas {
			if r == id {
				ch.Replicas = append(ch.Replicas[:i:i], ch.Replicas[i+1:]...)
				changed = true
				break
			}
		}
	}
	if changed {
		ch.Version++
	}
	return changed
}

func (s *State) applyReplace(c *Command) *Result {
	ch := s.Chunks[c.Chunk]
	if ch == nil {
		return &Result{Code: pb.Code_NOT_FOUND}
	}
	if !ch.Sealed || len(ch.Open) > 0 {
		return &Result{Code: pb.Code_UNAVAILABLE, Detail: "chunk is still being written"}
	}
	for _, r := range ch.Replicas {
		if r == c.Add {
			return &Result{Code: pb.Code_ALREADY_EXISTS}
		}
	}
	ch.Replicas = append(ch.Replicas, c.Add)
	if !removeReplicas(ch, c.Remove) {
		ch.Version++
	}
	return &Result{Code: pb.Code_OK, Version: ch.Version}
}

// ------------------------------------------------------------- snapshots

type snapshotData struct {
	LastIndex uint64
	State     *State
}

type fsmSnapshot struct{ data []byte }

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}

// Snapshot implements raft.FSM.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	data, err := json.Marshal(snapshotData{LastIndex: f.lastIndex, State: f.st})
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{data: data}, nil
}

// Restore implements raft.FSM.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var sd snapshotData
	if err := json.NewDecoder(rc).Decode(&sd); err != nil {
		return fmt.Errorf("restore: %w", err)
	}
	if sd.State == nil {
		sd.State = newState()
	}
	fixNilMaps(sd.State)
	f.mu.Lock()
	f.st = sd.State
	f.lastIndex = sd.LastIndex
	f.mu.Unlock()
	return nil
}

func fixNilMaps(s *State) {
	if s.Files == nil {
		s.Files = map[string]*File{}
	}
	if s.Chunks == nil {
		s.Chunks = map[uint64]*Chunk{}
	}
	if s.Sessions == nil {
		s.Sessions = map[string]*Session{}
	}
	if s.Servers == nil {
		s.Servers = map[string]*Server{}
	}
	for _, sess := range s.Sessions {
		if sess.Entries == nil {
			sess.Entries = map[uint64]*Entry{}
		}
	}
}

// ---------------------------------------------------------------- reads

// Read runs fn with a consistent view of the state.
func (f *FSM) Read(fn func(s *State)) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	fn(f.st)
}

// Digest returns the last applied command index and a SHA-256 of the state.
// encoding/json sorts map keys, so equal states hash equally.
func (f *FSM) Digest() (uint64, string, []byte) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	data, err := json.Marshal(f.st)
	if err != nil {
		return f.lastIndex, "error", nil
	}
	sum := sha256.Sum256(data)
	return f.lastIndex, hex.EncodeToString(sum[:]), data
}
