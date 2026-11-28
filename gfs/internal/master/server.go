// Package master implements the replicated metadata service: three (or more)
// master replicas kept consistent with Raft. The leader serves all requests;
// followers redirect clients to it.
package master

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc"

	"gfs/internal/durable"
	"gfs/internal/failpoint"
	"gfs/internal/netx"
	pb "gfs/proto/gfspb"
)

// Peer describes one master replica.
type Peer struct {
	ID       string
	RaftAddr string
	GRPCAddr string
}

// ParsePeers parses "id=raftaddr=grpcaddr,...".
func ParsePeers(s string) ([]Peer, error) {
	var out []Peer
	for _, item := range strings.Split(s, ",") {
		parts := strings.Split(strings.TrimSpace(item), "=")
		if len(parts) != 3 {
			return nil, fmt.Errorf("bad peer %q (want id=raftaddr=grpcaddr)", item)
		}
		out = append(out, Peer{ID: parts[0], RaftAddr: parts[1], GRPCAddr: parts[2]})
	}
	return out, nil
}

// Config configures one master replica.
type Config struct {
	ID       string
	GRPCBind string // listen address for clients
	GRPCAddr string // advertised client address
	RaftBind string
	RaftAddr string // advertised Raft address
	DataDir  string
	Peers    []Peer

	ChunkSize      uint64
	Replication    int
	NoDedup        bool // baseline mode: every prepare makes a new reservation
	Durability     durable.Mode
	LeaseDuration  time.Duration
	DeadAfter      time.Duration // chunk server declared dead after this silence
	PendingTimeout time.Duration // age at which recovery resolves a pending range
	// SweepOnElection makes a new leader resolve every range left pending by
	// earlier leaders immediately, instead of waiting for PendingTimeout.
	SweepOnElection bool
	RaftHeartbeat   time.Duration
}

func (c *Config) defaults() {
	if c.ChunkSize == 0 {
		c.ChunkSize = 64 << 20
	}
	if c.Replication == 0 {
		c.Replication = 3
	}
	if c.LeaseDuration == 0 {
		c.LeaseDuration = 10 * time.Second
	}
	if c.DeadAfter == 0 {
		c.DeadAfter = 4 * time.Second
	}
	if c.PendingTimeout == 0 {
		c.PendingTimeout = 3 * time.Second
	}
	if c.RaftHeartbeat == 0 {
		c.RaftHeartbeat = 500 * time.Millisecond
	}
}

type rangeKey struct{ Chunk, Offset uint64 }

type lease struct {
	primary string
	expiry  time.Time
}

// Master is one metadata replica.
type Master struct {
	pb.UnimplementedMasterServer

	cfg     Config
	log     *log.Logger
	fsm     *FSM
	raft    *raft.Raft
	store   *durable.RaftStore
	blocker *netx.Blocker
	pool    *netx.Pool
	srv     *grpc.Server

	mu          sync.Mutex
	ready       bool
	gen         uint64 // bumped on every leadership change; stops stale loops
	leaderSince time.Time
	heartbeats  map[string]time.Time
	leases      map[uint64]lease
	copying     map[uint64]string // chunk -> target server during re-replication
	counters    map[string]uint64

	ranges netx.KeyedMutex[rangeKey]
}

// New creates a master replica; call Start to run it.
func New(cfg Config) *Master {
	cfg.defaults()
	return &Master{
		cfg:        cfg,
		log:        log.New(os.Stderr, "["+cfg.ID+"] ", log.Ltime|log.Lmicroseconds),
		fsm:        NewFSM(),
		blocker:    netx.NewBlocker(),
		pool:       netx.NewPool(),
		heartbeats: map[string]time.Time{},
		leases:     map[uint64]lease{},
		copying:    map[uint64]string{},
		counters:   map[string]uint64{},
	}
}

// Start opens the Raft log, joins the cluster and serves gRPC.
func (m *Master) Start() error {
	if err := os.MkdirAll(m.cfg.DataDir, 0o755); err != nil {
		return err
	}
	store, err := durable.OpenRaftStore(filepath.Join(m.cfg.DataDir, "raft.db"), m.cfg.Durability)
	if err != nil {
		return fmt.Errorf("raft log: %w", err)
	}
	m.store = store
	snaps, err := raft.NewFileSnapshotStore(m.cfg.DataDir, 2, io.Discard)
	if err != nil {
		return err
	}
	stream, err := netx.NewStreamLayer(m.cfg.RaftBind, m.cfg.RaftAddr, m.blocker)
	if err != nil {
		return fmt.Errorf("raft listen: %w", err)
	}
	trans := raft.NewNetworkTransport(stream, 3, 2*time.Second, io.Discard)

	notify := make(chan bool, 16)
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(m.cfg.ID)
	rc.HeartbeatTimeout = m.cfg.RaftHeartbeat
	rc.ElectionTimeout = m.cfg.RaftHeartbeat
	rc.LeaderLeaseTimeout = m.cfg.RaftHeartbeat / 2
	rc.CommitTimeout = 10 * time.Millisecond
	rc.SnapshotThreshold = 4096
	rc.SnapshotInterval = 30 * time.Second
	rc.TrailingLogs = 2048
	rc.NotifyCh = notify
	rc.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft-" + m.cfg.ID, Level: hclog.Warn, Output: os.Stderr})

	r, err := raft.NewRaft(rc, m.fsm, store, store, snaps, trans)
	if err != nil {
		return fmt.Errorf("raft: %w", err)
	}
	m.raft = r
	has, err := raft.HasExistingState(store, store, snaps)
	if err != nil {
		return err
	}
	if !has {
		var servers []raft.Server
		for _, p := range m.cfg.Peers {
			servers = append(servers, raft.Server{ID: raft.ServerID(p.ID), Address: raft.ServerAddress(p.RaftAddr)})
		}
		if err := r.BootstrapCluster(raft.Configuration{Servers: servers}).Error(); err != nil &&
			!errors.Is(err, raft.ErrCantBootstrap) {
			return fmt.Errorf("bootstrap: %w", err)
		}
	}
	go m.watchLeadership(notify)

	ln, err := net.Listen("tcp", m.cfg.GRPCBind)
	if err != nil {
		return fmt.Errorf("grpc listen: %w", err)
	}
	m.srv = netx.NewServer()
	pb.RegisterMasterServer(m.srv, m)
	pb.RegisterAdminServer(m.srv, &netx.AdminServer{Blocker: m.blocker})
	go m.srv.Serve(ln)
	m.log.Printf("master up: grpc=%s raft=%s dedup=%v chunk=%d durability=%s", m.cfg.GRPCAddr, m.cfg.RaftAddr, !m.cfg.NoDedup, m.cfg.ChunkSize, m.cfg.Durability)
	return nil
}

// Stop shuts the replica down cleanly.
func (m *Master) Stop() {
	if m.srv != nil {
		m.srv.Stop()
	}
	if m.raft != nil {
		m.raft.Shutdown().Error()
	}
	if m.store != nil {
		m.store.Close()
	}
	m.pool.Close()
}

// watchLeadership turns leadership notifications into the ready flag. A new
// leader first waits on a Raft barrier so that every entry committed by
// earlier leaders is applied before it answers any request.
func (m *Master) watchLeadership(notify <-chan bool) {
	for isLeader := range notify {
		m.mu.Lock()
		m.gen++
		gen := m.gen
		m.ready = false
		m.mu.Unlock()
		if !isLeader {
			m.log.Printf("lost leadership")
			continue
		}
		go func() {
			start := time.Now()
			if err := m.raft.Barrier(10 * time.Second).Error(); err != nil {
				m.log.Printf("barrier failed: %v", err)
				return
			}
			m.mu.Lock()
			if m.gen != gen || m.raft.State() != raft.Leader {
				m.mu.Unlock()
				return
			}
			m.ready = true
			m.leaderSince = time.Now()
			m.leases = map[uint64]lease{}
			m.copying = map[uint64]string{}
			// Give every known chunk server a fresh grace period.
			m.heartbeats = map[string]time.Time{}
			m.fsm.Read(func(s *State) {
				for id := range s.Servers {
					m.heartbeats[id] = m.leaderSince
				}
			})
			m.counters["elections_won"]++
			m.mu.Unlock()
			m.log.Printf("became leader (term %d), ready after %v", m.raft.CurrentTerm(), time.Since(start).Round(time.Millisecond))
			go m.reconcileLoop(gen)
			go m.maintenanceLoop(gen)
		}()
	}
}

func (m *Master) isReady() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ready && m.raft.State() == raft.Leader
}

func (m *Master) stillLeader(gen uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gen == gen && m.ready
}

func (m *Master) count(name string) {
	m.mu.Lock()
	m.counters[name]++
	m.mu.Unlock()
}

func (m *Master) leaderHint() string {
	_, id := m.raft.LeaderWithID()
	for _, p := range m.cfg.Peers {
		if raft.ServerID(p.ID) == id {
			return p.GRPCAddr
		}
	}
	return ""
}

// apply proposes a command through Raft and waits until it is committed by a
// majority and applied locally.
func (m *Master) apply(c *Command) (*Result, error) {
	if c.Now == 0 {
		c.Now = time.Now().UnixMilli()
	}
	data, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	f := m.raft.Apply(data, 5*time.Second)
	if err := f.Error(); err != nil {
		return nil, err
	}
	res, ok := f.Response().(*Result)
	if !ok {
		return nil, errors.New("unexpected apply response")
	}
	return res, nil
}

// errCode maps a Raft error to a protocol code. When leadership is lost the
// entry may or may not commit; the client retries with the same request ID
// and deduplication makes that safe.
func errCode(err error) pb.Code {
	if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
		return pb.Code_NOT_LEADER
	}
	return pb.Code_UNAVAILABLE
}

// ------------------------------------------------------------- handlers

func (m *Master) CreateFile(_ context.Context, r *pb.CreateFileRequest) (*pb.CreateFileResponse, error) {
	if !m.isReady() {
		return &pb.CreateFileResponse{Code: pb.Code_NOT_LEADER, LeaderHint: m.leaderHint()}, nil
	}
	if !strings.HasPrefix(r.Path, "/") {
		return &pb.CreateFileResponse{Code: pb.Code_NOT_FOUND}, nil
	}
	res, err := m.apply(&Command{Op: OpCreateFile, Path: r.Path})
	if err != nil {
		return &pb.CreateFileResponse{Code: errCode(err), LeaderHint: m.leaderHint()}, nil
	}
	return &pb.CreateFileResponse{Code: res.Code}, nil
}

func (m *Master) ListFiles(_ context.Context, _ *pb.ListFilesRequest) (*pb.ListFilesResponse, error) {
	if !m.isReady() {
		return &pb.ListFilesResponse{Code: pb.Code_NOT_LEADER, LeaderHint: m.leaderHint()}, nil
	}
	var paths []string
	m.fsm.Read(func(s *State) {
		for p := range s.Files {
			paths = append(paths, p)
		}
	})
	sort.Strings(paths)
	return &pb.ListFilesResponse{Code: pb.Code_OK, Paths: paths}, nil
}

// PrepareAppend is step 1 of an append: look the request ID up in the dedup
// table and either return its outcome or reserve a range for it.
func (m *Master) PrepareAppend(ctx context.Context, r *pb.PrepareRequest) (*pb.PrepareResponse, error) {
	if !m.isReady() {
		return &pb.PrepareResponse{Code: pb.Code_NOT_LEADER, LeaderHint: m.leaderHint()}, nil
	}
	m.count("prepare")

	// The client's write for this attempt failed. Resolve the attempt now
	// (roll forward if every replica has it, otherwise abort and pad) so the
	// retry below sees a definite state.
	if r.WriteFailed {
		var key *rangeKey
		m.fsm.Read(func(s *State) {
			if e := s.entry(r.ClientId, r.Seq); e != nil && e.Status == EntryPending && e.Attempt == r.FailedAttempt {
				key = &rangeKey{e.Chunk, e.Offset}
			}
		})
		if key != nil {
			m.reconcileRange(ctx, *key, "retry")
		}
	}

	var res *Result
	if !m.cfg.NoDedup {
		// Fast path: the request is already known. Reading the state machine
		// is safe here because it only ever contains committed entries.
		m.fsm.Read(func(s *State) {
			e := s.entry(r.ClientId, r.Seq)
			if e == nil || e.Path != r.Path || e.Length != r.Length || e.CRC != r.Crc {
				return
			}
			switch e.Status {
			case EntryCommitted:
				res = reservation(e, s.Chunks[e.Chunk], nil, true, false)
			case EntryPending:
				ch := s.Chunks[e.Chunk]
				res = reservation(e, ch, ch.find(e.Offset), false, false)
			}
		})
	}
	if res == nil {
		c := &Command{
			Op: OpPrepare, Path: r.Path, ClientID: r.ClientId, Seq: r.Seq,
			Length: r.Length, CRC: r.Crc, AckedThrough: r.AckedThrough,
			ChunkSize: m.cfg.ChunkSize, NoDedup: m.cfg.NoDedup,
			NewReplicas: m.placement(m.cfg.Replication),
			SealHandle:  m.unhealthyTail(r.Path),
		}
		failpoint.Inject("M1") // crash before the reservation is committed
		var err error
		res, err = m.apply(c)
		if err != nil {
			return &pb.PrepareResponse{Code: errCode(err), LeaderHint: m.leaderHint()}, nil
		}
		if res.Code != pb.Code_OK {
			return &pb.PrepareResponse{Code: res.Code, Detail: res.Detail}, nil
		}
		if res.New {
			failpoint.Inject("M2") // crash after PENDING is committed, before replying
		}
	}
	if res.Committed {
		m.count("dedup_hit")
		return &pb.PrepareResponse{Code: pb.Code_OK, Committed: true, Chunk: res.Chunk, Offset: res.Offset, Attempt: res.Attempt}, nil
	}
	if r.LeaseRejected {
		// The primary restarted and forgot its lease: grant a fresh one now
		// instead of waiting for our record of the old one to expire.
		m.mu.Lock()
		delete(m.leases, res.Chunk)
		m.mu.Unlock()
	}
	primary, secondaries, err := m.ensureLease(ctx, res.Chunk, res.Version, res.Replicas)
	if err != nil {
		return &pb.PrepareResponse{Code: pb.Code_UNAVAILABLE, Detail: err.Error()}, nil
	}
	return &pb.PrepareResponse{
		Code: pb.Code_OK, Chunk: res.Chunk, Offset: res.Offset, Attempt: res.Attempt,
		Version: res.Version, Primary: primary, Secondaries: secondaries,
	}, nil
}

// CommitAppend is the last step: mark the attempt COMMITTED through Raft.
// Only after this returns OK does the client consider the append acknowledged.
func (m *Master) CommitAppend(_ context.Context, r *pb.CommitRequest) (*pb.CommitResponse, error) {
	if !m.isReady() {
		return &pb.CommitResponse{Code: pb.Code_NOT_LEADER, LeaderHint: m.leaderHint()}, nil
	}
	failpoint.Inject("M3") // chunk data written, metadata not yet committed
	res, err := m.apply(&Command{Op: OpCommit, ClientID: r.ClientId, Seq: r.Seq,
		Chunk: r.Chunk, Offset: r.Offset, Attempt: r.Attempt, By: "client"})
	if err != nil {
		return &pb.CommitResponse{Code: errCode(err), LeaderHint: m.leaderHint()}, nil
	}
	if res.Code == pb.Code_OK {
		m.count("commit")
		failpoint.Inject("M4") // committed, but the client never hears about it
	}
	return &pb.CommitResponse{Code: res.Code, Detail: res.Detail}, nil
}

func (m *Master) GetFile(_ context.Context, r *pb.GetFileRequest) (*pb.GetFileResponse, error) {
	if !m.isReady() {
		return &pb.GetFileResponse{Code: pb.Code_NOT_LEADER, LeaderHint: m.leaderHint()}, nil
	}
	now := time.Now()
	m.mu.Lock()
	alive := map[string]bool{}
	for id := range m.heartbeats {
		alive[id] = m.aliveLocked(id, now)
	}
	m.mu.Unlock()
	resp := &pb.GetFileResponse{Code: pb.Code_OK}
	m.fsm.Read(func(s *State) {
		f := s.Files[r.Path]
		if f == nil {
			resp.Code = pb.Code_NOT_FOUND
			return
		}
		for _, h := range f.Chunks {
			ch := s.Chunks[h]
			ids := append([]string(nil), ch.Replicas...)
			sort.SliceStable(ids, func(i, j int) bool { return alive[ids[i]] && !alive[ids[j]] })
			info := &pb.ChunkInfo{Handle: h, Version: ch.Version, Readable: ch.Readable, ReplicaIds: ids}
			for _, id := range ids {
				if srv := s.Servers[id]; srv != nil {
					info.Replicas = append(info.Replicas, srv.Addr)
				} else {
					info.Replicas = append(info.Replicas, "")
				}
			}
			resp.Chunks = append(resp.Chunks, info)
		}
	})
	return resp, nil
}

// Heartbeat records chunk server liveness and tells it which of its chunks
// are garbage (not part of the chunk's current replica set).
func (m *Master) Heartbeat(_ context.Context, r *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if !m.isReady() {
		return &pb.HeartbeatResponse{Code: pb.Code_NOT_LEADER, LeaderHint: m.leaderHint()}, nil
	}
	m.mu.Lock()
	m.heartbeats[r.ServerId] = time.Now()
	copying := map[uint64]string{}
	for h, t := range m.copying {
		copying[h] = t
	}
	m.mu.Unlock()

	registered := false
	m.fsm.Read(func(s *State) {
		srv := s.Servers[r.ServerId]
		registered = srv != nil && srv.Addr == r.Addr
	})
	if !registered {
		if _, err := m.apply(&Command{Op: OpRegister, ServerID: r.ServerId, Addr: r.Addr}); err != nil {
			return &pb.HeartbeatResponse{Code: errCode(err), LeaderHint: m.leaderHint()}, nil
		}
		m.log.Printf("registered chunk server %s at %s", r.ServerId, r.Addr)
	}
	resp := &pb.HeartbeatResponse{Code: pb.Code_OK}
	m.fsm.Read(func(s *State) {
		for _, c := range r.Chunks {
			ch := s.Chunks[c.Handle]
			if ch == nil {
				if c.Handle < s.NextHandle {
					resp.DeleteChunks = append(resp.DeleteChunks, c.Handle)
				}
				continue
			}
			if !contains(ch.Replicas, r.ServerId) && copying[c.Handle] != r.ServerId {
				resp.DeleteChunks = append(resp.DeleteChunks, c.Handle)
			}
		}
	})
	return resp, nil
}

func (m *Master) Status(_ context.Context, _ *pb.StatusRequest) (*pb.StatusResponse, error) {
	idx, hash, _ := m.fsm.Digest()
	addr, id := m.raft.LeaderWithID()
	_ = addr
	resp := &pb.StatusResponse{
		Id:           m.cfg.ID,
		State:        m.raft.State().String(),
		LeaderId:     string(id),
		LeaderAddr:   m.leaderHint(),
		Term:         m.raft.CurrentTerm(),
		AppliedIndex: idx,
		FsmHash:      hash,
		Ready:        m.isReady(),
		Counters:     map[string]uint64{},
	}
	now := time.Now()
	m.mu.Lock()
	alive := map[string]bool{}
	for sid := range m.heartbeats {
		alive[sid] = m.aliveLocked(sid, now)
	}
	for k, v := range m.counters {
		resp.Counters[k] = v
	}
	hb := map[string]time.Time{}
	for k, v := range m.heartbeats {
		hb[k] = v
	}
	holders := map[string]bool{}
	for _, l := range m.leases {
		if l.expiry.After(now) {
			holders[l.primary] = true
		}
	}
	m.mu.Unlock()
	for id := range holders {
		resp.LeaseHolders = append(resp.LeaseHolders, id)
	}
	sort.Strings(resp.LeaseHolders)
	m.fsm.Read(func(s *State) {
		resp.Files = uint64(len(s.Files))
		resp.Chunks = uint64(len(s.Chunks))
		for _, ch := range s.Chunks {
			for _, r := range ch.Open {
				if !r.State.resolved() {
					resp.PendingRanges++
				}
			}
			live := 0
			for _, id := range ch.Replicas {
				if alive[id] {
					live++
				}
			}
			if len(ch.Replicas) < m.cfg.Replication || (resp.Ready && live < m.cfg.Replication) {
				resp.UnderReplicated++
			}
		}
		var ids []string
		for sid := range s.Servers {
			ids = append(ids, sid)
		}
		sort.Strings(ids)
		for _, sid := range ids {
			st := &pb.ServerStatus{Id: sid, Addr: s.Servers[sid].Addr, Alive: alive[sid]}
			if t, ok := hb[sid]; ok {
				st.LastHeartbeatMs = now.Sub(t).Milliseconds()
			}
			resp.Servers = append(resp.Servers, st)
		}
	})
	return resp, nil
}

func (m *Master) DumpMetadata(_ context.Context, _ *pb.DumpRequest) (*pb.DumpResponse, error) {
	idx, hash, data := m.fsm.Digest()
	return &pb.DumpResponse{Code: pb.Code_OK, StateJson: data, AppliedIndex: idx, FsmHash: hash}, nil
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
