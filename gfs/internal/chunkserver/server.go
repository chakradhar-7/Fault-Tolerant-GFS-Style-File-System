package chunkserver

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"

	"gfs/internal/durable"
	"gfs/internal/failpoint"
	"gfs/internal/netx"
	"gfs/internal/record"
	pb "gfs/proto/gfspb"
)

// Config configures a chunk server.
type Config struct {
	ID         string
	Bind       string // listen address
	Addr       string // advertised address
	DataDir    string
	Masters    []string // master gRPC addresses
	Durability durable.Mode
	Heartbeat  time.Duration
}

// Server is one chunk server.
type Server struct {
	pb.UnimplementedChunkServerServer

	cfg   Config
	log   *log.Logger
	store *Store
	pool  *netx.Pool
	srv   *grpc.Server
	stop  chan struct{}

	mu     sync.Mutex
	leases map[uint64]time.Time
	master int // index of the master we believe is leader
}

// New creates a chunk server; call Start to run it.
func New(cfg Config) *Server {
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = time.Second
	}
	return &Server{
		cfg:    cfg,
		log:    log.New(os.Stderr, "["+cfg.ID+"] ", log.Ltime|log.Lmicroseconds),
		pool:   netx.NewPool(),
		leases: map[uint64]time.Time{},
		stop:   make(chan struct{}),
	}
}

// Start opens the store, serves gRPC and starts heartbeating.
func (s *Server) Start() error {
	st, err := OpenStore(s.cfg.DataDir, s.cfg.Durability)
	if err != nil {
		return err
	}
	s.store = st
	ln, err := net.Listen("tcp", s.cfg.Bind)
	if err != nil {
		return err
	}
	s.srv = netx.NewServer()
	pb.RegisterChunkServerServer(s.srv, s)
	pb.RegisterAdminServer(s.srv, &netx.AdminServer{})
	go s.srv.Serve(ln)
	go s.heartbeatLoop()
	s.log.Printf("chunk server up at %s with %d chunks", s.cfg.Addr, len(st.List()))
	return nil
}

// Stop shuts the server down cleanly.
func (s *Server) Stop() {
	close(s.stop)
	if s.srv != nil {
		s.srv.Stop()
	}
	if s.store != nil {
		s.store.Close()
	}
	s.pool.Close()
}

func (s *Server) hasLease(h uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return time.Now().Before(s.leases[h])
}

// Write stores a record. Sent by the client to the primary (Primary=true),
// which writes locally and then forwards to every secondary. The primary
// answers OK only when every replica has the record on disk.
func (s *Server) Write(ctx context.Context, r *pb.WriteRequest) (*pb.WriteResponse, error) {
	hdr, _, err := record.Decode(r.Record)
	if err != nil || int(hdr.Length) != len(r.Record) || hdr.Kind != record.KindData {
		return &pb.WriteResponse{Code: pb.Code_BAD_RECORD, Detail: fmt.Sprint(err)}, nil
	}
	if r.Primary && !s.hasLease(r.Chunk) {
		return &pb.WriteResponse{Code: pb.Code_NOT_PRIMARY}, nil
	}
	torn := !r.Primary && failpoint.Active("S1")
	code, err := s.store.WriteRecord(r.Chunk, r.Version, r.Offset, r.Record, hdr, torn)
	if err != nil || code != pb.Code_OK {
		return &pb.WriteResponse{Code: code, Detail: fmt.Sprint(err)}, nil
	}
	if !r.Primary {
		return &pb.WriteResponse{Code: pb.Code_OK}, nil
	}

	failpoint.Inject("P1") // written locally, not yet forwarded
	errs := make([]string, len(r.Secondaries))
	var wg sync.WaitGroup
	for i, addr := range r.Secondaries {
		wg.Add(1)
		go func(i int, addr string) {
			defer wg.Done()
			cl, err := s.pool.Chunk(addr)
			if err != nil {
				errs[i] = err.Error()
				return
			}
			fctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			resp, err := cl.Write(fctx, &pb.WriteRequest{Chunk: r.Chunk, Version: r.Version, Offset: r.Offset, Record: r.Record})
			switch {
			case err != nil:
				errs[i] = addr + ": " + err.Error()
			case resp.Code != pb.Code_OK:
				errs[i] = addr + ": " + resp.Code.String()
			}
		}(i, addr)
	}
	wg.Wait()
	for _, e := range errs {
		if e != "" {
			return &pb.WriteResponse{Code: pb.Code_UNAVAILABLE, Detail: "secondary failed: " + e}, nil
		}
	}
	failpoint.Inject("P2") // durable on every replica, client not yet told
	return &pb.WriteResponse{Code: pb.Code_OK}, nil
}

func (s *Server) QueryRange(_ context.Context, r *pb.QueryRangeRequest) (*pb.QueryRangeResponse, error) {
	return s.store.Query(r.Chunk, r.Offset), nil
}

func (s *Server) WritePad(_ context.Context, r *pb.PadRequest) (*pb.PadResponse, error) {
	if err := s.store.Pad(r.Chunk, r.Version, r.Offset, r.Length, r.ReqId, r.Attempt); err != nil {
		s.log.Printf("pad chunk %d @%d: %v", r.Chunk, r.Offset, err)
		return &pb.PadResponse{Code: pb.Code_INTERNAL}, nil
	}
	return &pb.PadResponse{Code: pb.Code_OK}, nil
}

func (s *Server) GrantLease(_ context.Context, r *pb.LeaseRequest) (*pb.LeaseResponse, error) {
	if _, err := s.store.open(r.Chunk, r.Version); err != nil {
		return &pb.LeaseResponse{Code: pb.Code_INTERNAL}, nil
	}
	// Expire slightly early so the master's view never outlives ours.
	d := time.Duration(r.DurationMs)*time.Millisecond - 500*time.Millisecond
	s.mu.Lock()
	s.leases[r.Chunk] = time.Now().Add(d)
	s.mu.Unlock()
	return &pb.LeaseResponse{Code: pb.Code_OK}, nil
}

func (s *Server) ReadChunk(_ context.Context, r *pb.ReadRequest) (*pb.ReadResponse, error) {
	data, err := s.store.Read(r.Chunk, r.Offset, r.Length)
	if err != nil {
		return &pb.ReadResponse{Code: pb.Code_NOT_FOUND}, nil
	}
	return &pb.ReadResponse{Code: pb.Code_OK, Data: data}, nil
}

// CopyChunk pulls bytes [0, Length) of a chunk from another replica.
func (s *Server) CopyChunk(ctx context.Context, r *pb.CopyRequest) (*pb.CopyResponse, error) {
	cl, err := s.pool.Chunk(r.Source)
	if err != nil {
		return &pb.CopyResponse{Code: pb.Code_UNAVAILABLE, Detail: err.Error()}, nil
	}
	data := make([]byte, 0, r.Length)
	const piece = 4 << 20
	for off := uint64(0); off < r.Length; {
		n := r.Length - off
		if n > piece {
			n = piece
		}
		resp, err := cl.ReadChunk(ctx, &pb.ReadRequest{Chunk: r.Chunk, Offset: off, Length: uint32(n)})
		if err != nil || resp.Code != pb.Code_OK || uint64(len(resp.Data)) != n {
			return &pb.CopyResponse{Code: pb.Code_UNAVAILABLE, Detail: fmt.Sprintf("read source at %d: %v", off, err)}, nil
		}
		data = append(data, resp.Data...)
		off += n
	}
	if err := s.store.Install(r.Chunk, r.Version, data); err != nil {
		return &pb.CopyResponse{Code: pb.Code_INTERNAL, Detail: err.Error()}, nil
	}
	s.log.Printf("installed copy of chunk %d (%d bytes) from %s", r.Chunk, r.Length, r.Source)
	return &pb.CopyResponse{Code: pb.Code_OK}, nil
}

func (s *Server) ChunkStatus(_ context.Context, _ *pb.ChunkStatusRequest) (*pb.ChunkStatusResponse, error) {
	return &pb.ChunkStatusResponse{Id: s.cfg.ID, Chunks: s.store.List()}, nil
}

// heartbeatLoop reports liveness and held chunks to the master leader and
// deletes chunks the master says are garbage.
func (s *Server) heartbeatLoop() {
	t := time.NewTicker(s.cfg.Heartbeat)
	defer t.Stop()
	for {
		s.heartbeat()
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
	}
}

func (s *Server) heartbeat() {
	req := &pb.HeartbeatRequest{ServerId: s.cfg.ID, Addr: s.cfg.Addr, Chunks: s.store.List()}
	for tries := 0; tries < len(s.cfg.Masters)+1; tries++ {
		s.mu.Lock()
		addr := s.cfg.Masters[s.master%len(s.cfg.Masters)]
		s.mu.Unlock()
		cl, err := s.pool.Master(addr)
		if err != nil {
			s.nextMaster("")
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
		resp, err := cl.Heartbeat(ctx, req)
		cancel()
		if err != nil {
			s.nextMaster("")
			continue
		}
		if resp.Code == pb.Code_NOT_LEADER {
			s.nextMaster(resp.LeaderHint)
			continue
		}
		for _, h := range resp.DeleteChunks {
			if err := s.store.Delete(h); err == nil {
				s.log.Printf("deleted garbage chunk %d", h)
			}
			s.mu.Lock()
			delete(s.leases, h)
			s.mu.Unlock()
		}
		return
	}
}

func (s *Server) nextMaster(hint string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if hint != "" {
		for i, a := range s.cfg.Masters {
			if a == hint {
				s.master = i
				return
			}
		}
	}
	s.master++
}
