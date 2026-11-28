// Package netx holds the networking pieces shared by all processes: a pool of
// gRPC connections, a Raft stream layer that can be partitioned on command,
// and the Admin service used by the test harness.
package netx

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"gfs/internal/failpoint"
	pb "gfs/proto/gfspb"
)

const maxMsg = 64 << 20

// Pool caches one gRPC connection per address.
type Pool struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewPool() *Pool { return &Pool{conns: map[string]*grpc.ClientConn{}} }

// Conn returns a (lazily connecting) client connection to addr.
func (p *Pool) Conn(addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[addr]; ok {
		return c, nil
	}
	c, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMsg), grpc.MaxCallSendMsgSize(maxMsg)),
	)
	if err != nil {
		return nil, err
	}
	p.conns[addr] = c
	return c, nil
}

func (p *Pool) Master(addr string) (pb.MasterClient, error) {
	c, err := p.Conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewMasterClient(c), nil
}

func (p *Pool) Chunk(addr string) (pb.ChunkServerClient, error) {
	c, err := p.Conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewChunkServerClient(c), nil
}

func (p *Pool) Admin(addr string) (pb.AdminClient, error) {
	c, err := p.Conn(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewAdminClient(c), nil
}

// Close closes every cached connection.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for a, c := range p.conns {
		c.Close()
		delete(p.conns, a)
	}
}

// NewServer returns a gRPC server with large message limits.
func NewServer() *grpc.Server {
	return grpc.NewServer(grpc.MaxRecvMsgSize(maxMsg), grpc.MaxSendMsgSize(maxMsg))
}

// ------------------------------------------------------------ partitions

// Blocker is the set of peer addresses a node currently refuses to talk to.
type Blocker struct {
	mu      sync.Mutex
	blocked map[string]bool
	conns   map[net.Conn]string // outbound connections by target
}

func NewBlocker() *Blocker {
	return &Blocker{blocked: map[string]bool{}, conns: map[net.Conn]string{}}
}

// Set replaces the blocked set and closes open connections to blocked peers.
func (b *Blocker) Set(addrs []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.blocked = map[string]bool{}
	for _, a := range addrs {
		b.blocked[a] = true
	}
	for c, target := range b.conns {
		if b.blocked[target] {
			c.Close()
			delete(b.conns, c)
		}
	}
}

func (b *Blocker) Blocked(addr string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.blocked[addr]
}

func (b *Blocker) track(c net.Conn, target string) net.Conn {
	b.mu.Lock()
	defer b.mu.Unlock()
	tc := &trackedConn{Conn: c, b: b}
	b.conns[tc] = target
	return tc
}

type trackedConn struct {
	net.Conn
	b    *Blocker
	once sync.Once
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.b.mu.Lock()
		delete(c.b.conns, c)
		c.b.mu.Unlock()
	})
	return c.Conn.Close()
}

// StreamLayer is a raft.StreamLayer over TCP whose outbound dials consult a
// Blocker. The harness partitions a node by blocking in both directions.
type StreamLayer struct {
	net.Listener
	advertise net.Addr
	b         *Blocker
}

// NewStreamLayer listens on bind and advertises advertise to peers.
func NewStreamLayer(bind, advertise string, b *Blocker) (*StreamLayer, error) {
	ln, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, err
	}
	adv, err := net.ResolveTCPAddr("tcp", advertise)
	if err != nil {
		ln.Close()
		return nil, err
	}
	return &StreamLayer{Listener: ln, advertise: adv, b: b}, nil
}

func (s *StreamLayer) Addr() net.Addr { return s.advertise }

func (s *StreamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	if s.b.Blocked(string(address)) {
		return nil, errors.New("netx: partitioned from " + string(address))
	}
	c, err := net.DialTimeout("tcp", string(address), timeout)
	if err != nil {
		return nil, err
	}
	return s.b.track(c, string(address)), nil
}

// ----------------------------------------------------------------- admin

// AdminServer implements the Admin service for any process.
type AdminServer struct {
	pb.UnimplementedAdminServer
	Blocker *Blocker
}

func (a *AdminServer) ArmFailpoint(_ context.Context, r *pb.FailpointRequest) (*pb.FailpointResponse, error) {
	if err := failpoint.Arm(r.Name, r.Action, int(r.Skip)); err != nil {
		return &pb.FailpointResponse{Code: pb.Code_INTERNAL}, nil
	}
	return &pb.FailpointResponse{Code: pb.Code_OK}, nil
}

func (a *AdminServer) SetPartition(_ context.Context, r *pb.PartitionRequest) (*pb.PartitionResponse, error) {
	if a.Blocker != nil {
		a.Blocker.Set(r.Blocked)
	}
	return &pb.PartitionResponse{Code: pb.Code_OK}, nil
}
