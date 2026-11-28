// Package lab runs a GFS cluster as local OS processes and drives the fault
// injection experiments: crash-point trials, random fault schedules, failover
// and recovery measurements, and benchmarks.
package lab

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"gfs/internal/netx"
	"gfs/internal/verify"
	pb "gfs/proto/gfspb"
)

// ClusterConfig describes a local cluster.
type ClusterConfig struct {
	Dir             string
	Bin             string // path to the gfs binary (defaults to this executable)
	Masters         int
	Chunkservers    int
	BasePort        int
	ChunkSize       uint64
	NoDedup         bool
	Durability      string // full | fsync | none
	PendingTimeout  time.Duration
	DeadAfter       time.Duration
	SweepOnElection bool
	Quiet           bool
}

// Node is one cluster process.
type Node struct {
	Name string
	Kind string // "master" or "chunkserver"
	GRPC string
	Raft string
	Dir  string
	Log  string
	args []string

	mu      sync.Mutex
	cmd     *exec.Cmd
	done    chan struct{}
	running bool
	paused  bool
	Crashes int
}

// Running reports whether the process is alive.
func (n *Node) Running() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.running
}

// Cluster is a set of local master and chunk server processes.
type Cluster struct {
	Cfg     ClusterConfig
	Masters []*Node
	Chunks  []*Node
	Pool    *netx.Pool
	logf    func(string, ...interface{})
}

// Every cluster and workload process the harness starts is registered here so
// that Ctrl-C or SIGTERM tears all of them down (killAll) instead of leaving
// orphaned servers behind.
var live = struct {
	sync.Mutex
	clusters  map[*Cluster]bool
	workloads map[*Workload]bool
}{clusters: map[*Cluster]bool{}, workloads: map[*Workload]bool{}}

func killAll() {
	live.Lock()
	defer live.Unlock()
	for w := range live.workloads {
		w.cmd.Process.Kill()
	}
	for c := range live.clusters {
		for _, n := range c.Nodes() {
			n.mu.Lock()
			if n.running {
				n.cmd.Process.Signal(syscall.SIGCONT)
				n.cmd.Process.Kill()
			}
			n.mu.Unlock()
		}
	}
}

// NewCluster lays out ports and directories. Nothing is started.
func NewCluster(cfg ClusterConfig) (*Cluster, error) {
	if cfg.Masters == 0 {
		cfg.Masters = 3
	}
	if cfg.Chunkservers == 0 {
		cfg.Chunkservers = 5
	}
	if cfg.BasePort == 0 {
		cfg.BasePort = 17000
	}
	if cfg.ChunkSize == 0 {
		cfg.ChunkSize = 1 << 20
	}
	if cfg.Bin == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, err
		}
		cfg.Bin = exe
	}
	abs, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, err
	}
	cfg.Dir = abs
	if err := os.MkdirAll(filepath.Join(cfg.Dir, "logs"), 0o755); err != nil {
		return nil, err
	}
	c := &Cluster{Cfg: cfg, Pool: netx.NewPool(), logf: func(f string, a ...interface{}) {
		if !cfg.Quiet {
			fmt.Printf("%s  "+f+"\n", append([]interface{}{time.Now().Format("15:04:05.000")}, a...)...)
		}
	}}
	live.Lock()
	live.clusters[c] = true
	live.Unlock()
	var peers []string
	for i := 1; i <= cfg.Masters; i++ {
		n := &Node{Name: fmt.Sprintf("m%d", i), Kind: "master",
			GRPC: fmt.Sprintf("127.0.0.1:%d", cfg.BasePort+i),
			Raft: fmt.Sprintf("127.0.0.1:%d", cfg.BasePort+100+i)}
		peers = append(peers, n.Name+"="+n.Raft+"="+n.GRPC)
		c.Masters = append(c.Masters, n)
	}
	for _, n := range c.Masters {
		n.Dir = filepath.Join(cfg.Dir, n.Name)
		n.Log = filepath.Join(cfg.Dir, "logs", n.Name+".log")
		n.args = []string{"master", "--id", n.Name, "--grpc", n.GRPC, "--raft", n.Raft, "--dir", n.Dir,
			"--peers", strings.Join(peers, ","), "--chunk-size", strconv.FormatUint(cfg.ChunkSize, 10)}
		if cfg.NoDedup {
			n.args = append(n.args, "--no-dedup")
		}
		if cfg.Durability != "" {
			n.args = append(n.args, "--durability", cfg.Durability)
		}
		if cfg.PendingTimeout > 0 {
			n.args = append(n.args, "--pending-timeout", cfg.PendingTimeout.String())
		}
		if cfg.DeadAfter > 0 {
			n.args = append(n.args, "--dead-after", cfg.DeadAfter.String())
		}
		if cfg.SweepOnElection {
			n.args = append(n.args, "--sweep-on-election")
		}
	}
	for i := 1; i <= cfg.Chunkservers; i++ {
		n := &Node{Name: fmt.Sprintf("cs%d", i), Kind: "chunkserver",
			GRPC: fmt.Sprintf("127.0.0.1:%d", cfg.BasePort+200+i)}
		n.Dir = filepath.Join(cfg.Dir, n.Name)
		n.Log = filepath.Join(cfg.Dir, "logs", n.Name+".log")
		n.args = []string{"chunkserver", "--id", n.Name, "--listen", n.GRPC, "--dir", n.Dir,
			"--masters", strings.Join(c.MasterAddrs(), ",")}
		if cfg.Durability != "" {
			n.args = append(n.args, "--durability", cfg.Durability)
		}
		c.Chunks = append(c.Chunks, n)
	}
	return c, nil
}

// MasterAddrs returns the masters' client addresses.
func (c *Cluster) MasterAddrs() []string {
	var out []string
	for _, n := range c.Masters {
		out = append(out, n.GRPC)
	}
	return out
}

// Nodes returns every node.
func (c *Cluster) Nodes() []*Node { return append(append([]*Node{}, c.Masters...), c.Chunks...) }

// Find returns the node with the given name.
func (c *Cluster) Find(name string) *Node {
	for _, n := range c.Nodes() {
		if n.Name == name {
			return n
		}
	}
	return nil
}

// Logf prints a timestamped harness message.
func (c *Cluster) Logf(f string, a ...interface{}) { c.logf(f, a...) }

// StartNode launches a node's process (no-op if it is running).
func (c *Cluster) StartNode(n *Node) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.running {
		return nil
	}
	logf, err := os.OpenFile(n.Log, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(c.Cfg.Bin, n.args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.Env = os.Environ()
	if err := cmd.Start(); err != nil {
		logf.Close()
		return err
	}
	n.cmd, n.running, n.paused = cmd, true, false
	n.done = make(chan struct{})
	done := n.done
	go func() {
		err := cmd.Wait()
		logf.Close()
		n.mu.Lock()
		n.running = false
		if err != nil {
			n.Crashes++
		}
		n.mu.Unlock()
		close(done)
	}()
	return nil
}

// Start launches every node and waits until a leader is ready and every chunk
// server has registered.
func (c *Cluster) Start(ctx context.Context) error {
	for _, n := range c.Nodes() {
		if err := c.StartNode(n); err != nil {
			return fmt.Errorf("start %s: %w", n.Name, err)
		}
	}
	return c.WaitHealthy(ctx, 30*time.Second)
}

// WaitHealthy waits for a ready leader that sees every chunk server alive.
func (c *Cluster) WaitHealthy(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if st, _, err := c.Leader(ctx); err == nil {
			alive := 0
			for _, s := range st.Servers {
				if s.Alive {
					alive++
				}
			}
			if alive == len(c.Chunks) {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return errors.New("cluster did not become healthy")
}

// Leader returns the ready leader's status and node.
func (c *Cluster) Leader(ctx context.Context) (*pb.StatusResponse, *Node, error) {
	sts, leader := verify.Statuses(ctx, c.Pool, c.MasterAddrs())
	if leader == "" {
		return nil, nil, errors.New("no ready leader")
	}
	for _, n := range c.Masters {
		if n.GRPC == leader {
			return sts[leader], n, nil
		}
	}
	return nil, nil, errors.New("leader not in cluster")
}

// WaitLeader polls until a ready leader other than `not` exists.
func (c *Cluster) WaitLeader(ctx context.Context, not *Node, timeout time.Duration) (*Node, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, n, err := c.Leader(ctx); err == nil && n != not {
			return n, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil, errors.New("no new leader")
}

// Kill sends SIGKILL and waits for the process to exit.
func (c *Cluster) Kill(n *Node) {
	n.mu.Lock()
	cmd, done, running, paused := n.cmd, n.done, n.running, n.paused
	n.mu.Unlock()
	if !running {
		return
	}
	if paused {
		cmd.Process.Signal(syscall.SIGCONT)
	}
	cmd.Process.Signal(syscall.SIGKILL)
	<-done
}

// Pause freezes a process (SIGSTOP); Resume thaws it.
func (c *Cluster) Pause(n *Node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.running && !n.paused {
		n.cmd.Process.Signal(syscall.SIGSTOP)
		n.paused = true
	}
}

func (c *Cluster) Resume(n *Node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.running && n.paused {
		n.cmd.Process.Signal(syscall.SIGCONT)
		n.paused = false
	}
}

// Exited returns a channel closed when the node's current process exits.
func (n *Node) Exited() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.done == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return n.done
}

// RestartDead restarts every node that is not running.
func (c *Cluster) RestartDead() {
	for _, n := range c.Nodes() {
		if !n.Running() {
			c.logf("restart %s", n.Name)
			c.StartNode(n)
		}
	}
}

// Stop kills every node.
func (c *Cluster) Stop() {
	var wg sync.WaitGroup
	for _, n := range c.Nodes() {
		wg.Add(1)
		go func(n *Node) { defer wg.Done(); c.Kill(n) }(n)
	}
	wg.Wait()
	c.Pool.Close()
	live.Lock()
	delete(live.clusters, c)
	live.Unlock()
}

// Arm arms a failpoint in a running node.
func (c *Cluster) Arm(ctx context.Context, n *Node, point string, skip int) error {
	ac, err := c.Pool.Admin(n.GRPC)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err = ac.ArmFailpoint(cctx, &pb.FailpointRequest{Name: point, Action: "crash", Skip: int32(skip)})
	return err
}

// Disarm turns a failpoint off (ignoring dead nodes).
func (c *Cluster) Disarm(ctx context.Context, n *Node, point string) {
	if ac, err := c.Pool.Admin(n.GRPC); err == nil {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		ac.ArmFailpoint(cctx, &pb.FailpointRequest{Name: point, Action: "off"})
		cancel()
	}
}

// Partition cuts a master off from the other masters (Raft traffic both ways).
func (c *Cluster) Partition(ctx context.Context, n *Node) {
	var others []string
	for _, m := range c.Masters {
		if m != n {
			others = append(others, m.Raft)
			c.setBlocked(ctx, m, []string{n.Raft})
		}
	}
	c.setBlocked(ctx, n, others)
}

// Heal removes every partition.
func (c *Cluster) Heal(ctx context.Context) {
	for _, m := range c.Masters {
		c.setBlocked(ctx, m, nil)
	}
}

func (c *Cluster) setBlocked(ctx context.Context, n *Node, addrs []string) {
	if ac, err := c.Pool.Admin(n.GRPC); err == nil {
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		ac.SetPartition(cctx, &pb.PartitionRequest{Blocked: addrs})
		cancel()
	}
}

// ------------------------------------------------------------ workloads

// WorkloadSpec describes a workload process launched by the harness.
type WorkloadSpec struct {
	LogDir   string
	CSV      string
	Clients  int
	Appends  int
	Duration time.Duration
	Files    []string
	MinSize  int
	MaxSize  int
	Resume   bool
	Abandon  string // "reserve" or "write"
	Fail     string // GFS_FAILPOINTS for the workload process
	Out      string // stdout/stderr file
}

// Workload is a running workload process.
type Workload struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

// StartWorkload launches `gfs workload` as a separate process, so client
// crash points kill only the client.
func (c *Cluster) StartWorkload(w WorkloadSpec) (*Workload, error) {
	if w.MinSize == 0 {
		w.MinSize, w.MaxSize = 100, 4000
	}
	if len(w.Files) == 0 {
		w.Files = []string{"/log/a", "/log/b", "/log/c", "/log/d"}
	}
	args := []string{"workload", "--masters", strings.Join(c.MasterAddrs(), ","), "--logdir", w.LogDir,
		"--clients", strconv.Itoa(w.Clients), "--appends", strconv.Itoa(w.Appends),
		"--files", strings.Join(w.Files, ","), "--min", strconv.Itoa(w.MinSize), "--max", strconv.Itoa(w.MaxSize),
		"--timeout", "120s"}
	if c.Cfg.Durability != "" {
		args = append(args, "--durability", c.Cfg.Durability)
	}
	if w.Duration > 0 {
		args = append(args, "--duration", w.Duration.String())
	}
	if w.CSV != "" {
		args = append(args, "--csv", w.CSV)
	}
	if w.Resume {
		args = append(args, "--resume")
	}
	if w.Abandon != "" {
		args = append(args, "--abandon", w.Abandon)
	}
	out := w.Out
	if out == "" {
		out = filepath.Join(c.Cfg.Dir, "logs", "workload.log")
	}
	f, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(c.Cfg.Bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	cmd.Env = append(os.Environ(), "GFS_FAILPOINTS="+w.Fail)
	if err := cmd.Start(); err != nil {
		f.Close()
		return nil, err
	}
	wl := &Workload{cmd: cmd, done: make(chan struct{})}
	live.Lock()
	live.workloads[wl] = true
	live.Unlock()
	go func() {
		wl.err = cmd.Wait()
		f.Close()
		live.Lock()
		delete(live.workloads, wl)
		live.Unlock()
		close(wl.done)
	}()
	return wl, nil
}

// Wait waits for the workload to exit. crashed reports death by a signal.
func (w *Workload) Wait() (crashed bool, err error) {
	<-w.done
	var ee *exec.ExitError
	if errors.As(w.err, &ee) {
		if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return true, nil
		}
		return false, w.err
	}
	return false, w.err
}

// Done is closed when the workload exits.
func (w *Workload) Done() <-chan struct{} { return w.done }

// Stop asks the workload to finish (SIGTERM) and waits.
func (w *Workload) Stop() {
	w.cmd.Process.Signal(syscall.SIGTERM)
	<-w.done
}

// Verify runs the verifier against this cluster.
func (c *Cluster) Verify(ctx context.Context, logDirs []string, quiesce time.Duration, rf int) (*verify.Report, error) {
	return verify.Run(ctx, verify.Config{Masters: c.MasterAddrs(), LogDirs: logDirs, Quiesce: quiesce, Replication: rf})
}
