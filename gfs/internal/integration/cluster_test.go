// Package integration runs a whole cluster (3 masters, 5 chunk servers) inside
// the test process. Crashes here are clean shutdowns; real SIGKILL crash tests
// live in the lab harness (gfs lab crashtest).
package integration

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gfs/internal/chunkserver"
	"gfs/internal/client"
	"gfs/internal/durable"
	"gfs/internal/master"
	"gfs/internal/verify"
	"gfs/internal/workload"
)

func freeAddr(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

type cluster struct {
	masters []*master.Master
	addrs   []string
	stopped map[string]bool
	chunks  []*chunkserver.Server
}

func (c *cluster) live() []string {
	var out []string
	for _, a := range c.addrs {
		if !c.stopped[a] {
			out = append(out, a)
		}
	}
	return out
}

func startCluster(t *testing.T) *cluster {
	dir := t.TempDir()
	var peers []master.Peer
	for i := 1; i <= 3; i++ {
		peers = append(peers, master.Peer{ID: fmt.Sprintf("m%d", i), RaftAddr: freeAddr(t), GRPCAddr: freeAddr(t)})
	}
	c := &cluster{stopped: map[string]bool{}}
	for _, p := range peers {
		m := master.New(master.Config{ID: p.ID, GRPCBind: p.GRPCAddr, GRPCAddr: p.GRPCAddr, RaftBind: p.RaftAddr,
			RaftAddr: p.RaftAddr, DataDir: filepath.Join(dir, p.ID), Peers: peers, ChunkSize: 64 << 10,
			Durability: durable.None, PendingTimeout: time.Second})
		if err := m.Start(); err != nil {
			t.Fatal(err)
		}
		c.masters = append(c.masters, m)
		c.addrs = append(c.addrs, p.GRPCAddr)
	}
	for i := 1; i <= 5; i++ {
		addr := freeAddr(t)
		s := chunkserver.New(chunkserver.Config{ID: fmt.Sprintf("cs%d", i), Bind: addr, Addr: addr,
			DataDir: filepath.Join(dir, fmt.Sprintf("cs%d", i)), Masters: c.addrs, Durability: durable.None,
			Heartbeat: 200 * time.Millisecond})
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		c.chunks = append(c.chunks, s)
	}
	t.Cleanup(func() {
		for _, s := range c.chunks {
			s.Stop()
		}
		for _, m := range c.masters {
			if m != nil {
				m.Stop()
			}
		}
	})
	c.waitServers(t, 5)
	return c
}

// waitServers waits for a ready leader that sees n live chunk servers.
func (c *cluster) waitServers(t *testing.T, n int) string {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		pool := newPool()
		sts, leader := verify.Statuses(context.Background(), pool, c.live())
		pool.Close()
		if leader != "" {
			alive := 0
			for _, s := range sts[leader].Servers {
				if s.Alive {
					alive++
				}
			}
			if alive >= n {
				return leader
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("cluster not healthy")
	return ""
}

func TestAppendFailoverAndDedup(t *testing.T) {
	c := startCluster(t)
	ctx := context.Background()
	logDir := t.TempDir()
	cl, err := client.Open(client.Options{Masters: c.addrs, LogPath: filepath.Join(logDir, "client-test.log"),
		Durability: durable.None, AppendTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.Create(ctx, "/t"); err != nil {
		t.Fatal(err)
	}

	// Plain appends; enough data to roll over several 64 KiB chunks.
	for i := 0; i < 60; i++ {
		if _, err := cl.Append(ctx, "/t", []byte(strings.Repeat(fmt.Sprint(i%10), 3000))); err != nil {
			t.Fatal(err)
		}
	}

	// A retry of an already-committed request is answered from the dedup
	// table and does not write again.
	seq := cl.NewSeq()
	payload := []byte("exactly once")
	first, err := cl.AppendSeq(ctx, seq, "/t", payload)
	if err != nil {
		t.Fatal(err)
	}
	entries, _, _ := client.ReadLog(filepath.Join(logDir, "client-test.log"))
	var intent client.LogEntry
	for _, e := range entries {
		if e.T == client.TypeIntent && e.Seq == seq {
			intent = e
		}
	}
	again, err := cl.Resume(ctx, intent, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Dedup || again.Offset != first.Offset || again.Chunk != first.Chunk || again.Attempts != 0 {
		t.Fatalf("retry was not deduplicated: first %+v, retry %+v", first, again)
	}

	// Stop the leader in the middle of a concurrent workload.
	leader := c.waitServers(t, 5)
	done := make(chan error, 1)
	go func() {
		_, err := workload.Run(ctx, workload.Config{Masters: c.addrs, LogDir: logDir, Clients: 4, Files: []string{"/t", "/u"},
			Appends: 60, MinSize: 100, MaxSize: 2000, Durability: durable.None, AppendTimeout: 30 * time.Second})
		done <- err
	}()
	time.Sleep(300 * time.Millisecond)
	for i, a := range c.addrs {
		if a == leader {
			c.masters[i].Stop()
			c.masters[i] = nil
			c.stopped[a] = true
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	recs, err := cl.Read(ctx, "/t")
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) < 61 {
		t.Fatalf("read %d records", len(recs))
	}

	rep, err := verify.Run(ctx, verify.Config{Masters: c.live(), LogDirs: []string{logDir}, Quiesce: 20 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.OK {
		t.Fatalf("verification failed: %v", rep.Examples)
	}
	if rep.Acked != 61+4*60 || rep.Records != rep.Acked {
		t.Fatalf("acked %d, records %d", rep.Acked, rep.Records)
	}
}
