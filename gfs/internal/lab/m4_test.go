package lab

import (
	"context"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"gfs/internal/client"
	"gfs/internal/durable"
)

// TestMasterCrashAfterCommit is the project's key requirement as one test:
// a real cluster (3 master and 5 chunk-server processes), crash point M4 armed
// on the leader so it dies right after committing an append and before
// replying, and the client's retry with the same request ID. With
// deduplication the record must be stored exactly once and the retry answered
// from the request table; without it (the baseline) the record is stored twice,
// which shows the test detects the failure it guards against.
func TestMasterCrashAfterCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real processes")
	}
	bin := buildBinary(t)
	t.Run("dedup", func(t *testing.T) { runM4(t, bin, false, 27500) })
	t.Run("no-dedup baseline", func(t *testing.T) { runM4(t, bin, true, 27800) })
}

func buildBinary(t *testing.T) string {
	goBin, err := exec.LookPath("go")
	if err != nil {
		goBin = filepath.Join(runtime.GOROOT(), "bin", "go")
	}
	bin := filepath.Join(t.TempDir(), "gfs")
	if out, err := exec.Command(goBin, "build", "-o", bin, "gfs/cmd/gfs").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func runM4(t *testing.T, bin string, noDedup bool, port int) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl, err := NewCluster(ClusterConfig{Dir: t.TempDir(), Bin: bin, BasePort: port, NoDedup: noDedup,
		Durability: "fsync", Quiet: true})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Stop()
	if err := cl.Start(ctx); err != nil {
		t.Fatal(err)
	}

	logDir := t.TempDir()
	c, err := client.Open(client.Options{Masters: cl.MasterAddrs(), LogPath: filepath.Join(logDir, "client-m4.log"),
		Durability: durable.Fsync, AppendTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Create(ctx, "/m4"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Append(ctx, "/m4", []byte("before the crash")); err != nil {
		t.Fatal(err)
	}

	_, leader, err := cl.Leader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cl.Arm(ctx, leader, "M4", 0); err != nil {
		t.Fatal(err)
	}
	res, err := c.Append(ctx, "/m4", []byte("exactly once"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-leader.Exited():
	case <-time.After(10 * time.Second):
		t.Fatal("crash point M4 did not crash the leader")
	}

	recs, err := c.Read(ctx, "/m4")
	if err != nil {
		t.Fatal(err)
	}
	copies := 0
	for _, r := range recs {
		if string(r.Payload) == "exactly once" {
			copies++
			if r.ReqID() != res.ReqID {
				t.Fatalf("stored record has request ID %s, want %s", r.ReqID(), res.ReqID)
			}
		}
	}
	// Bring the crashed master back so the verifier can compare all three.
	if err := cl.StartNode(leader); err != nil {
		t.Fatal(err)
	}
	if err := cl.WaitHealthy(ctx, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	rep, err := cl.Verify(ctx, []string{logDir}, 30*time.Second, 0)
	if err != nil {
		t.Fatal(err)
	}

	if noDedup {
		if copies != 2 || rep.OK {
			t.Fatalf("baseline: want the record stored twice and verification to fail, got %d copies, verify ok=%v", copies, rep.OK)
		}
		return
	}
	if copies != 1 {
		t.Fatalf("record stored %d times, want exactly once", copies)
	}
	if !res.Dedup {
		t.Fatalf("the retry was not answered from the request table: %+v", res)
	}
	if !rep.OK {
		t.Fatalf("verification failed: %v", rep.Examples)
	}
}
