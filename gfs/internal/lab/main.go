package lab

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const labUsage = `gfs lab <experiment> [flags]

  up            start a local cluster (3 masters, 5 chunk servers) until Ctrl-C
  demo          scripted demo: crash the master during an append, verify
  crashtest     repeated trials of every named crash point, verified each time
  chaos         random faults (kills, pauses, partitions) under load, then verify
  failover      leader kill -> new leader and first acknowledged append
  recovery      time to reconcile N unfinished appends after leader failover
  rereplicate   time to restore 3 replicas after a chunk server dies
  bench         throughput and latency vs clients and record size
`

// common flags shared by every experiment
type common struct {
	dir       string
	basePort  int
	chunkSize uint64
	noDedup   bool
	dur       string
	quiet     bool
}

func (c *common) register(fs *flag.FlagSet, defDir string) {
	fs.StringVar(&c.dir, "dir", defDir, "working directory (wiped first)")
	fs.IntVar(&c.basePort, "port", 17000, "base port (masters +1.., raft +101.., chunk servers +201..)")
	fs.Uint64Var(&c.chunkSize, "chunk-size", 1<<20, "chunk size in bytes")
	fs.BoolVar(&c.noDedup, "no-dedup", false, "baseline: disable deduplication on the masters")
	fs.StringVar(&c.dur, "durability", "fsync", "full | fsync | none (lab default fsync: see README)")
	fs.BoolVar(&c.quiet, "quiet", false, "less output")
}

func (c *common) cluster(extra func(*ClusterConfig)) (*Cluster, error) {
	if err := os.RemoveAll(c.dir); err != nil {
		return nil, err
	}
	cfg := ClusterConfig{Dir: c.dir, BasePort: c.basePort, ChunkSize: c.chunkSize, NoDedup: c.noDedup,
		Durability: c.dur, Quiet: c.quiet}
	if extra != nil {
		extra(&cfg)
	}
	return NewCluster(cfg)
}

// Main dispatches `gfs lab <experiment>`.
func Main(args []string) error {
	if len(args) == 0 {
		fmt.Print(labUsage)
		return nil
	}
	name, args := args[0], args[1:]
	go func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		<-ch
		fmt.Fprintln(os.Stderr, "\nlab: stopping every cluster and workload process")
		killAll()
		os.Exit(130)
	}()
	fs := flag.NewFlagSet("lab "+name, flag.ExitOnError)
	var c common
	c.register(fs, "run/"+name)
	switch name {
	case "up":
		fs.Parse(args)
		return up(&c)
	case "demo":
		fs.Parse(args)
		return demo(&c)
	case "crashtest":
		return crashtest(&c, fs, args)
	case "chaos":
		return chaos(&c, fs, args)
	case "failover":
		return failover(&c, fs, args)
	case "recovery":
		return recovery(&c, fs, args)
	case "rereplicate":
		return rereplicate(&c, fs, args)
	case "bench":
		return bench(&c, fs, args)
	}
	fmt.Print(labUsage)
	return fmt.Errorf("unknown experiment %q", name)
}

func up(c *common) error {
	cl, err := c.cluster(nil)
	if err != nil {
		return err
	}
	ctx := context.Background()
	if err := cl.Start(ctx); err != nil {
		cl.Stop()
		return err
	}
	_, leader, _ := cl.Leader(ctx)
	fmt.Printf("\ncluster up in %s (logs in %s/logs); leader %s\n", c.dir, c.dir, leader.Name)
	fmt.Printf("  export GFS_MASTERS=%s\n", strings.Join(cl.MasterAddrs(), ","))
	fmt.Println("  then: gfs status | gfs create /f | gfs append /f hello | gfs read /f")
	fmt.Println("Ctrl-C stops the cluster.")
	select {} // the signal handler in Main stops the cluster
}

// stopOnSignal returns the experiment's context (Ctrl-C is handled in Main).
func stopOnSignal() (context.Context, context.CancelFunc) {
	return context.WithCancel(context.Background())
}

func since(t time.Time) float64 { return float64(time.Since(t).Microseconds()) / 1000 }
