// Command gfs runs every role of the system: master replica, chunk server,
// client commands, the workload generator, the verifier and the lab harness.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"gfs/internal/chunkserver"
	"gfs/internal/client"
	"gfs/internal/durable"
	"gfs/internal/lab"
	"gfs/internal/master"
	"gfs/internal/netx"
	"gfs/internal/verify"
	"gfs/internal/workload"
	pb "gfs/proto/gfspb"
)

const usage = `gfs - GFS-style file system with reliable record append

servers:
  gfs master       --id m1 --grpc ADDR --raft ADDR --dir DIR --peers id=raft=grpc,...
  gfs chunkserver  --id cs1 --listen ADDR --dir DIR --masters a,b,c

client (masters from --masters or $GFS_MASTERS):
  gfs create PATH          gfs append PATH TEXT      gfs read PATH
  gfs ls                   gfs status                gfs dump
  gfs failpoint ADDR NAME [off]   arm (or disarm) a crash point in a server

testing:
  gfs workload   concurrent appending clients with durable request logs
  gfs verify     compare stored records with client logs (invariants I1-I6)
  gfs lab        local cluster + experiments: up, demo, crashtest, chaos,
                 failover, recovery, rereplicate, bench

Run "gfs <command> -h" for flags.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "master":
		err = runMaster(args)
	case "chunkserver":
		err = runChunkserver(args)
	case "create", "append", "read", "ls", "status", "dump", "failpoint":
		err = runClient(cmd, args)
	case "workload":
		err = runWorkload(args)
	case "verify":
		err = runVerify(args)
	case "lab":
		err = lab.Main(args)
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func waitForSignal() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func runMaster(args []string) error {
	fs := flag.NewFlagSet("master", flag.ExitOnError)
	id := fs.String("id", "", "replica ID")
	grpcAddr := fs.String("grpc", "127.0.0.1:17001", "client gRPC address")
	grpcAdv := fs.String("grpc-advertise", "", "advertised client address (default --grpc)")
	raftAddr := fs.String("raft", "127.0.0.1:17101", "Raft address")
	raftAdv := fs.String("raft-advertise", "", "advertised Raft address (default --raft)")
	dir := fs.String("dir", "", "data directory")
	peers := fs.String("peers", "", "all replicas: id=raftaddr=grpcaddr,...")
	chunkSize := fs.Uint64("chunk-size", 64<<20, "chunk size in bytes")
	noDedup := fs.Bool("no-dedup", false, "baseline: disable request deduplication")
	dur := fs.String("durability", "full", "full | fsync | none (see README)")
	pending := fs.Duration("pending-timeout", 3*time.Second, "recovery resolves pending appends older than this")
	dead := fs.Duration("dead-after", 4*time.Second, "chunk server is dead after this much silence")
	leaseDur := fs.Duration("lease", 10*time.Second, "primary lease duration")
	sweep := fs.Bool("sweep-on-election", false, "new leader resolves all earlier pending appends at once")
	fs.Parse(args)
	if *id == "" || *dir == "" || *peers == "" {
		return fmt.Errorf("master needs --id, --dir and --peers")
	}
	mode, err := durable.Parse(*dur)
	if err != nil {
		return err
	}
	ps, err := master.ParsePeers(*peers)
	if err != nil {
		return err
	}
	if *grpcAdv == "" {
		*grpcAdv = *grpcAddr
	}
	if *raftAdv == "" {
		*raftAdv = *raftAddr
	}
	m := master.New(master.Config{
		ID: *id, GRPCBind: *grpcAddr, GRPCAddr: *grpcAdv, RaftBind: *raftAddr, RaftAddr: *raftAdv,
		DataDir: *dir, Peers: ps, ChunkSize: *chunkSize, NoDedup: *noDedup, Durability: mode,
		PendingTimeout: *pending, DeadAfter: *dead, LeaseDuration: *leaseDur, SweepOnElection: *sweep,
	})
	if err := m.Start(); err != nil {
		return err
	}
	waitForSignal()
	m.Stop()
	return nil
}

func runChunkserver(args []string) error {
	fs := flag.NewFlagSet("chunkserver", flag.ExitOnError)
	id := fs.String("id", "", "server ID")
	listen := fs.String("listen", "127.0.0.1:17201", "gRPC address")
	adv := fs.String("advertise", "", "advertised address (default --listen)")
	dir := fs.String("dir", "", "data directory")
	masters := fs.String("masters", "", "master addresses, comma separated")
	dur := fs.String("durability", "full", "full | fsync | none (see README)")
	fs.Parse(args)
	mode, err := durable.Parse(*dur)
	if err != nil {
		return err
	}
	if *id == "" || *dir == "" || *masters == "" {
		return fmt.Errorf("chunkserver needs --id, --dir and --masters")
	}
	if *adv == "" {
		*adv = *listen
	}
	s := chunkserver.New(chunkserver.Config{ID: *id, Bind: *listen, Addr: *adv, DataDir: *dir,
		Masters: splitList(*masters), Durability: mode})
	if err := s.Start(); err != nil {
		return err
	}
	waitForSignal()
	s.Stop()
	return nil
}

func defaultMasters() string {
	if m := os.Getenv("GFS_MASTERS"); m != "" {
		return m
	}
	return "127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003"
}

func runClient(cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	masters := fs.String("masters", defaultMasters(), "master addresses")
	home, _ := os.UserHomeDir()
	logPath := fs.String("log", filepath.Join(home, ".gfs", "client.log"), "client request log")
	verbose := fs.Bool("v", false, "show offsets and request IDs (read)")
	rest := parseInterspersed(fs, args)
	ms := splitList(*masters)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	switch cmd {
	case "status":
		return printStatus(ctx, ms)
	case "failpoint":
		if len(rest) < 2 {
			return fmt.Errorf("usage: gfs failpoint ADDR NAME [off]   (names: M1-M4 R1 on masters, P1 P2 S1 on chunk servers)")
		}
		action := "crash"
		if len(rest) > 2 {
			action = rest[2]
		}
		pool := netx.NewPool()
		defer pool.Close()
		ac, err := pool.Admin(rest[0])
		if err != nil {
			return err
		}
		r, err := ac.ArmFailpoint(ctx, &pb.FailpointRequest{Name: rest[1], Action: action})
		if err != nil {
			return err
		}
		fmt.Printf("%s on %s: %s\n", rest[1], rest[0], r.Code)
		return nil
	case "dump":
		pool := netx.NewPool()
		defer pool.Close()
		_, leader := verify.Statuses(ctx, pool, ms)
		if leader == "" {
			return fmt.Errorf("no leader")
		}
		mc, _ := pool.Master(leader)
		d, err := mc.DumpMetadata(ctx, &pb.DumpRequest{})
		if err != nil {
			return err
		}
		var v interface{}
		json.Unmarshal(d.StateJson, &v)
		out, _ := json.MarshalIndent(v, "", "  ")
		fmt.Println(string(out))
		return nil
	}

	os.MkdirAll(filepath.Dir(*logPath), 0o755)
	cl, err := client.Open(client.Options{Masters: ms, LogPath: *logPath})
	if err != nil {
		return err
	}
	defer cl.Close()
	switch cmd {
	case "create":
		if len(rest) != 1 {
			return fmt.Errorf("usage: gfs create PATH")
		}
		return cl.Create(ctx, rest[0])
	case "ls":
		paths, err := cl.List(ctx)
		for _, p := range paths {
			fmt.Println(p)
		}
		return err
	case "append":
		if len(rest) < 1 {
			return fmt.Errorf("usage: gfs append PATH [TEXT]  (reads stdin without TEXT)")
		}
		var data []byte
		if len(rest) >= 2 {
			data = []byte(strings.Join(rest[1:], " "))
		} else {
			data, _ = io.ReadAll(os.Stdin)
		}
		res, err := cl.Append(ctx, rest[0], data)
		if err != nil {
			return err
		}
		fmt.Printf("appended %s: chunk %d offset %d (attempts %d, dedup %v)\n", res.ReqID, res.Chunk, res.Offset, res.Attempts, res.Dedup)
		return nil
	case "read":
		if len(rest) != 1 {
			return fmt.Errorf("usage: gfs read PATH")
		}
		recs, err := cl.Read(ctx, rest[0])
		for _, r := range recs {
			if *verbose {
				fmt.Printf("@%-8d %s  %q\n", r.Offset, r.ReqID(), r.Payload)
			} else {
				fmt.Printf("%s\n", r.Payload)
			}
		}
		return err
	}
	return nil
}

// parseInterspersed parses flags that may appear before, between or after
// positional arguments, and returns the positional ones.
func parseInterspersed(fs *flag.FlagSet, args []string) []string {
	var pos []string
	for {
		fs.Parse(args)
		args = fs.Args()
		if len(args) == 0 {
			return pos
		}
		pos = append(pos, args[0])
		args = args[1:]
	}
}

func printStatus(ctx context.Context, masters []string) error {
	pool := netx.NewPool()
	defer pool.Close()
	sts, leader := verify.Statuses(ctx, pool, masters)
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "MASTER\tADDR\tSTATE\tTERM\tAPPLIED\tSTATE-HASH\tPENDING")
	for _, a := range masters {
		s := sts[a]
		if s == nil {
			fmt.Fprintf(w, "?\t%s\tunreachable\t\t\t\t\n", a)
			continue
		}
		state := s.State
		if s.Ready {
			state += " (ready)"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%.12s\t%d\n", s.Id, a, state, s.Term, s.AppliedIndex, s.FsmHash, s.PendingRanges)
	}
	w.Flush()
	if ls := sts[leader]; ls != nil {
		fmt.Printf("\nfiles %d, chunks %d, under-replicated %d\n\n", ls.Files, ls.Chunks, ls.UnderReplicated)
		w = tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(w, "CHUNKSERVER\tADDR\tALIVE\tLAST-HEARTBEAT")
		for _, s := range ls.Servers {
			fmt.Fprintf(w, "%s\t%s\t%v\t%dms\n", s.Id, s.Addr, s.Alive, s.LastHeartbeatMs)
		}
		w.Flush()
		var keys []string
		for k := range ls.Counters {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if len(keys) > 0 {
			fmt.Print("\nleader counters:")
			for _, k := range keys {
				fmt.Printf(" %s=%d", k, ls.Counters[k])
			}
			fmt.Println()
		}
	}
	return nil
}

func runWorkload(args []string) error {
	fs := flag.NewFlagSet("workload", flag.ExitOnError)
	masters := fs.String("masters", defaultMasters(), "master addresses")
	logDir := fs.String("logdir", "clientlogs", "directory for client request logs")
	clients := fs.Int("clients", 4, "concurrent clients")
	appends := fs.Int("appends", 100, "requests per client (0 = until --duration)")
	duration := fs.Duration("duration", 0, "stop after this long")
	files := fs.String("files", "/log/a,/log/b", "files to append to")
	minSize := fs.Int("min", 100, "minimum payload bytes")
	maxSize := fs.Int("max", 4000, "maximum payload bytes")
	resume := fs.Bool("resume", false, "first retry unfinished requests from earlier runs")
	abandon := fs.String("abandon", "", "leave appends unfinished: reserve | write (recovery experiments)")
	csvPath := fs.String("csv", "", "per-append results CSV")
	timeout := fs.Duration("timeout", 60*time.Second, "per-append timeout")
	dur := fs.String("durability", "full", "how client request logs are synced: full | fsync | none")
	fs.Parse(args)
	mode, err := durable.Parse(*dur)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() { waitForSignal(); cancel() }()
	sum, err := workload.Run(ctx, workload.Config{
		Masters: splitList(*masters), LogDir: *logDir, Clients: *clients, Files: splitList(*files),
		Appends: *appends, Duration: *duration, MinSize: *minSize, MaxSize: *maxSize, Resume: *resume,
		Abandon: *abandon, CSV: *csvPath, AppendTimeout: *timeout, Durability: mode,
	})
	if sum != nil {
		rate := float64(sum.Acked) / sum.Elapsed.Seconds()
		fmt.Printf("workload: %d acked (%d resumed, %d dedup), %d failed, %d attempts, %.1fs, %.0f appends/s\n",
			sum.Acked, sum.Resumed, sum.Dedup, sum.Failed, sum.Attempts, sum.Elapsed.Seconds(), rate)
	}
	return err
}

func runVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	masters := fs.String("masters", defaultMasters(), "master addresses")
	logDirs := fs.String("logdir", "clientlogs", "client log directories, comma separated")
	quiesce := fs.Duration("quiesce", 30*time.Second, "max wait for recovery to finish")
	rf := fs.Int("rf", 0, "also wait until every chunk has this many live replicas")
	jsonOut := fs.String("json", "", "write the report as JSON here")
	fs.Parse(args)
	rep, err := verify.Run(context.Background(), verify.Config{Masters: splitList(*masters),
		LogDirs: splitList(*logDirs), Quiesce: *quiesce, Replication: *rf})
	if err != nil {
		return err
	}
	rep.Print(os.Stdout)
	if *jsonOut != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		os.WriteFile(*jsonOut, b, 0o644)
	}
	if !rep.OK {
		os.Exit(1)
	}
	return nil
}
