package lab

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"
)

// ------------------------------------------------------------- failover

// failover repeatedly kills the leader under load and measures (a) the time
// until a new leader is elected and ready, and (b) the client-visible gap:
// from the kill to the first append acknowledged afterwards.
func failover(c *common, fs *flag.FlagSet, args []string) error {
	trials := fs.Int("trials", 20, "leader kills")
	clients := fs.Int("clients", 4, "concurrent clients")
	every := fs.Duration("every", 4*time.Second, "time between kills")
	fs.Parse(args)
	ctx, cancel := stopOnSignal()
	defer cancel()
	cl, err := c.cluster(nil)
	if err != nil {
		return err
	}
	defer cl.Stop()
	if err := cl.Start(ctx); err != nil {
		return err
	}
	csvPath := filepath.Join(cl.Cfg.Dir, "workload.csv")
	logDir := filepath.Join(cl.Cfg.Dir, "clients")
	wl, err := cl.StartWorkload(WorkloadSpec{LogDir: logDir, CSV: csvPath, Clients: *clients,
		Duration: time.Duration(*trials+2) * (*every + 2*time.Second), MinSize: 500, MaxSize: 1500})
	if err != nil {
		return err
	}
	type kill struct {
		at              time.Time
		old, new        string
		elect, firstAck time.Duration
	}
	var kills []kill
	sleepCtx(ctx, 2*time.Second)
	for t := 1; t <= *trials && ctx.Err() == nil; t++ {
		sleepCtx(ctx, *every)
		_, leader, err := cl.Leader(ctx)
		if err != nil {
			continue
		}
		at := time.Now()
		cl.Kill(leader)
		nl, err := cl.WaitLeader(ctx, leader, 30*time.Second)
		if err != nil {
			return err
		}
		k := kill{at: at, old: leader.Name, new: nl.Name, elect: time.Since(at)}
		kills = append(kills, k)
		cl.Logf("kill %d: %s -> %s, new leader ready after %v", t, k.old, k.new, k.elect.Round(time.Millisecond))
		sleepCtx(ctx, time.Second)
		cl.StartNode(leader)
	}
	wl.Stop()

	acks := ackTimes(csvPath)
	out, err := os.Create(filepath.Join(cl.Cfg.Dir, "failover.csv"))
	if err != nil {
		return err
	}
	defer out.Close()
	w := csv.NewWriter(out)
	w.Write([]string{"trial", "old_leader", "new_leader", "election_ms", "first_ack_after_ms"})
	var elect, gap []float64
	for i := range kills {
		k := &kills[i]
		j := sort.Search(len(acks), func(j int) bool { return !acks[j].Before(k.at) })
		if j < len(acks) {
			k.firstAck = acks[j].Sub(k.at)
		}
		elect = append(elect, ms(k.elect))
		gap = append(gap, ms(k.firstAck))
		w.Write([]string{itoa(i + 1), k.old, k.new, fmt.Sprintf("%.1f", ms(k.elect)), fmt.Sprintf("%.1f", ms(k.firstAck))})
	}
	w.Flush()
	fmt.Printf("\nleader failover over %d kills (raft heartbeat timeout 500ms):\n", len(kills))
	fmt.Printf("  new leader ready      %s\n", describe(elect))
	fmt.Printf("  first ack after kill  %s\n", describe(gap))
	rep, err := cl.Verify(ctx, []string{logDir}, time.Minute, 0)
	if err != nil {
		return err
	}
	fmt.Println()
	rep.Print(os.Stdout)
	fmt.Printf("results: %s\n", filepath.Join(cl.Cfg.Dir, "failover.csv"))
	return nil
}

// ------------------------------------------------------------- recovery

// recovery leaves N appends unfinished (clients that vanished), kills the
// leader, and measures how long the new leader takes to resolve them all.
// mode "reserve": ranges reserved, nothing written -> abort + pad.
// mode "write":   records on every replica, never committed -> roll forward.
func recovery(c *common, fs *flag.FlagSet, args []string) error {
	sizes := fs.String("pending", "10,50,100,250,500", "numbers of unfinished appends")
	modes := fs.String("modes", "reserve,write", "unfinished-append kinds")
	fs.Parse(args)
	ctx, cancel := stopOnSignal()
	defer cancel()
	root := c.dir
	os.RemoveAll(root)
	os.MkdirAll(root, 0o755)
	out, err := os.Create(filepath.Join(root, "recovery.csv"))
	if err != nil {
		return err
	}
	defer out.Close()
	w := csv.NewWriter(out)
	w.Write([]string{"mode", "pending", "election_ms", "resolve_ms", "rolled_forward", "aborted", "padded", "verify_ok"})
	fmt.Printf("%-8s %8s %12s %12s %10s %8s %8s %8s\n", "mode", "pending", "election", "resolve", "forward", "aborted", "padded", "verify")
	for _, mode := range splitNames(*modes) {
		for _, s := range splitNames(*sizes) {
			n, _ := strconv.Atoi(s)
			sub := *c
			sub.dir = filepath.Join(root, fmt.Sprintf("%s-%d", mode, n))
			sub.quiet = true
			// Pending timeout of an hour: only the new leader's election sweep
			// resolves the unfinished appends.
			cl, err := sub.cluster(func(cc *ClusterConfig) {
				cc.PendingTimeout = time.Hour
				cc.SweepOnElection = true
			})
			if err != nil {
				return err
			}
			if err := cl.Start(ctx); err != nil {
				cl.Stop()
				return err
			}
			clients := 10
			if n < clients {
				clients = n
			}
			logDir := filepath.Join(cl.Cfg.Dir, "clients")
			wl, err := cl.StartWorkload(WorkloadSpec{LogDir: logDir, Clients: clients, Appends: n / clients,
				Abandon: mode, MinSize: 500, MaxSize: 1500})
			if err != nil {
				cl.Stop()
				return err
			}
			wl.Wait()
			_, leader, err := cl.Leader(ctx)
			if err != nil {
				cl.Stop()
				return err
			}
			t0 := time.Now()
			cl.Kill(leader)
			nl, err := cl.WaitLeader(ctx, leader, 30*time.Second)
			if err != nil {
				cl.Stop()
				return err
			}
			elect := time.Since(t0)
			cl.StartNode(leader)
			var resolve time.Duration
			var counters map[string]uint64
			for time.Since(t0) < 5*time.Minute {
				st, n2, err := cl.Leader(ctx)
				if err == nil && st.PendingRanges == 0 && n2 == nl {
					resolve = time.Since(t0) - elect
					counters = st.Counters
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			rep, err := cl.Verify(ctx, []string{logDir}, 30*time.Second, 0)
			ok := err == nil && rep.OK
			fmt.Printf("%-8s %8d %10.0fms %10.0fms %10d %8d %8d %8s\n", mode, n, ms(elect), ms(resolve),
				counters["roll_forward"], counters["abort"], counters["padded"], verdict(ok))
			w.Write([]string{mode, itoa(n), fmt.Sprintf("%.1f", ms(elect)), fmt.Sprintf("%.1f", ms(resolve)),
				strconv.FormatUint(counters["roll_forward"], 10), strconv.FormatUint(counters["abort"], 10),
				strconv.FormatUint(counters["padded"], 10), strconv.FormatBool(ok)})
			w.Flush()
			cl.Stop()
		}
	}
	fmt.Printf("results: %s\n", filepath.Join(root, "recovery.csv"))
	return nil
}

// --------------------------------------------------------- rereplicate

// rereplicate writes data, kills one chunk server for good and measures how
// long the master takes to restore three replicas of every chunk.
func rereplicate(c *common, fs *flag.FlagSet, args []string) error {
	sizes := fs.String("mb", "8,32,64", "megabytes of data to write before the failure")
	fs.Parse(args)
	ctx, cancel := stopOnSignal()
	defer cancel()
	root := c.dir
	os.RemoveAll(root)
	os.MkdirAll(root, 0o755)
	out, err := os.Create(filepath.Join(root, "rereplicate.csv"))
	if err != nil {
		return err
	}
	defer out.Close()
	w := csv.NewWriter(out)
	w.Write([]string{"mb", "chunks", "victim_chunks", "detect_ms", "restore_ms", "rereplicated", "verify_ok"})
	fmt.Printf("%6s %8s %14s %10s %12s %14s %8s\n", "MB", "chunks", "lost replicas", "detect", "restored", "copies made", "verify")
	for _, s := range splitNames(*sizes) {
		mb, _ := strconv.Atoi(s)
		sub := *c
		sub.dir = filepath.Join(root, fmt.Sprintf("mb-%d", mb))
		sub.quiet = true
		cl, err := sub.cluster(nil)
		if err != nil {
			return err
		}
		if err := cl.Start(ctx); err != nil {
			cl.Stop()
			return err
		}
		logDir := filepath.Join(cl.Cfg.Dir, "clients")
		const size = 8000
		perClient := mb << 20 / size / 8
		wl, err := cl.StartWorkload(WorkloadSpec{LogDir: logDir, Clients: 8, Appends: perClient,
			MinSize: size, MaxSize: size})
		if err != nil {
			cl.Stop()
			return err
		}
		wl.Wait()
		st, _, _ := cl.Leader(ctx)
		chunks := st.Chunks
		// Kill the chunk server holding the most chunks.
		victim, most := cl.Chunks[0], -1
		for _, n := range cl.Chunks {
			if k := countChunks(ctx, cl, n); k > most {
				victim, most = n, k
			}
		}
		t0 := time.Now()
		cl.Kill(victim)
		var detect, restore time.Duration
		var copies uint64
		for time.Since(t0) < 10*time.Minute {
			st, _, err := cl.Leader(ctx)
			if err == nil {
				for _, srv := range st.Servers {
					if srv.Id == victim.Name && !srv.Alive && detect == 0 {
						detect = time.Since(t0)
					}
				}
				if detect > 0 && st.UnderReplicated == 0 {
					restore = time.Since(t0)
					copies = st.Counters["rereplicated"]
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		rep, err := cl.Verify(ctx, []string{logDir}, 30*time.Second, 0)
		ok := err == nil && rep.OK
		fmt.Printf("%6d %8d %14d %8.0fms %10.0fms %14d %8s\n", mb, chunks, most, ms(detect), ms(restore), copies, verdict(ok))
		w.Write([]string{itoa(mb), strconv.FormatUint(chunks, 10), itoa(most), fmt.Sprintf("%.1f", ms(detect)),
			fmt.Sprintf("%.1f", ms(restore)), strconv.FormatUint(copies, 10), strconv.FormatBool(ok)})
		w.Flush()
		cl.Stop()
	}
	fmt.Printf("results: %s\n", filepath.Join(root, "rereplicate.csv"))
	return nil
}

func countChunks(ctx context.Context, cl *Cluster, n *Node) int {
	cc, err := cl.Pool.Chunk(n.GRPC)
	if err != nil {
		return 0
	}
	cctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	st, err := cc.ChunkStatus(cctx, nil)
	if err != nil {
		return 0
	}
	return len(st.Chunks)
}

// ---------------------------------------------------------------- bench

// bench measures throughput and latency for a range of client counts and
// record sizes, with a per-phase latency breakdown (prepare/write/commit).
func bench(c *common, fs *flag.FlagSet, args []string) error {
	clientsList := fs.String("clients", "1,2,4,8,16,32", "client counts")
	sizesList := fs.String("sizes", "1024", "payload sizes in bytes")
	dur := fs.Duration("duration", 10*time.Second, "time per data point")
	tag := fs.String("tag", "", "label for this run in the CSV (default: durability mode)")
	fs.Parse(args)
	if *tag == "" {
		*tag = c.dur
		if c.noDedup {
			*tag += "-nodedup"
		}
	}
	ctx, cancel := stopOnSignal()
	defer cancel()
	cl, err := c.cluster(func(cc *ClusterConfig) { cc.ChunkSize = 64 << 20 })
	if err != nil {
		return err
	}
	defer cl.Stop()
	if err := cl.Start(ctx); err != nil {
		return err
	}
	outPath := filepath.Join(cl.Cfg.Dir, "bench.csv")
	out, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer out.Close()
	w := csv.NewWriter(out)
	w.Write([]string{"tag", "clients", "size", "appends", "throughput_per_s", "mb_per_s", "p50_ms", "p95_ms", "p99_ms",
		"prepare_ms", "write_ms", "commit_ms"})
	fmt.Printf("%-12s %7s %7s %9s %10s %8s %8s %8s %8s %9s %8s %8s\n", "tag", "clients", "size", "appends", "appends/s",
		"MB/s", "p50", "p95", "p99", "prepare", "write", "commit")
	run := 0
	for _, sz := range splitNames(*sizesList) {
		size, _ := strconv.Atoi(sz)
		for _, cs := range splitNames(*clientsList) {
			n, _ := strconv.Atoi(cs)
			run++
			csvPath := filepath.Join(cl.Cfg.Dir, fmt.Sprintf("run-%02d.csv", run))
			wl, err := cl.StartWorkload(WorkloadSpec{LogDir: filepath.Join(cl.Cfg.Dir, "clients", fmt.Sprintf("run-%02d", run)),
				CSV: csvPath, Clients: n, Duration: *dur, MinSize: size, MaxSize: size,
				Files: []string{"/b/0", "/b/1", "/b/2", "/b/3"}})
			if err != nil {
				return err
			}
			wl.Wait()
			s := latencyStats(csvPath)
			tput := float64(s.n) / dur.Seconds()
			fmt.Printf("%-12s %7d %7d %9d %10.0f %8.2f %7.1fms %7.1fms %7.1fms %8.1fms %7.1fms %7.1fms\n", *tag, n, size, s.n, tput,
				tput*float64(size)/(1<<20), s.p50, s.p95, s.p99, s.prep, s.write, s.commit)
			w.Write([]string{*tag, itoa(n), itoa(size), itoa(s.n), fmt.Sprintf("%.1f", tput),
				fmt.Sprintf("%.3f", tput*float64(size)/(1<<20)), f1(s.p50), f1(s.p95), f1(s.p99), f1(s.prep), f1(s.write), f1(s.commit)})
			w.Flush()
		}
	}
	fmt.Printf("results: %s\n", outPath)
	return nil
}

type latStats struct {
	n                   int
	p50, p95, p99       float64
	prep, write, commit float64
}

func latencyStats(path string) latStats {
	f, err := os.Open(path)
	if err != nil {
		return latStats{}
	}
	defer f.Close()
	rows, _ := csv.NewReader(f).ReadAll()
	var lat []float64
	var s latStats
	for i, r := range rows {
		if i == 0 || len(r) < 15 || r[14] != "" {
			continue
		}
		lat = append(lat, usToMs(r[9]))
		s.prep += usToMs(r[10])
		s.write += usToMs(r[11])
		s.commit += usToMs(r[12])
	}
	s.n = len(lat)
	if s.n == 0 {
		return s
	}
	sort.Float64s(lat)
	s.p50, s.p95, s.p99 = pct(lat, 50), pct(lat, 95), pct(lat, 99)
	s.prep /= float64(s.n)
	s.write /= float64(s.n)
	s.commit /= float64(s.n)
	return s
}

// ackTimes returns the completion times of acknowledged appends, sorted.
func ackTimes(path string) []time.Time {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	rows, _ := csv.NewReader(f).ReadAll()
	var out []time.Time
	for i, r := range rows {
		if i == 0 || len(r) < 15 || r[14] != "" {
			continue
		}
		v, _ := strconv.ParseInt(r[0], 10, 64)
		out = append(out, time.UnixMilli(v))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Before(out[j]) })
	return out
}

func usToMs(s string) float64 {
	v, _ := strconv.ParseFloat(s, 64)
	return v / 1000
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p / 100)
	return sorted[i]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func f1(v float64) string { return fmt.Sprintf("%.2f", v) }

func describe(v []float64) string {
	if len(v) == 0 {
		return "no data"
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	sum := 0.0
	for _, x := range s {
		sum += x
	}
	return fmt.Sprintf("mean %.0fms  median %.0fms  p95 %.0fms  min %.0fms  max %.0fms",
		sum/float64(len(s)), pct(s, 50), pct(s, 95), s[0], s[len(s)-1])
}
