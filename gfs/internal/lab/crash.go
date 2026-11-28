package lab

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"gfs/internal/client"
	"gfs/internal/verify"
)

// CrashPoint is a named place where a process is killed.
type CrashPoint struct {
	Name   string
	Target string // "leader", "chunkserver" or "client"
	Desc   string
}

// CrashPoints lists every crash point compiled into the binaries.
var CrashPoints = []CrashPoint{
	{"M1", "leader", "master: request received, before the PENDING reservation is committed"},
	{"M2", "leader", "master: PENDING committed (metadata updated), chunks not yet written"},
	{"M3", "leader", "master: chunks written, before the COMMIT is proposed"},
	{"M4", "leader", "master: COMMIT committed, before replying to the client"},
	{"R1", "leader", "recovery: ABORT committed, before padding is written (client abandons via C4)"},
	{"P1", "chunkserver", "primary: written locally, before forwarding to secondaries"},
	{"P2", "chunkserver", "primary: durable on every replica, before replying"},
	{"S1", "chunkserver", "secondary: crashes mid-write, leaving a torn record"},
	{"C1", "client", "client: intent logged, before the first request is sent"},
	{"C2", "client", "client: acknowledged, before the ACK reaches its log"},
	{"C3", "client", "client: chunks written, before COMMIT is sent"},
	{"C4", "client", "client: range reserved, before the data is written"},
}

func findPoint(name string) (CrashPoint, bool) {
	for _, p := range CrashPoints {
		if p.Name == name {
			return p, true
		}
	}
	return CrashPoint{}, false
}

// monitor restarts nodes that die while fn runs and reports which ones died.
type monitor struct {
	c      *Cluster
	died   map[string]int
	diedAt map[string]time.Time
	delay  func() time.Duration
}

func newMonitor(c *Cluster) *monitor {
	return &monitor{c: c, died: map[string]int{}, diedAt: map[string]time.Time{},
		delay: func() time.Duration { return time.Duration(300+rand.Intn(1200)) * time.Millisecond }}
}

// watch polls until done is closed, restarting crashed nodes after a delay.
func (m *monitor) watch(ctx context.Context, done <-chan struct{}) {
	pendingRestart := map[*Node]time.Time{}
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-t.C:
		}
		now := time.Now()
		for _, n := range m.c.Nodes() {
			if n.Running() {
				continue
			}
			if _, ok := pendingRestart[n]; !ok {
				m.died[n.Name]++
				m.diedAt[n.Name] = now
				pendingRestart[n] = now.Add(m.delay())
				m.c.Logf("  %s crashed; restarting soon", n.Name)
			}
		}
		for n, at := range pendingRestart {
			if now.After(at) {
				m.c.StartNode(n)
				delete(pendingRestart, n)
			}
		}
	}
}

type trialResult struct {
	Point      string
	Trial      int
	Triggered  bool
	Crashed    string
	Acked      int64
	MaxLatency time.Duration
	Report     *verify.Report
	Elapsed    time.Duration
}

func crashtest(c *common, fs *flag.FlagSet, args []string) error {
	pointsFlag := fs.String("points", "M1,M2,M3,M4,R1,P1,P2,S1,C1,C2,C3,C4", "crash points to test")
	trials := fs.Int("trials", 10, "trials per crash point")
	clients := fs.Int("clients", 4, "concurrent clients per trial")
	appends := fs.Int("appends", 10, "appends per client per trial")
	out := fs.String("out", "", "results CSV (default <dir>/crashtest.csv)")
	fs.Parse(args)
	if *out == "" {
		*out = filepath.Join(c.dir, "crashtest.csv")
	}
	var pts []CrashPoint
	for _, name := range splitNames(*pointsFlag) {
		p, ok := findPoint(name)
		if !ok {
			return fmt.Errorf("unknown crash point %q", name)
		}
		pts = append(pts, p)
	}
	ctx, cancel := stopOnSignal()
	defer cancel()
	root := c.dir
	if err := os.RemoveAll(root); err != nil {
		return err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	f, err := os.Create(*out)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"point", "trial", "triggered", "crashed", "acked", "max_latency_ms", "verify_ok",
		"I1", "I2", "I3", "I4", "I5", "I6", "records", "pads", "duplicates", "acked_via_dedup",
		"unacked_present", "unacked_absent", "elapsed_ms"})

	var all []trialResult
	for _, p := range pts {
		sub := *c
		sub.dir = filepath.Join(root, p.Name)
		cl, err := sub.cluster(func(cc *ClusterConfig) {
			if p.Name == "R1" {
				cc.PendingTimeout = time.Second
			}
		})
		if err != nil {
			return err
		}
		fmt.Printf("\n=== %s: %s ===\n", p.Name, p.Desc)
		if err := cl.Start(ctx); err != nil {
			cl.Stop()
			return err
		}
		for t := 1; t <= *trials && ctx.Err() == nil; t++ {
			res, err := runTrial(ctx, cl, p, t, *clients, *appends)
			if err != nil {
				cl.Stop()
				return fmt.Errorf("%s trial %d: %w", p.Name, t, err)
			}
			all = append(all, *res)
			r := res.Report
			fmt.Printf("  trial %3d  crash=%-5v %-4s  acked %3d  max latency %6.0fms  verify %s  (records %d, pads %d, dedup acks %d, unacked stored %d)\n",
				t, res.Triggered, res.Crashed, res.Acked, float64(res.MaxLatency.Milliseconds()), verdict(r.OK),
				r.Records, r.Pads, r.AckedViaDedup, r.UnackedPresent)
			if !r.OK {
				for _, e := range r.Examples {
					fmt.Println("      ", e)
				}
			}
			w.Write([]string{p.Name, strconv.Itoa(t), strconv.FormatBool(res.Triggered), res.Crashed,
				strconv.FormatInt(res.Acked, 10), strconv.FormatInt(res.MaxLatency.Milliseconds(), 10),
				strconv.FormatBool(r.OK), itoa(r.Violations["I1"]), itoa(r.Violations["I2"]), itoa(r.Violations["I3"]),
				itoa(r.Violations["I4"]), itoa(r.Violations["I5"]), itoa(r.Violations["I6"]), itoa(r.Records),
				itoa(r.Pads), itoa(r.Duplicates), itoa(r.AckedViaDedup), itoa(r.UnackedPresent), itoa(r.UnackedAbsent),
				strconv.FormatInt(res.Elapsed.Milliseconds(), 10)})
			w.Flush()
		}
		cl.Stop()
	}
	printCrashSummary(all)
	fmt.Printf("\nresults: %s\n", *out)
	return nil
}

func runTrial(ctx context.Context, cl *Cluster, p CrashPoint, trial, clients, appends int) (*trialResult, error) {
	start := time.Now()
	res := &trialResult{Point: p.Name, Trial: trial}
	logRoot := filepath.Join(cl.Cfg.Dir, "clients")
	logDir := filepath.Join(logRoot, fmt.Sprintf("trial-%03d", trial))
	csvPath := filepath.Join(cl.Cfg.Dir, fmt.Sprintf("trial-%03d.csv", trial))
	spec := WorkloadSpec{LogDir: logDir, CSV: csvPath, Clients: clients, Appends: appends,
		Files: []string{"/f/0", "/f/1", "/f/2", "/f/3", "/f/4", "/f/5", "/f/6", "/f/7"},
		Out:   filepath.Join(cl.Cfg.Dir, "logs", "workload.log")}

	var armed *Node
	switch p.Target {
	case "leader":
		_, leader, err := cl.Leader(ctx)
		if err != nil {
			return nil, err
		}
		armed = leader
		skip := rand.Intn(5)
		if p.Name == "R1" {
			skip = 0 // only a few aborts happen per trial
		}
		if err := cl.Arm(ctx, leader, p.Name, skip); err != nil {
			return nil, err
		}
		if p.Name == "R1" {
			spec.Fail = "C4=crash:" + strconv.Itoa(rand.Intn(clients*appends/2+1))
		}
	case "chunkserver":
		armed = pickChunkTarget(ctx, cl, p)
		if err := cl.Arm(ctx, armed, p.Name, rand.Intn(3)); err != nil {
			return nil, err
		}
	case "client":
		spec.Fail = p.Name + "=crash:" + strconv.Itoa(rand.Intn(clients*appends/2+1))
	}

	mon := newMonitor(cl)
	tctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	runWorkload := func(spec WorkloadSpec) (bool, error) {
		wl, err := cl.StartWorkload(spec)
		if err != nil {
			return false, err
		}
		go mon.watch(tctx, wl.Done())
		select {
		case <-wl.Done():
		case <-tctx.Done():
			wl.Stop()
			return false, errors.New("trial timed out (liveness failure)")
		}
		return wl.Wait()
	}

	crashed, err := runWorkload(spec)
	if err != nil {
		return nil, err
	}
	if crashed {
		res.Triggered, res.Crashed = true, "client"
		// R1 needs the abandoned reservation to be aborted by recovery first.
		wait := time.Duration(200+rand.Intn(3000)) * time.Millisecond
		if p.Name == "R1" {
			wait = 6 * time.Second
		}
		sleepCtx(tctx, wait)
		spec.Fail, spec.Resume = "", true
		if _, err := runWorkload(spec); err != nil {
			return nil, err
		}
	}
	// A chunk-server point may not have fired (that server never acted as
	// primary/secondary); run more appends to give it the chance.
	for extra := 0; p.Target == "chunkserver" && mon.died[armed.Name] == 0 && extra < 4; extra++ {
		if armed.Running() {
			cl.Disarm(ctx, armed, p.Name)
		}
		armed = pickChunkTarget(ctx, cl, p)
		if err := cl.Arm(ctx, armed, p.Name, 0); err != nil {
			return nil, err
		}
		spec.Resume = true
		spec.Appends += appends
		if _, err := runWorkload(spec); err != nil {
			return nil, err
		}
	}
	if armed != nil {
		if mon.died[armed.Name] > 0 {
			res.Triggered, res.Crashed = true, armed.Name
		} else if armed.Running() {
			cl.Disarm(ctx, armed, p.Name)
		}
	}
	for name := range mon.died {
		if res.Crashed == "" || res.Crashed == "client" {
			res.Crashed = strings.TrimSpace(res.Crashed + " " + name)
		}
	}

	cl.RestartDead()
	if err := cl.WaitHealthy(ctx, 30*time.Second); err != nil {
		return nil, err
	}
	rep, err := cl.Verify(ctx, []string{logRoot}, 30*time.Second, 0)
	if err != nil {
		return nil, err
	}
	res.Report = rep
	res.Acked, res.MaxLatency = csvStats(csvPath)
	res.Elapsed = time.Since(start)
	return res, nil
}

// pickChunkTarget picks the chunk server to arm: primary crash points only
// fire on a server that holds a lease.
func pickChunkTarget(ctx context.Context, cl *Cluster, p CrashPoint) *Node {
	if p.Name == "P1" || p.Name == "P2" {
		if st, _, err := cl.Leader(ctx); err == nil && len(st.LeaseHolders) > 0 {
			if n := cl.Find(st.LeaseHolders[rand.Intn(len(st.LeaseHolders))]); n != nil {
				return n
			}
		}
	}
	return cl.Chunks[rand.Intn(len(cl.Chunks))]
}

// csvStats returns the number of acknowledged appends and the worst latency.
func csvStats(path string) (int64, time.Duration) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0
	}
	defer f.Close()
	rows, _ := csv.NewReader(f).ReadAll()
	var n int64
	var max int64
	for i, r := range rows {
		if i == 0 || len(r) < 15 || r[14] != "" {
			continue
		}
		n++
		if v, _ := strconv.ParseInt(r[9], 10, 64); v > max {
			max = v
		}
	}
	return n, time.Duration(max) * time.Microsecond
}

func printCrashSummary(all []trialResult) {
	type agg struct {
		trials, triggered, failed, dedup, unackedPresent, pads int
		maxLat                                                 time.Duration
	}
	byPoint := map[string]*agg{}
	var order []string
	for _, r := range all {
		a := byPoint[r.Point]
		if a == nil {
			a = &agg{}
			byPoint[r.Point] = a
			order = append(order, r.Point)
		}
		a.trials++
		if r.Triggered {
			a.triggered++
		}
		if !r.Report.OK {
			a.failed++
		}
		if r.MaxLatency > a.maxLat {
			a.maxLat = r.MaxLatency
		}
		a.dedup, a.unackedPresent, a.pads = r.Report.AckedViaDedup, r.Report.UnackedPresent, r.Report.Pads
	}
	fmt.Println("\nsummary (dedup acks / unacked-but-stored / padded ranges are cumulative per point)")
	fmt.Printf("  %-5s %7s %10s %12s %11s %16s %8s %14s\n", "point", "trials", "triggered", "violations", "dedup acks", "unacked stored", "pads", "max latency")
	for _, p := range order {
		a := byPoint[p]
		fmt.Printf("  %-5s %7d %10d %12d %11d %16d %8d %12dms\n", p, a.trials, a.triggered, a.failed, a.dedup,
			a.unackedPresent, a.pads, a.maxLat.Milliseconds())
	}
}

// ---------------------------------------------------------------- demo

func demo(c *common) error {
	ctx, cancel := stopOnSignal()
	defer cancel()
	cl, err := c.cluster(nil)
	if err != nil {
		return err
	}
	defer cl.Stop()
	say := func(f string, a ...interface{}) { fmt.Printf("\n>>> "+f+"\n", a...) }

	mode := "deduplication ON"
	if c.noDedup {
		mode = "deduplication OFF (baseline)"
	}
	say("Starting 3 master replicas (Raft) and 5 chunk servers, %s", mode)
	if err := cl.Start(ctx); err != nil {
		return err
	}
	_, leader, _ := cl.Leader(ctx)
	fmt.Printf("    leader is %s\n", leader.Name)

	logDir := filepath.Join(cl.Cfg.Dir, "clients")
	os.MkdirAll(logDir, 0o755)
	cli, err := client.Open(client.Options{Masters: cl.MasterAddrs(), LogPath: filepath.Join(logDir, "client-demo.log")})
	if err != nil {
		return err
	}
	defer cli.Close()
	if err := cli.Create(ctx, "/demo"); err != nil {
		return err
	}
	say("Appending three records normally")
	for i := 1; i <= 3; i++ {
		r, err := cli.Append(ctx, "/demo", []byte(fmt.Sprintf("record %d", i)))
		if err != nil {
			return err
		}
		fmt.Printf("    %s -> chunk %d offset %d\n", r.ReqID, r.Chunk, r.Offset)
	}

	say("Arming crash point M4 on leader %s: it will crash right AFTER committing the next append, BEFORE replying", leader.Name)
	if err := cl.Arm(ctx, leader, "M4", 0); err != nil {
		return err
	}
	say("Appending \"important record\" (the client logs the request ID first, then sends it)")
	t0 := time.Now()
	r, err := cli.Append(ctx, "/demo", []byte("important record"))
	if err != nil {
		return err
	}
	<-leader.Exited()
	newLeader, _ := cl.WaitLeader(ctx, leader, 10*time.Second)
	fmt.Printf("    %s crashed; %s took over\n", leader.Name, newLeader.Name)
	fmt.Printf("    the client retried %s with the SAME request ID and got: chunk %d offset %d, dedup=%v, after %v\n",
		r.ReqID, r.Chunk, r.Offset, r.Dedup, time.Since(t0).Round(time.Millisecond))

	say("Restarting %s and reading /demo", leader.Name)
	cl.StartNode(leader)
	cl.WaitHealthy(ctx, 30*time.Second)
	recs, err := cli.Read(ctx, "/demo")
	if err != nil {
		return err
	}
	for _, rec := range recs {
		fmt.Printf("    @%-6d %s  %q\n", rec.Offset, rec.ReqID(), rec.Payload)
	}

	say("Running the verifier (raw chunk bytes on every replica vs the client's request log)")
	rep, err := cl.Verify(ctx, []string{logDir}, 30*time.Second, 0)
	if err != nil {
		return err
	}
	rep.Print(os.Stdout)
	return nil
}

// --------------------------------------------------------------- helpers

func splitNames(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func itoa(n int) string { return strconv.Itoa(n) }

func verdict(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func writeJSON(path string, v interface{}) {
	b, _ := json.MarshalIndent(v, "", "  ")
	os.WriteFile(path, b, 0o644)
}

func sortedKeys(m map[string]int) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
