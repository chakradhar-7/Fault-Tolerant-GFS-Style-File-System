package lab

import (
	"encoding/csv"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"
)

// outage is a fault in effect until `until`.
type outage struct {
	node  *Node
	kind  string
	until time.Time
}

// chaos runs a continuous workload while a nemesis injects random faults:
// process kills, pauses (SIGSTOP), leader partitions, armed crash points and
// client crashes. At the end every fault is healed and the verifier runs.
func chaos(c *common, fs *flag.FlagSet, args []string) error {
	duration := fs.Duration("duration", 2*time.Minute, "how long to inject faults")
	clients := fs.Int("clients", 8, "concurrent clients")
	minGap := fs.Duration("min-gap", time.Second, "minimum time between faults")
	maxGap := fs.Duration("max-gap", 4*time.Second, "maximum time between faults")
	seed := fs.Int64("seed", time.Now().UnixNano(), "random seed")
	fs.Parse(args)
	rng := rand.New(rand.NewSource(*seed))

	ctx, cancel := stopOnSignal()
	defer cancel()
	cl, err := c.cluster(func(cc *ClusterConfig) { cc.PendingTimeout = 2 * time.Second })
	if err != nil {
		return err
	}
	defer cl.Stop()
	if err := cl.Start(ctx); err != nil {
		return err
	}
	logDir := filepath.Join(cl.Cfg.Dir, "clients")
	files := []string{"/q/0", "/q/1", "/q/2", "/q/3", "/q/4", "/q/5", "/q/6", "/q/7"}
	spec := WorkloadSpec{LogDir: logDir, CSV: filepath.Join(cl.Cfg.Dir, "workload.csv"), Clients: *clients,
		Duration: *duration, Files: files}
	wl, err := cl.StartWorkload(spec)
	if err != nil {
		return err
	}
	ef, err := os.Create(filepath.Join(cl.Cfg.Dir, "events.csv"))
	if err != nil {
		return err
	}
	defer ef.Close()
	events := csv.NewWriter(ef)
	events.Write([]string{"t_ms", "fault", "node", "duration_ms"})
	start := time.Now()
	counts := map[string]int{}
	event := func(kind, node string, d time.Duration) {
		counts[kind]++
		events.Write([]string{itoa(int(time.Since(start).Milliseconds())), kind, node, itoa(int(d.Milliseconds()))})
		events.Flush()
		cl.Logf("fault %-18s %-5s for %v", kind, node, d.Round(100*time.Millisecond))
	}
	fmt.Printf("chaos: %v of random faults (seed %d), %d clients; events in %s/events.csv\n", *duration, *seed, *clients, cl.Cfg.Dir)

	var active []outage
	deadline := start.Add(*duration)
	clientRestarts := 0
	for time.Now().Before(deadline) && ctx.Err() == nil {
		sleepCtx(ctx, *minGap+time.Duration(rng.Int63n(int64(*maxGap-*minGap)+1)))
		now := time.Now()

		// Heal expired outages; restart processes killed by crash points.
		var still []outage
		for _, o := range active {
			if now.Before(o.until) {
				still = append(still, o)
				continue
			}
			switch o.kind {
			case "kill-leader", "kill-master", "kill-chunkserver":
				cl.StartNode(o.node)
			case "pause-master", "pause-chunkserver":
				cl.Resume(o.node)
			case "partition-leader":
				cl.Heal(ctx)
			}
		}
		active = still
		busy := map[*Node]bool{}
		for _, o := range active {
			busy[o.node] = true
		}
		for _, n := range cl.Nodes() {
			if !n.Running() && !busy[n] {
				event("crashpoint-fired", n.Name, 0)
				cl.StartNode(n)
			}
		}
		select {
		case <-wl.Done():
			// The workload was killed by a client fault: resume it.
			if left := time.Until(deadline); left > time.Second {
				spec.Resume, spec.Duration = true, left
				clientRestarts++
				if wl, err = cl.StartWorkload(spec); err != nil {
					return err
				}
			}
		default:
		}

		mastersOut, chunksOut := 0, 0
		for _, o := range active {
			if o.node.Kind == "master" {
				mastersOut++
			} else {
				chunksOut++
			}
		}
		d := time.Duration(1000+rng.Intn(3000)) * time.Millisecond
		_, leader, lerr := cl.Leader(ctx)
		pickChunk := func() *Node {
			for tries := 0; tries < 10; tries++ {
				n := cl.Chunks[rng.Intn(len(cl.Chunks))]
				if !busy[n] && n.Running() {
					return n
				}
			}
			return nil
		}
		switch f := []string{"kill-leader", "kill-master", "pause-master", "partition-leader", "crashpoint-leader",
			"kill-chunkserver", "pause-chunkserver", "crashpoint-chunkserver", "kill-client"}[rng.Intn(9)]; f {
		case "kill-leader", "pause-master", "partition-leader", "crashpoint-leader":
			if mastersOut > 0 || lerr != nil {
				continue
			}
			switch f {
			case "kill-leader":
				cl.Kill(leader)
			case "pause-master":
				cl.Pause(leader)
			case "partition-leader":
				cl.Partition(ctx, leader)
			case "crashpoint-leader":
				p := []string{"M1", "M2", "M3", "M4", "R1"}[rng.Intn(5)]
				cl.Arm(ctx, leader, p, rng.Intn(3))
				event("armed-"+p, leader.Name, 0)
				continue
			}
			active = append(active, outage{leader, f, now.Add(d)})
			event(f, leader.Name, d)
		case "kill-master":
			if mastersOut > 0 {
				continue
			}
			n := cl.Masters[rng.Intn(len(cl.Masters))]
			cl.Kill(n)
			active = append(active, outage{n, f, now.Add(d)})
			event(f, n.Name, d)
		case "kill-chunkserver", "pause-chunkserver", "crashpoint-chunkserver":
			n := pickChunk()
			if chunksOut >= 2 || n == nil {
				continue
			}
			switch f {
			case "kill-chunkserver":
				cl.Kill(n)
			case "pause-chunkserver":
				cl.Pause(n)
			case "crashpoint-chunkserver":
				p := []string{"P1", "P2", "S1"}[rng.Intn(3)]
				cl.Arm(ctx, n, p, rng.Intn(3))
				event("armed-"+p, n.Name, 0)
				continue
			}
			active = append(active, outage{n, f, now.Add(d)})
			event(f, n.Name, d)
		case "kill-client":
			wl.cmd.Process.Kill()
			<-wl.Done()
			event(f, "client", 0)
			if left := time.Until(deadline); left > time.Second {
				spec.Resume, spec.Duration = true, left
				clientRestarts++
				if wl, err = cl.StartWorkload(spec); err != nil {
					return err
				}
			}
		}
	}

	fmt.Println("chaos: healing every fault and letting recovery finish")
	<-wl.Done()
	for _, o := range active {
		cl.Resume(o.node)
	}
	cl.Heal(ctx)
	for _, n := range cl.Nodes() {
		for _, p := range []string{"M1", "M2", "M3", "M4", "R1", "P1", "P2", "S1"} {
			if n.Running() {
				cl.Disarm(ctx, n, p)
			}
		}
	}
	cl.RestartDead()
	if err := cl.WaitHealthy(ctx, time.Minute); err != nil {
		return err
	}
	rep, err := cl.Verify(ctx, []string{logDir}, 2*time.Minute, 3)
	if err != nil {
		return err
	}
	acked, maxLat := csvStats(spec.CSV)
	fmt.Printf("\nfaults injected:")
	for _, k := range sortedKeys(counts) {
		fmt.Printf(" %s=%d", k, counts[k])
	}
	fmt.Printf("\nclient restarts: %d, appends acknowledged: %d, worst latency: %v\n\n", clientRestarts, acked, maxLat.Round(time.Millisecond))
	rep.Print(os.Stdout)
	writeJSON(filepath.Join(cl.Cfg.Dir, "report.json"), map[string]interface{}{
		"seed": *seed, "duration_s": duration.Seconds(), "faults": counts, "client_restarts": clientRestarts,
		"acked": acked, "max_latency_ms": maxLat.Milliseconds(), "verify": rep,
	})
	if !rep.OK {
		return fmt.Errorf("verification failed")
	}
	return nil
}
