// Package verify checks the stored records against the clients' durable
// request logs. It reads raw chunk bytes from every replica, independently of
// the master's view of which records exist.
//
// Invariants:
//
//	I1  every acknowledged request appears exactly once, where it was acknowledged
//	I2  no request appears more than once (acknowledged or not)
//	I3  every record matches a logged client intent (path, length, SHA-256)
//	I4  all replicas of a chunk hold identical bytes and parse cleanly
//	I5  all metadata replicas have the same state at the same applied index
//	I6  no unfinished (PENDING/ABORTED) operations remain after recovery
package verify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"gfs/internal/client"
	"gfs/internal/master"
	"gfs/internal/netx"
	"gfs/internal/record"
	pb "gfs/proto/gfspb"
)

// Config configures a verification run.
type Config struct {
	Masters     []string
	LogDirs     []string      // directories holding client-*.log files (searched recursively)
	Quiesce     time.Duration // how long to wait for recovery to finish
	Replication int           // also wait for full replication (0 = do not wait)
}

// Report is the verification outcome.
type Report struct {
	OK         bool           `json:"ok"`
	Violations map[string]int `json:"violations"` // per invariant
	Examples   []string       `json:"examples"`   // first few violation messages

	Files           int    `json:"files"`
	Chunks          int    `json:"chunks"`
	ReplicasRead    int    `json:"replicas_read"`
	Records         int    `json:"records"`
	Pads            int    `json:"pads"`
	Clients         int    `json:"clients"`
	Intents         int    `json:"intents"`
	Acked           int    `json:"acked"`
	AckedViaDedup   int    `json:"acked_via_dedup"`
	UnackedPresent  int    `json:"unacked_present"` // logged intent without ack, stored once
	UnackedAbsent   int    `json:"unacked_absent"`  // logged intent without ack, not stored
	Duplicates      int    `json:"duplicates"`      // extra copies beyond the first
	MetadataIndex   uint64 `json:"metadata_index"`
	MetadataHash    string `json:"metadata_hash"`
	UnderReplicated int    `json:"under_replicated"`
	// Orphans are chunk copies still on disk on a server that is no longer in
	// the chunk's replica set. They are never read; heartbeat garbage
	// collection deletes them. Reported for information, not a violation.
	Orphans       int   `json:"orphans"`
	QuiesceWaitMs int64 `json:"quiesce_wait_ms"`
}

func (r *Report) violate(inv, format string, args ...interface{}) {
	r.Violations[inv]++
	if len(r.Examples) < 40 {
		r.Examples = append(r.Examples, inv+": "+fmt.Sprintf(format, args...))
	}
}

type occurrence struct {
	path   string
	chunk  uint64
	offset uint64
	length uint32
	sha    string
}

type intent struct {
	path  string
	len   uint32
	sha   string
	acked *client.LogEntry
}

// Run waits for the cluster to quiesce and checks every invariant.
func Run(ctx context.Context, cfg Config) (*Report, error) {
	if cfg.Quiesce == 0 {
		cfg.Quiesce = 30 * time.Second
	}
	pool := netx.NewPool()
	defer pool.Close()
	rep := &Report{Violations: map[string]int{"I1": 0, "I2": 0, "I3": 0, "I4": 0, "I5": 0, "I6": 0}}

	// 1. Quiesce: recovery done, metadata replicas caught up.
	start := time.Now()
	var statuses map[string]*pb.StatusResponse
	var leader string
	for {
		statuses, leader = Statuses(ctx, pool, cfg.Masters)
		if quiescent(statuses, leader, cfg.Replication) || time.Since(start) > cfg.Quiesce || ctx.Err() != nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	rep.QuiesceWaitMs = time.Since(start).Milliseconds()
	if leader == "" {
		return nil, fmt.Errorf("no ready master leader among %v", cfg.Masters)
	}

	// 2. Metadata from the leader; I5 across all replicas.
	mc, _ := pool.Master(leader)
	dump, err := mc.DumpMetadata(ctx, &pb.DumpRequest{})
	if err != nil {
		return nil, fmt.Errorf("dump: %w", err)
	}
	var st master.State
	if err := json.Unmarshal(dump.StateJson, &st); err != nil {
		return nil, fmt.Errorf("decode metadata: %w", err)
	}
	rep.MetadataIndex, rep.MetadataHash = dump.AppliedIndex, dump.FsmHash
	statuses, _ = Statuses(ctx, pool, cfg.Masters)
	for _, addr := range cfg.Masters {
		s := statuses[addr]
		switch {
		case s == nil:
			rep.violate("I5", "master %s unreachable", addr)
		case s.AppliedIndex != dump.AppliedIndex || s.FsmHash != dump.FsmHash:
			rep.violate("I5", "master %s at index %d hash %.12s, leader at %d hash %.12s",
				s.Id, s.AppliedIndex, s.FsmHash, dump.AppliedIndex, dump.FsmHash)
		}
	}
	if ls := statuses[leader]; ls != nil {
		rep.UnderReplicated = int(ls.UnderReplicated)
	}

	// 3. Raw chunk contents from every replica.
	rep.Files = len(st.Files)
	occ := map[string][]occurrence{}
	handles := make([]uint64, 0, len(st.Chunks))
	for h := range st.Chunks {
		handles = append(handles, h)
	}
	sort.Slice(handles, func(i, j int) bool { return handles[i] < handles[j] })
	for _, h := range handles {
		ch := st.Chunks[h]
		rep.Chunks++
		for _, r := range ch.Open {
			rep.violate("I6", "chunk %d range @%d (%s) still %s", h, r.Offset, record.ReqID(r.ClientID, r.Seq), r.State)
		}
		var first []byte
		firstFrom := ""
		for _, id := range ch.Replicas {
			srv := st.Servers[id]
			if srv == nil {
				rep.violate("I4", "chunk %d replica %s has no address", h, id)
				continue
			}
			data, err := client.ReadRange(ctx, pool, srv.Addr, h, 0, ch.Readable)
			if err != nil {
				rep.violate("I4", "chunk %d replica %s unreadable: %v", h, id, err)
				continue
			}
			rep.ReplicasRead++
			if _, err := record.ParseAll(data, 0); err != nil {
				rep.violate("I4", "chunk %d replica %s does not parse: %v", h, id, err)
				continue
			}
			if first == nil {
				first, firstFrom = data, id
				continue
			}
			if sha256.Sum256(data) != sha256.Sum256(first) {
				rep.violate("I4", "chunk %d replicas %s and %s differ", h, firstFrom, id)
			}
		}
		if first == nil {
			continue
		}
		recs, _ := record.ParseAll(first, 0)
		for _, r := range recs {
			if r.Kind == record.KindPad {
				rep.Pads++
				continue
			}
			rep.Records++
			sum := sha256.Sum256(r.Payload)
			occ[r.ReqID()] = append(occ[r.ReqID()], occurrence{path: ch.Path, chunk: h, offset: r.Offset,
				length: r.Length, sha: hex.EncodeToString(sum[:])})
		}
	}
	for client, sess := range st.Sessions {
		for seq, e := range sess.Entries {
			if e.Status == master.EntryPending {
				rep.violate("I6", "request %s still PENDING", record.ReqID(client, seq))
			}
		}
	}

	// Leftover copies on servers outside the replica set (garbage collection).
	rep.Orphans = countOrphans(ctx, pool, &st)
	for tries := 0; rep.Orphans > 0 && tries < 5; tries++ {
		time.Sleep(1500 * time.Millisecond) // give heartbeat GC a round
		rep.Orphans = countOrphans(ctx, pool, &st)
	}

	// 4. Client logs.
	intents, clients, err := loadLogs(cfg.LogDirs)
	if err != nil {
		return nil, err
	}
	rep.Clients = clients
	rep.Intents = len(intents)

	// 5. Compare.
	for req, in := range intents {
		found := occ[req]
		if in.acked != nil {
			rep.Acked++
			if in.acked.Dedup {
				rep.AckedViaDedup++
			}
			switch {
			case len(found) == 0:
				rep.violate("I1", "acknowledged %s is missing", req)
			case len(found) > 1:
				rep.violate("I1", "acknowledged %s is stored %d times", req, len(found))
			case len(found) == 1 && in.acked.Offset != nil && (found[0].chunk != in.acked.Chunk || found[0].offset != *in.acked.Offset):
				rep.violate("I1", "acknowledged %s at chunk %d @%d but stored at chunk %d @%d",
					req, in.acked.Chunk, *in.acked.Offset, found[0].chunk, found[0].offset)
			}
		} else if len(found) == 0 {
			rep.UnackedAbsent++
		} else {
			rep.UnackedPresent++
		}
	}
	reqs := make([]string, 0, len(occ))
	for req := range occ {
		reqs = append(reqs, req)
	}
	sort.Strings(reqs)
	for _, req := range reqs {
		found := occ[req]
		if len(found) > 1 {
			rep.Duplicates += len(found) - 1
			var where []string
			for _, o := range found {
				where = append(where, fmt.Sprintf("chunk %d @%d", o.chunk, o.offset))
			}
			rep.violate("I2", "%s stored %d times (%s)", req, len(found), strings.Join(where, ", "))
		}
		in, ok := intents[req]
		for _, o := range found {
			switch {
			case !ok:
				rep.violate("I3", "record %s at chunk %d @%d has no client intent", req, o.chunk, o.offset)
			case o.sha != in.sha || o.path != in.path || o.length != in.len:
				rep.violate("I3", "record %s at chunk %d @%d does not match its intent", req, o.chunk, o.offset)
			}
		}
	}

	rep.OK = true
	for _, n := range rep.Violations {
		if n > 0 {
			rep.OK = false
		}
	}
	return rep, nil
}

// countOrphans asks every chunk server which chunks it holds and counts the
// copies that are not part of that chunk's current replica set.
func countOrphans(ctx context.Context, pool *netx.Pool, st *master.State) int {
	n := 0
	for id, srv := range st.Servers {
		cl, err := pool.Chunk(srv.Addr)
		if err != nil {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		cs, err := cl.ChunkStatus(cctx, &pb.ChunkStatusRequest{})
		cancel()
		if err != nil {
			continue
		}
		for _, c := range cs.Chunks {
			ch := st.Chunks[c.Handle]
			if ch == nil {
				n++
				continue
			}
			listed := false
			for _, r := range ch.Replicas {
				listed = listed || r == id
			}
			if !listed {
				n++
			}
		}
	}
	return n
}

func quiescent(statuses map[string]*pb.StatusResponse, leader string, rf int) bool {
	ls := statuses[leader]
	if ls == nil || ls.PendingRanges > 0 || (rf > 0 && ls.UnderReplicated > 0) {
		return false
	}
	for _, s := range statuses {
		if s == nil || s.AppliedIndex != ls.AppliedIndex {
			return false
		}
	}
	return len(statuses) > 0
}

// Statuses queries every master; leader is the address of the ready leader.
func Statuses(ctx context.Context, pool *netx.Pool, masters []string) (map[string]*pb.StatusResponse, string) {
	out := map[string]*pb.StatusResponse{}
	leader := ""
	for _, addr := range masters {
		mc, err := pool.Master(addr)
		if err != nil {
			out[addr] = nil
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		s, err := mc.Status(cctx, &pb.StatusRequest{})
		cancel()
		if err != nil {
			out[addr] = nil
			continue
		}
		out[addr] = s
		if s.Ready {
			leader = addr
		}
	}
	return out, leader
}

func loadLogs(dirs []string) (map[string]*intent, int, error) {
	intents := map[string]*intent{}
	clients := 0
	for _, dir := range dirs {
		err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() || !strings.HasSuffix(path, ".log") || !strings.HasPrefix(info.Name(), "client-") {
				return err
			}
			entries, _, err := client.ReadLog(path)
			if err != nil {
				return err
			}
			clients++
			for i := range entries {
				e := entries[i]
				switch e.T {
				case client.TypeIntent:
					if _, ok := intents[e.Req]; !ok {
						intents[e.Req] = &intent{path: e.Path, len: e.Len, sha: e.SHA}
					}
				case client.TypeAcked:
					if in := intents[e.Req]; in != nil {
						in.acked = &e
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, 0, err
		}
	}
	return intents, clients, nil
}

// Print writes a human-readable summary.
func (r *Report) Print(w *os.File) {
	verdict := "PASS"
	if !r.OK {
		verdict = "FAIL"
	}
	fmt.Fprintf(w, "verification: %s\n", verdict)
	fmt.Fprintf(w, "  metadata   index %d, hash %.16s, %d files, %d chunks, %d under-replicated\n",
		r.MetadataIndex, r.MetadataHash, r.Files, r.Chunks, r.UnderReplicated)
	fmt.Fprintf(w, "  storage    %d replicas read, %d records, %d padding ranges, %d duplicate copies, %d leftover copies not yet garbage-collected\n",
		r.ReplicasRead, r.Records, r.Pads, r.Duplicates, r.Orphans)
	fmt.Fprintf(w, "  clients    %d logs, %d intents, %d acknowledged (%d via dedup), unacked: %d stored once, %d not stored\n",
		r.Clients, r.Intents, r.Acked, r.AckedViaDedup, r.UnackedPresent, r.UnackedAbsent)
	names := map[string]string{
		"I1": "acknowledged requests stored exactly once",
		"I2": "no request stored more than once",
		"I3": "every record matches a client intent",
		"I4": "replicas identical and well-formed",
		"I5": "metadata replicas identical",
		"I6": "no unfinished operations",
	}
	for _, k := range []string{"I1", "I2", "I3", "I4", "I5", "I6"} {
		mark := "ok"
		if r.Violations[k] > 0 {
			mark = fmt.Sprintf("%d VIOLATIONS", r.Violations[k])
		}
		fmt.Fprintf(w, "  %s %-42s %s\n", k, names[k], mark)
	}
	for _, e := range r.Examples {
		fmt.Fprintf(w, "    - %s\n", e)
	}
}
