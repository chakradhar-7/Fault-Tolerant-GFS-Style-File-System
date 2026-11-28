package master

import (
	"context"
	"errors"
	"math/rand"
	"sort"
	"sync"
	"time"

	"gfs/internal/failpoint"
	"gfs/internal/record"
	pb "gfs/proto/gfspb"
)

// aliveLocked reports whether a chunk server heartbeated recently. m.mu held.
func (m *Master) aliveLocked(id string, now time.Time) bool {
	t, ok := m.heartbeats[id]
	return ok && now.Sub(t) < m.cfg.DeadAfter
}

// suspect marks a chunk server dead after a failed RPC, so placement and
// leases avoid it at once instead of waiting for its heartbeat to time out.
// Its next heartbeat brings it back.
func (m *Master) suspect(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.aliveLocked(id, time.Now()) {
		m.log.Printf("chunk server %s unreachable; marked suspect", id)
	}
	m.heartbeats[id] = time.Time{}
}

// placement picks n live chunk servers for a new chunk, least loaded first.
// It returns nil when fewer than n servers are alive.
func (m *Master) placement(n int) []string {
	now := time.Now()
	m.mu.Lock()
	var live []string
	for id := range m.heartbeats {
		if m.aliveLocked(id, now) {
			live = append(live, id)
		}
	}
	m.mu.Unlock()
	if len(live) < n {
		return nil
	}
	load := map[string]int{}
	m.fsm.Read(func(s *State) {
		for _, ch := range s.Chunks {
			for _, id := range ch.Replicas {
				load[id]++
			}
		}
	})
	rand.Shuffle(len(live), func(i, j int) { live[i], live[j] = live[j], live[i] })
	sort.SliceStable(live, func(i, j int) bool { return load[live[i]] < load[live[j]] })
	return live[:n]
}

// unhealthyTail returns the file's last chunk if one of its replicas is dead,
// so the next reservation opens a fresh chunk on healthy servers.
func (m *Master) unhealthyTail(path string) uint64 {
	var tail uint64
	var replicas []string
	m.fsm.Read(func(s *State) {
		if f := s.Files[path]; f != nil && len(f.Chunks) > 0 {
			ch := s.Chunks[f.Chunks[len(f.Chunks)-1]]
			if !ch.Sealed {
				tail = ch.Handle
				replicas = append(replicas, ch.Replicas...)
			}
		}
	})
	if tail == 0 {
		return 0
	}
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range replicas {
		if !m.aliveLocked(id, now) {
			return tail
		}
	}
	return 0
}

func (m *Master) addrs() map[string]string {
	out := map[string]string{}
	m.fsm.Read(func(s *State) {
		for id, srv := range s.Servers {
			out[id] = srv.Addr
		}
	})
	return out
}

// ensureLease makes sure one live replica of the reservation holds a primary
// lease for the chunk and returns the primary and secondary addresses.
//
// Safety does not depend on the lease being exclusive: the master assigns
// offsets, ranges never overlap, and chunk servers make writes idempotent per
// request attempt. So a new leader can grant leases at once after failover.
func (m *Master) ensureLease(ctx context.Context, handle, version uint64, replicas []string) (string, []string, error) {
	addrs := m.addrs()
	secondariesOf := func(primary string) []string {
		var out []string
		for _, id := range replicas {
			if id != primary {
				out = append(out, addrs[id])
			}
		}
		return out
	}
	now := time.Now()
	m.mu.Lock()
	l, ok := m.leases[handle]
	if ok && l.expiry.Sub(now) > m.cfg.LeaseDuration/2 && m.aliveLocked(l.primary, now) && contains(replicas, l.primary) {
		m.mu.Unlock()
		return addrs[l.primary], secondariesOf(l.primary), nil
	}
	var candidates []string
	if ok && contains(replicas, l.primary) && m.aliveLocked(l.primary, now) {
		candidates = append(candidates, l.primary)
	}
	for _, id := range replicas {
		if m.aliveLocked(id, now) && !contains(candidates, id) {
			candidates = append(candidates, id)
		}
	}
	m.mu.Unlock()

	for _, id := range candidates {
		cl, err := m.pool.Chunk(addrs[id])
		if err != nil {
			continue
		}
		start := time.Now()
		cctx, cancel := context.WithTimeout(ctx, time.Second)
		resp, err := cl.GrantLease(cctx, &pb.LeaseRequest{Chunk: handle, Version: version, DurationMs: m.cfg.LeaseDuration.Milliseconds()})
		cancel()
		if err == nil && resp.Code == pb.Code_OK {
			m.mu.Lock()
			m.leases[handle] = lease{primary: id, expiry: start.Add(m.cfg.LeaseDuration)}
			m.mu.Unlock()
			return addrs[id], secondariesOf(id), nil
		}
		if err != nil {
			m.suspect(id)
		}
	}
	return "", nil, errors.New("no live replica accepted the lease")
}

// ---------------------------------------------------------- reconciler

// reconcileLoop resolves ranges left PENDING longer than PendingTimeout (the
// client crashed or gave up) and finishes ABORTED ranges that still need
// padding (a leader crashed between the abort and the padding).
func (m *Master) reconcileLoop(gen uint64) {
	t := time.NewTicker(250 * time.Millisecond)
	defer t.Stop()
	for range t.C {
		if !m.stillLeader(gen) {
			return
		}
		now := time.Now().UnixMilli()
		limit := m.cfg.PendingTimeout.Milliseconds()
		sweepBefore := int64(0)
		if m.cfg.SweepOnElection {
			m.mu.Lock()
			sweepBefore = m.leaderSince.UnixMilli()
			m.mu.Unlock()
		}
		var work []rangeKey
		m.fsm.Read(func(s *State) {
			for h, ch := range s.Chunks {
				for _, r := range ch.Open {
					if r.State == RangeAborted || (r.State == RangePending && (now-r.CreatedAt > limit || r.CreatedAt < sweepBefore)) {
						work = append(work, rangeKey{h, r.Offset})
					}
				}
			}
		})
		if len(work) == 0 {
			continue
		}
		sem := make(chan struct{}, 16)
		var wg sync.WaitGroup
		for _, k := range work {
			unlock, ok := m.ranges.TryLock(k)
			if !ok {
				continue // a client retry is already resolving it
			}
			wg.Add(1)
			sem <- struct{}{}
			go func(k rangeKey) {
				defer wg.Done()
				defer func() { <-sem }()
				defer unlock()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				m.reconcileLocked(ctx, k, "recovery")
				cancel()
			}(k)
		}
		wg.Wait()
	}
}

// reconcileRange resolves one range, waiting for any concurrent resolver.
func (m *Master) reconcileRange(ctx context.Context, k rangeKey, by string) {
	unlock := m.ranges.Lock(k)
	defer unlock()
	m.reconcileLocked(ctx, k, by)
}

// reconcileLocked drives one range to a resolved state:
//
//   - PENDING and every reservation replica holds the exact record with valid
//     checksums: roll forward to COMMITTED (the record exists exactly once).
//   - PENDING otherwise: ABORT through Raft, then overwrite the range with a
//     padding record on every replica. Padding fences the range: a delayed
//     write for the aborted attempt is rejected by the chunk server. Replicas
//     that cannot be padded are dropped from the replica set and the chunk is
//     sealed and later re-replicated.
//
// Commit and abort are conditional Raft commands, so a concurrent client
// commit and this resolver can never both succeed.
func (m *Master) reconcileLocked(ctx context.Context, k rangeKey, by string) {
	var r Range
	var current []string
	found := false
	m.fsm.Read(func(s *State) {
		ch := s.Chunks[k.Chunk]
		if ch == nil {
			return
		}
		if rr := ch.find(k.Offset); rr != nil {
			r = *rr
			r.Replicas = append([]string(nil), rr.Replicas...)
			current = append([]string(nil), ch.Replicas...)
			found = true
		}
	})
	if !found || r.State.resolved() {
		return
	}
	addrs := m.addrs()
	reqID := record.ReqID(r.ClientID, r.Seq)

	if r.State == RangePending {
		type answer struct {
			ok bool
		}
		answers := make([]answer, len(r.Replicas))
		var wg sync.WaitGroup
		for i, id := range r.Replicas {
			wg.Add(1)
			go func(i int, id string) {
				defer wg.Done()
				cl, err := m.pool.Chunk(addrs[id])
				if err != nil {
					return
				}
				cctx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				q, err := cl.QueryRange(cctx, &pb.QueryRangeRequest{Chunk: k.Chunk, Offset: k.Offset})
				if err != nil {
					m.suspect(id)
				}
				answers[i].ok = err == nil && q.Code == pb.Code_OK &&
					q.State == pb.QueryRangeResponse_RECORD && q.Valid &&
					q.ReqId == reqID && q.Attempt == r.Attempt && q.Crc == r.CRC && q.Length == r.Length
			}(i, id)
		}
		wg.Wait()
		all := len(answers) > 0
		for _, a := range answers {
			all = all && a.ok
		}
		if all {
			res, err := m.apply(&Command{Op: OpCommit, ClientID: r.ClientID, Seq: r.Seq,
				Chunk: k.Chunk, Offset: k.Offset, Attempt: r.Attempt, By: by + "-rollforward"})
			if err == nil && res.Code == pb.Code_OK {
				m.count("roll_forward")
				m.log.Printf("%s: rolled forward %s attempt %d (chunk %d @%d)", by, reqID, r.Attempt, k.Chunk, k.Offset)
			}
			return
		}
		res, err := m.apply(&Command{Op: OpAbort, ClientID: r.ClientID, Seq: r.Seq,
			Chunk: k.Chunk, Offset: k.Offset, Attempt: r.Attempt, By: by})
		if err != nil || res.Code != pb.Code_ABORTED {
			return // lost leadership, or it was committed meanwhile
		}
		m.count("abort")
		m.log.Printf("%s: aborted %s attempt %d (chunk %d @%d)", by, reqID, r.Attempt, k.Chunk, k.Offset)
		failpoint.Inject("R1") // abort committed, padding not yet written
	}

	// The range is ABORTED: pad it on every current replica.
	type padResult struct {
		id string
		ok bool
	}
	results := make([]padResult, len(current))
	var wg sync.WaitGroup
	for i, id := range current {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			results[i].id = id
			cl, err := m.pool.Chunk(addrs[id])
			if err != nil {
				return
			}
			cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			p, err := cl.WritePad(cctx, &pb.PadRequest{Chunk: k.Chunk, Version: r.Version, Offset: k.Offset,
				Length: r.Length, ReqId: reqID, Attempt: r.Attempt})
			if err != nil {
				m.suspect(id)
			}
			results[i].ok = err == nil && p.Code == pb.Code_OK
		}(i, id)
	}
	wg.Wait()
	var failed []string
	for _, pr := range results {
		if !pr.ok {
			failed = append(failed, pr.id)
		}
	}
	if len(failed) == len(current) {
		return // nobody reachable; try again later
	}
	res, err := m.apply(&Command{Op: OpPadded, Chunk: k.Chunk, Offset: k.Offset, Remove: failed})
	if err == nil && res.Code == pb.Code_OK {
		m.count("padded")
		if len(failed) > 0 {
			m.log.Printf("%s: padded chunk %d @%d; dropped unreachable replicas %v", by, k.Chunk, k.Offset, failed)
		}
	}
}

// --------------------------------------------------------- maintenance

// maintenanceLoop seals chunks that lost a replica and re-replicates sealed,
// fully resolved chunks back to the target replication factor.
func (m *Master) maintenanceLoop(gen uint64) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for range t.C {
		if !m.stillLeader(gen) {
			return
		}
		now := time.Now()
		m.mu.Lock()
		alive := map[string]bool{}
		for id := range m.heartbeats {
			alive[id] = m.aliveLocked(id, now)
		}
		busy := map[uint64]bool{}
		for h := range m.copying {
			busy[h] = true
		}
		m.mu.Unlock()

		type job struct {
			handle   uint64
			readable uint64
			version  uint64
			source   string
			dead     []string
			replicas []string
		}
		var toSeal []uint64
		var jobs []job
		load := map[string]int{}
		m.fsm.Read(func(s *State) {
			for h, ch := range s.Chunks {
				var dead, live []string
				for _, id := range ch.Replicas {
					load[id]++
					if alive[id] {
						live = append(live, id)
					} else {
						dead = append(dead, id)
					}
				}
				if len(dead) > 0 && !ch.Sealed {
					toSeal = append(toSeal, h)
				}
				if ch.Sealed && len(ch.Open) == 0 && len(live) > 0 && len(live) < m.cfg.Replication && !busy[h] {
					jobs = append(jobs, job{handle: h, readable: ch.Readable, version: ch.Version,
						source: live[rand.Intn(len(live))], dead: dead, replicas: append([]string(nil), ch.Replicas...)})
				}
			}
		})
		for _, h := range toSeal {
			if _, err := m.apply(&Command{Op: OpSeal, Chunk: h}); err == nil {
				m.log.Printf("sealed chunk %d (replica down)", h)
			}
		}
		sort.Slice(jobs, func(i, j int) bool { return jobs[i].handle < jobs[j].handle })
		if len(jobs) > 4 {
			jobs = jobs[:4]
		}
		for _, j := range jobs {
			var target string
			for id, ok := range alive {
				if ok && !contains(j.replicas, id) && (target == "" || load[id] < load[target]) {
					target = id
				}
			}
			if target == "" {
				continue
			}
			load[target]++
			m.mu.Lock()
			m.copying[j.handle] = target
			m.mu.Unlock()
			go m.copyChunk(gen, j.handle, j.version, j.readable, j.source, target, j.dead)
		}
	}
}

func (m *Master) copyChunk(gen, handle, version, length uint64, source, target string, dead []string) {
	defer func() {
		m.mu.Lock()
		delete(m.copying, handle)
		m.mu.Unlock()
	}()
	addrs := m.addrs()
	cl, err := m.pool.Chunk(addrs[target])
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	start := time.Now()
	resp, err := cl.CopyChunk(ctx, &pb.CopyRequest{Chunk: handle, Version: version + 1, Source: addrs[source], Length: length})
	if err != nil || resp.Code != pb.Code_OK || !m.stillLeader(gen) {
		return
	}
	var remove []string
	if len(dead) > 0 {
		remove = dead[:1]
	}
	res, err := m.apply(&Command{Op: OpReplaceReplica, Chunk: handle, Add: target, Remove: remove})
	if err == nil && res.Code == pb.Code_OK {
		m.count("rereplicated")
		m.log.Printf("re-replicated chunk %d to %s (removed %v) in %v", handle, target, remove, time.Since(start).Round(time.Millisecond))
	}
}
