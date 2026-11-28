# GFS with Reliable Append and Metadata Recovery

Distributed Systems course project by Kotha Chakradhar (2025201053) and Kagana Karthikeya (2025201071).

A GFS-style file system with **exactly-once record append**. Every append carries a request ID
that the client logs before sending and reuses on every retry. The master's metadata, including
the completion status of every request ID, is replicated on three masters with Raft, so a retry
sent to a new leader after a crash is recognised and answered with the original result instead of
writing the record again. Five chunk servers store the data, each chunk on three of them.

A fault-injection harness crashes masters, chunk servers and clients at twelve named points,
including between metadata and chunk updates, and a verifier compares the bytes stored on every
replica with the clients' logs of acknowledged requests.

**Results in one paragraph.** Twelve crash points × 100 trials (1,200 trials, every one verified):
**zero** lost acknowledged appends, **zero** duplicates. With deduplication switched off, the same crashes
left **253 duplicate records**. A 5-minute random-fault run (99 faults: leader kills, partitions, pauses,
chunk-server and client crashes) acknowledged 321,329 appends with zero violations. A new leader is ready
about **1.0 s** after the old one dies; a new leader resolves 1,000 unfinished appends in under 0.5 s; the
cluster sustains **4,169 appends/s** with 32 clients (fsync durability, one laptop). Details in
[Results](#results), the report in `../report/`, and an explainer page for the viva.


## Contents

- [Project requirements and where they are met](#project-requirements-and-where-they-are-met)
- [Architecture](#architecture)
- [The append protocol](#the-append-protocol)
- [Recovery](#recovery)
- [Crash points](#crash-points)
- [Verification](#verification)
- [Building and running](#building-and-running)
- [Experiments](#experiments)
- [Results](#results)
- [Design decisions](#design-decisions)
- [Repository layout](#repository-layout)

## Project requirements and where they are met

| Requirement | Implementation |
|---|---|
| GFS-inspired file system with record append | Masters, chunk servers, chunks of 64 MB (1 MB in experiments), 3 replicas, primary leases, self-describing records ([internal/record](internal/record/record.go)) |
| Durable master metadata | Every metadata change is a Raft log entry, fsync'd before it is acknowledged, with snapshots and log compaction ([internal/master/fsm.go](internal/master/fsm.go)) |
| Three metadata replicas with consensus | hashicorp/raft, 3 voters; a new leader waits on a Raft barrier before serving ([internal/master/server.go](internal/master/server.go)) |
| 4–6 chunk servers | 5 chunk servers, replication factor 3 ([internal/chunkserver](internal/chunkserver/)) |
| Request ID assigned before transmission | `(client ID, sequence number)`, written to the client's fsync'd log before the first send ([internal/client](internal/client/client.go)) |
| Persist completion status | Per-request entry `PENDING / COMMITTED / ABORTED` in the replicated state |
| Define when an append is acknowledged | [Acknowledgement rule](#acknowledgement-rule) |
| Deduplicate retried appends | Prepare looks the request ID up first; a committed request returns its original offset |
| Crash the master during an append; retry creates no extra record | Crash points M1–M4, `gfs lab demo`, `gfs lab crashtest` |
| Inject crashes between metadata and chunk updates | M2 (metadata done, chunks not), M3 / C3 (chunks done, metadata not), R1 (abort done, padding not) |
| Reconcile unfinished operations | Reconciler: roll forward or abort + pad ([internal/master/recovery.go](internal/master/recovery.go)) |
| Compare records with the client's acknowledged-request log | Verifier, invariants I1–I6 ([internal/verify](internal/verify/verify.go)) |
| Leader failover | Raft election; clients follow `NOT_LEADER` hints; measured by `gfs lab failover` |

## Architecture

```
            ┌──────────── metadata service: 3 replicas, Raft ─────────────┐
            │   m1 (leader)  ◄──────►  m2  ◄──────►  m3                     │
            │   replicated state: namespace · chunks (replicas, version,   │
            │   reserved ranges) · request table (dedup) · chunk servers   │
            └───────▲───────────────────────────────▲─────────────────────┘
     prepare/commit │                                │ heartbeats (1 s), garbage list
            ┌───────┴──────┐                         │
            │    client    │   write   ┌─────────────┴───────────────────────┐
            │ request IDs, ├──────────►│ cs1 (primary) ──► cs2, cs3           │
            │ durable log  │           │ cs4   cs5          (3 of 5 per chunk) │
            └──────────────┘           └─────────────────────────────────────┘
```

- **Masters.** The Raft leader handles every client request; followers answer `NOT_LEADER` with
  a hint. The replicated state machine ([fsm.go](internal/master/fsm.go)) holds files, chunks
  (replica set, version, reserved ranges, readable watermark), the per-request status table and
  registered chunk servers. Every input the state machine needs (time, placement decisions) is
  part of the command, so all replicas compute identical state; the verifier checks this with a
  SHA-256 of the state at the same applied index.
- **Chunk servers.** Chunks are plain files. A bbolt journal records which record (or padding)
  occupies each reserved offset; a write is fsync'd before its journal entry, so the journal never
  points at bytes that are not on disk. The journal makes writes idempotent per request attempt
  and lets padding fence off a range.
- **Records** are self-describing: a 48-byte header with magic, kind (data or padding), length,
  attempt, CRC-32C of the payload, the 16-byte client ID, the sequence number and a header CRC.
  Chunks can be parsed and validated without any metadata, which is what the verifier does.
- **Clients** keep a JSON-lines request log, fsync'd on every line: `intent` before a request is
  first sent, `acked` after the acknowledgement, `gaveup` if they stop retrying. A restarted client
  resumes its unfinished intents with their original request IDs.

## The append protocol

```
client                              master leader (Raft)                 primary ─► secondaries
  │ log INTENT(id, sha256)  [fsync]
  │── 1. PREPARE(id, path, len, crc) ─►│ id COMMITTED? → return original offset (dedup)
  │                                    │ id PENDING?   → return the same reservation
  │                                    │ else reserve (chunk, offset, attempt): Raft PENDING
  │◄─ reservation, primary ────────────│
  │── 2. WRITE(record) ───────────────────────────────────────────────► write + fsync
  │                                                                     forward ─► write + fsync
  │◄─ OK (on disk on all 3 replicas) ──────────────────────────────────│
  │── 3. COMMIT(id, chunk, offset, attempt) ─►│ Raft: PENDING → COMMITTED (if still PENDING)
  │◄─ OK ─────────────────────────────────────│
  │ log ACKED(id, chunk, offset)  [fsync]
```

1. **Request ID before transmission.** The client assigns `(client ID, seq)` and fsyncs an
   `intent` line holding the path, length, CRC and SHA-256 of the payload before anything is sent.
   Every retry, including retries after the client itself restarts, reuses the ID.
2. **Prepare.** The leader looks the ID up in the replicated request table. A committed request
   returns its original chunk and offset and nothing is written again. A pending request gets its
   existing reservation back. Otherwise the leader reserves the next range of the file's last
   chunk (opening a new chunk on three live servers when it does not fit, records are at most a
   quarter chunk) and commits a `PENDING` entry through Raft. The master, not the primary, picks
   the offset, so a retry always targets the same bytes.
3. **Write.** The client sends the framed record to the primary (the replica holding the chunk's
   lease), which writes it, fsyncs, journals it and forwards it to the two secondaries. The primary
   answers OK only when all three have it on disk. Writes are idempotent (same attempt, same offset:
   OK), fenced (a padded range rejects the write) and checked (header and payload CRC).
4. **Commit.** The leader moves the range and the request entry to `COMMITTED` through Raft. The
   command is conditional: it only succeeds if the attempt is still `PENDING`.
5. The client fsyncs `acked` and the append is complete.

If the client does not hear back from the commit (the leader crashed, crash point M4), the outcome
is unknown, so it starts again at step 1 with the same request ID. The new leader's request table
says `COMMITTED` and returns the original offset: the retry creates no extra record.

### Acknowledgement rule

An append is acknowledged only when **(a)** the record is durable (fsync'd) on every replica of its
reservation (three chunk servers) **and (b)** its `COMMITTED` status is in the Raft log of a
majority (two of three) of the metadata replicas. The client logs `acked` only after that.

Consequences: an acknowledged record survives the loss of any one master and of any two of its
three chunk servers, and is reported by every later prepare of its request ID. A request the client
logged but never saw acknowledged may end up stored once or not at all, never twice.

**Scope of the guarantee.** Exactly-once here means record identity: a request ID is stored at most
once, and exactly once if it was acknowledged. It holds under the failure model the system was designed
and tested for: processes crash and restart (torn or corrupted bytes are caught by checksums), each
client keeps its ID and request log, a majority of masters comes back, and at least one replica of each
chunk keeps its disk. It is not a general transactional guarantee: a client that loses its request log
cannot retry its unfinished requests under their IDs (they may then be stored once or not at all, still
never twice), and Byzantine behaviour or the loss of every replica of a chunk is outside the model.

### Deduplication state

The request table is part of the replicated state, so it survives leader failover and restarts.
To keep it bounded, each prepare carries the client's *acknowledged-through* mark (every sequence
number up to it is acknowledged and logged); the masters drop resolved entries at or below it, and
a prepare below the mark is rejected as `STALE`.

## Recovery

### Unfinished appends: the reconciler

A range can be left `PENDING` by a crash anywhere between steps 1 and 4. The leader's reconciler
picks up ranges older than the pending timeout (3 s; a client retry after a failed write triggers
it at once) and asks every reservation replica what it holds at that offset:

- **Every replica holds the exact record with valid checksums: roll forward** to `COMMITTED`. The
  record exists exactly once; the client may not have been told, which the acknowledgement rule
  allows.
- **Otherwise: abort.** A Raft command marks the attempt `ABORTED`. The reconciler then overwrites
  the range on every replica with a padding record. Padding is a fence: the chunk server rejects any
  late write for that range, so a delayed packet cannot resurrect the aborted attempt. Replicas that
  cannot be padded are removed from the chunk's replica set, the chunk is sealed and later
  re-replicated. A retry of the request gets a new attempt at a new offset.

Roll-forward and abort are conditional Raft commands, as is the client's commit, so a client and
the reconciler can never both win. Readers only ever read the resolved prefix of a chunk
(committed and padded ranges), so pending data is never visible.

If the leader crashes between the abort and the padding (crash point R1), the next leader finds an
`ABORTED` range in the replicated state and finishes the padding.

### Master failover

Raft elects a new leader within about a second (500 ms heartbeat timeout). Before serving, the new
leader waits on a Raft **barrier**, so every entry committed by earlier leaders is applied, and only
then answers requests: a retry can never miss a commit made just before the crash. Leader-only soft
state (heartbeats, leases, ongoing copies) starts fresh with a grace period. Clients and chunk
servers follow `NOT_LEADER` hints or try the next master.

With `--sweep-on-election` the new leader also resolves every range left pending by earlier leaders
at once instead of waiting for the pending timeout (used by the recovery-time experiment).

### Chunk server failure

Chunk servers heartbeat every second. A server is declared dead after 4 s of silence, or at once
when an RPC to it fails during recovery or lease granting (it comes back with its next heartbeat).
Chunks that lose a replica are sealed (new appends go to a fresh chunk on healthy servers); once
every range in a sealed chunk is resolved its bytes are final, and the leader copies it from a live
replica to another server, then swaps the replica set in one Raft command. Chunk servers delete
replicas the master no longer lists (garbage collection through the heartbeat reply).

### Leases

The primary for a chunk holds a 10 s lease granted by the leader. Unlike GFS, correctness does not
depend on the lease being exclusive: the master assigns offsets, reservations never overlap and
writes are idempotent per attempt, so two primaries could only ever write identical bytes to the
same range. A new leader therefore grants leases immediately after failover instead of waiting out
the old ones.

## Crash points

A crash point kills the process with `SIGKILL` (no cleanup, no flushing) when execution reaches it.
They are armed with the `GFS_FAILPOINTS` environment variable or at run time through the Admin RPC
(`gfs failpoint ADDR NAME`).

| Point | Where | State left behind | Expected recovery |
|---|---|---|---|
| M1 | Master, before the `PENDING` reservation is committed | nothing | retry gets a new reservation |
| M2 | Master, `PENDING` committed, before replying | metadata updated, chunks not | retry gets the same reservation |
| M3 | Master, chunks written, before the commit is proposed | chunks updated, metadata not | retry rewrites idempotently and commits, or recovery rolls forward |
| M4 | Master, `COMMITTED`, before replying | committed, client not told | retry is answered from the dedup table: original offset, no extra record |
| R1 | Recovery, `ABORTED` committed, before padding | abort recorded, chunks not padded | next leader finishes the padding |
| P1 | Primary, written locally, before forwarding | record on one replica | write fails; recovery aborts and pads; retry writes a new attempt |
| P2 | Primary, on every replica, before replying | record complete, client not told | retry rewrites idempotently and commits |
| S1 | Secondary, half the record written | torn bytes, no journal entry | checksums reject it; recovery aborts and pads over it |
| C1 | Client, intent logged, nothing sent | intent only | restarted client sends it: stored once |
| C2 | Client, acknowledged, before logging it | committed, client log says intent | restarted client retries: dedup returns the original offset |
| C3 | Client, chunks written, before commit | chunks updated, metadata not | retry commits, or recovery rolls forward |
| C4 | Client, range reserved, before writing | metadata updated, chunks not | retry reuses the reservation, or recovery aborts and pads |

## Verification

`gfs verify` (also run by every experiment) waits until recovery has finished, then reads the raw
bytes of every chunk from **every replica**, independently of the master's view of which records
exist, and compares them with every client's request log:

| | Invariant |
|---|---|
| I1 | Every acknowledged request is stored exactly once, at the chunk and offset it was acknowledged with |
| I2 | No request is stored more than once (acknowledged or not) |
| I3 | Every stored record matches a logged client intent (path, length and SHA-256 of the payload) |
| I4 | All replicas of a chunk hold identical bytes and parse cleanly |
| I5 | All three metadata replicas have the same state hash at the same applied index |
| I6 | No unfinished (`PENDING` or `ABORTED`) operations remain |

Requests that were logged but never acknowledged are reported separately as "stored once" or "not
stored"; both are allowed, twice is not. The verifier also asks every chunk server which chunks it holds
and reports copies left on servers that are no longer in a chunk's replica set (never read; deleted by
heartbeat garbage collection).

## Building and running

Requirements: **Go 1.26 or later** (the minimum required by the gRPC, x/net and raft-boltdb versions
used; checked with Go 1.26.10 and 1.27.3). Docker is optional. Python 3 with matplotlib is only needed to draw
the plots. Everything runs on one machine; no special hardware is needed.

```sh
make build            # builds bin/gfs (one binary for every role)
make test             # unit tests, an in-process cluster failover test, and a real-process test that
                      # crashes the leader at M4 and checks the retry is stored exactly once (~30 s)
go test -short ./...  # the same without the real-process test
```

### A local cluster

```sh
bin/gfs lab up                                   # 3 masters + 5 chunk servers on 127.0.0.1:17001-17205
export GFS_MASTERS=127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003
bin/gfs status                                   # roles, terms, applied index and state hash per master
bin/gfs create /log
bin/gfs append /log "hello world"
bin/gfs read -v /log
bin/gfs workload --clients 8 --appends 200 --files /log --logdir clientlogs
bin/gfs verify --logdir clientlogs
bin/gfs failpoint 127.0.0.1:17001 M4             # arm a crash point on a master
```

### The demonstration

```sh
bin/gfs lab demo              # crashes the leader after COMMIT; the retry is deduplicated; verifier passes
bin/gfs lab demo --no-dedup   # the same with deduplication off: the record is stored twice; verifier fails
```

### Running servers by hand

```sh
gfs master --id m1 --grpc 10.0.0.1:7000 --raft 10.0.0.1:7100 --dir /var/gfs/m1 \
  --peers m1=10.0.0.1:7100=10.0.0.1:7000,m2=10.0.0.2:7100=10.0.0.2:7000,m3=10.0.0.3:7100=10.0.0.3:7000
gfs chunkserver --id cs1 --listen 10.0.0.4:7200 --dir /var/gfs/cs1 --masters 10.0.0.1:7000,10.0.0.2:7000,10.0.0.3:7000
```

### Docker

[deploy/docker-compose.yml](deploy/docker-compose.yml) runs every server in its own container with
its own volume and network address; [deploy/docker-faults.sh](deploy/docker-faults.sh) runs 8 clients
for 60 s while it kills the leader container, fires crash point M4 on the next leader, disconnects a
leader from the network, pauses one chunk server and kills another, then verifies everything.

Result on the development machine (Colima, Docker 29): 45,089 appends acknowledged, M4 fired and 9
retries were answered from the request table, 12 aborted ranges padded, all six invariants **PASS**
([results/docker-faults.txt](results/docker-faults.txt)). See [RUNNING.md](RUNNING.md#7-docker) for
installing Docker without admin rights.

### Durability modes

Every process takes `--durability`:

| Mode | Meaning |
|---|---|
| `full` | On macOS `fcntl(F_FULLFSYNC)`, which also flushes the drive's cache and survives power loss: called explicitly in [internal/durable/fullsync_darwin.go](internal/durable/fullsync_darwin.go), and by Go's `os.File.Sync` (same call on macOS) inside bbolt. On Linux `fsync(2)`. Default for `gfs master` / `gfs chunkserver`. |
| `fsync` | plain `fsync(2)`: survives process and operating-system crashes. Default for the lab experiments. |
| `none` | no syncing: survives process crashes only. For measuring the cost of durability. |

On the development Mac a `full` sync takes 3.9 ms against 0.045 ms for `fsync`
(`go test -run X -bench Sync ./internal/durable` measures it), and all eight
"servers" share one SSD, so `full` limits the whole cluster to a few dozen appends per second. The
crash experiments kill processes, which every mode survives; they run with `fsync`, and the chaos
experiment is repeated with `full`.

## Experiments

All experiments run the cluster as separate OS processes on one machine (`gfs lab ...`), so crashes
are real `SIGKILL`s. [scripts/run-experiments.sh](scripts/run-experiments.sh) runs them all (about
1.5 hours) and writes [results/](results/); `make plots` draws the figures.

| Command | What it does |
|---|---|
| `gfs lab crashtest --trials 100` | For each of the 12 crash points: arm it (on the leader, a lease-holding or random chunk server, or the client process), run 4 clients × 10 appends, restart whatever died, verify all invariants. One cluster per point; verification is cumulative. |
| `gfs lab crashtest --no-dedup` | The same on a baseline with deduplication switched off, to show what the request table prevents. |
| `gfs lab chaos --duration 5m` | 8 clients append continuously while a nemesis injects a random fault every 1–4 s: kill the leader or any master, pause (`SIGSTOP`) a master, partition the leader's Raft traffic, arm a random master crash point, kill or pause a chunk server, arm a chunk-server crash point, or kill the client process (restarted with `--resume`). At most one master and two chunk servers are out at a time. Then everything is healed and verified, including full re-replication. |
| `gfs lab failover --trials 30` | Kills the leader every 4 s under load; measures time to a ready new leader and to the next acknowledged append. |
| `gfs lab recovery` | Leaves N appends unfinished (reserved only, or written but never committed), kills the leader and measures how long the new leader takes to resolve them. |
| `gfs lab rereplicate` | Writes data, kills the busiest chunk server for good and measures detection and re-replication time. |
| `gfs lab bench` | Throughput and latency (with a prepare/write/commit breakdown) for 1–32 clients and several record sizes. |

## Results

#### Crash points (deduplication on)

Each trial: arm the point, run 4 clients x 10 appends, restart whatever crashed, verify I1-I6 over
everything written to that cluster so far.

| Point | Crash location | Trials | Crash fired | Trials failing verification | Acked appends | Acked via dedup | Unacked but stored once | Padded ranges | Worst append latency |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| M1 | master, before PENDING is committed | 100 | 100 | 0 | 4,000 | 12 | 0 | 0 | 2,367 ms |
| M2 | master, PENDING committed, before reply | 100 | 100 | 0 | 4,000 | 11 | 0 | 0 | 2,559 ms |
| M3 | master, chunks written, before commit | 100 | 100 | 0 | 4,000 | 20 | 0 | 0 | 2,678 ms |
| M4 | master, COMMITTED, before reply | 100 | 100 | 0 | 4,000 | 214 | 0 | 0 | 2,959 ms |
| R1 | recovery, ABORTED, before padding | 100 | 100 | 0 | 3,984 | 93 | 0 | 298 | 16 ms |
| P1 | primary, local write, before forwarding | 100 | 80 | 0 | 11,360 | 0 | 0 | 320 | 1,106 ms |
| P2 | primary, all replicas written, before reply | 100 | 77 | 0 | 11,600 | 0 | 0 | 307 | 1,023 ms |
| S1 | secondary, torn write | 100 | 96 | 0 | 7,560 | 0 | 0 | 454 | 1,214 ms |
| C1 | client, intent logged, before send | 100 | 100 | 0 | 3,970 | 41 | 0 | 5 | 18 ms |
| C2 | client, acknowledged, before logging it | 100 | 100 | 0 | 3,979 | 180 | 0 | 1 | 13 ms |
| C3 | client, chunks written, before commit | 100 | 100 | 0 | 3,990 | 154 | 0 | 0 | 20 ms |
| C4 | client, reserved, before writing | 100 | 100 | 0 | 3,988 | 14 | 0 | 11 | 13 ms |
| **all** | | **1200** | **1153** | **0** | **66,431** | | | | |

#### Baseline: the same crash points with deduplication off

| Point | Trials | Trials failing verification | Duplicate records | Acknowledged requests stored twice (I1) |
|---|---:|---:|---:|---:|
| M4 | 30 | 30 | 75 | 75 |
| C2 | 30 | 30 | 75 | 75 |
| C3 | 30 | 30 | 103 | 103 |
| P2 | 30 | 0 | 0 | 0 |

#### Random faults (fsync durability, 5 minutes, seed 42)

- 99 faults injected (armed-M2 4, armed-M3 2, armed-P1 5, armed-R1 7, armed-S1 4, crashpoint-fired 16, kill-chunkserver 15, kill-client 14, kill-leader 10, kill-master 12, partition-leader 6, pause-chunkserver 14, pause-master 6); client process restarts: 14.
- 321,329 appends acknowledged; worst append latency 7,667 ms.
- Verification **PASS**: 321,339 records on 723 chunks (2169 replicas read), 230 padded ranges, 0 duplicates; 321331 acknowledged (85 via dedup), 8 unacknowledged stored once, 0 not stored; 0 under-replicated chunks after recovery.
- Violations: none

#### Random faults (full durability (F_FULLFSYNC), 2 minutes, seed 7)

- 41 faults injected (armed-M1 4, armed-P1 1, armed-S1 1, crashpoint-fired 4, kill-chunkserver 5, kill-client 9, kill-leader 8, kill-master 4, partition-leader 2, pause-chunkserver 4, pause-master 3); client process restarts: 9.
- 2,135 appends acknowledged; worst append latency 5,372 ms.
- Verification **PASS**: 2,139 records on 36 chunks (108 replicas read), 39 padded ranges, 0 duplicates; 2136 acknowledged (43 via dedup), 3 unacknowledged stored once, 5 not stored; 0 under-replicated chunks after recovery.
- Violations: none

#### Leader failover (30 leader kills under load, Raft heartbeat timeout 500 ms)

| Measure | Mean | Median | p95 | Max |
|---|---:|---:|---:|---:|
| kill -> new leader ready | 1040 ms | 1030 ms | 1321 ms | 1732 ms |
| kill -> next acknowledged append | 1277 ms | 1156 ms | 1768 ms | 1960 ms |

#### Reconciling unfinished appends after leader failover

| Unfinished appends | Kind | New leader ready | Time to resolve all | Rolled forward | Aborted + padded | Verify |
|---:|---|---:|---:|---:|---:|---|
| 10 | reserved, nothing written | 1218 ms | 251 ms | 0 | 10 | PASS |
| 50 | reserved, nothing written | 595 ms | 276 ms | 0 | 50 | PASS |
| 100 | reserved, nothing written | 1097 ms | 355 ms | 0 | 100 | PASS |
| 250 | reserved, nothing written | 1100 ms | 333 ms | 0 | 250 | PASS |
| 500 | reserved, nothing written | 620 ms | 386 ms | 0 | 500 | PASS |
| 1000 | reserved, nothing written | 864 ms | 486 ms | 0 | 1000 | PASS |
| 10 | written, never committed | 929 ms | 256 ms | 10 | 0 | PASS |
| 50 | written, never committed | 827 ms | 261 ms | 50 | 0 | PASS |
| 100 | written, never committed | 793 ms | 275 ms | 100 | 0 | PASS |
| 250 | written, never committed | 996 ms | 281 ms | 250 | 0 | PASS |
| 500 | written, never committed | 774 ms | 305 ms | 500 | 0 | PASS |
| 1000 | written, never committed | 976 ms | 336 ms | 1000 | 0 | PASS |

#### Re-replication after a chunk server dies

| Data written | Chunks | Replicas lost | Failure detected | Three replicas restored | Copies made | Verify |
|---:|---:|---:|---:|---:|---:|---|
| 8 MB | 11 | 7 | 3.4 s | 5.1 s | 7 | PASS |
| 32 MB | 35 | 21 | 3.8 s | 9.5 s | 21 | PASS |
| 64 MB | 67 | 41 | 3.9 s | 14.5 s | 41 | PASS |

#### Throughput and latency (1 KiB records, 10 s per point)

Acknowledged appends per second:

| Durability | 1 clients | 2 clients | 4 clients | 8 clients | 16 clients | 32 clients |
|---|---:|---:|---:|---:|---:|---:|
| full | 13 | 13 | 20 | 29 | 39 | 48 |
| fsync | 291 | 682 | 1,298 | 1,988 | 3,164 | 4,169 |
| none | 302 | 781 | 1,678 | 3,105 | 4,402 | 6,099 |
| fsync, dedup off | 289 | 673 | 1,243 | 1,802 | 2,307 | 3,475 |

Latency with fsync durability (median / p99) and mean time per phase:

| Clients | Median | p99 | Prepare (Raft) | Write (3 replicas) | Commit (Raft) |
|---:|---:|---:|---:|---:|---:|
| 1 | 3.36 ms | 4.72 ms | 0.60 ms | 2.09 ms | 0.62 ms |
| 2 | 2.88 ms | 3.59 ms | 0.49 ms | 1.84 ms | 0.52 ms |
| 4 | 2.99 ms | 3.70 ms | 0.59 ms | 1.78 ms | 0.61 ms |
| 8 | 3.76 ms | 4.93 ms | 0.91 ms | 1.99 ms | 0.96 ms |
| 16 | 4.84 ms | 6.94 ms | 1.28 ms | 2.19 ms | 1.38 ms |
| 32 | 7.05 ms | 15.61 ms | 2.29 ms | 2.79 ms | 2.29 ms |

Record size (8 clients, fsync):

| Payload | Appends/s | MB/s | Median latency |
|---:|---:|---:|---:|
| 128 B | 1,578 | 0.193 | 4.12 ms |
| 1,024 B | 1,705 | 1.665 | 4.30 ms |
| 8,192 B | 1,660 | 12.966 | 4.58 ms |
| 65,536 B | 1,404 | 87.769 | 5.43 ms |

#### Figures

| | |
|---|---|
| ![Duplicates with dedup off vs on](results/plots/duplicates.png) | ![Leader failover](results/plots/failover.png) |
| ![Recovery of unfinished appends](results/plots/recovery.png) | ![Re-replication](results/plots/rereplicate.png) |
| ![Throughput by durability mode](results/plots/throughput.png) | ![Time per append phase](results/plots/phases.png) |
| ![Latency](results/plots/latency.png) | ![Record size](results/plots/record-size.png) |

All numbers come from `scripts/run-experiments.sh` on one Apple M5 laptop (10 cores, 16 GB, macOS), all
eight servers sharing one SSD. The four crash-test groups M3–R1, P1–S1, C1–C2 and C3–C4 ran as parallel
clusters to save time (`results/crashtest-g*.csv`, merged into `results/crashtest.csv`); timing experiments
ran alone. Regenerate the tables with `python3 scripts/summarize.py results` and the figures with
`.venv/bin/python scripts/plot.py results`.


## Design decisions

- **The master assigns offsets** (GFS lets the primary choose). The reservation is in the
  replicated metadata before any byte is written, so a retry always targets the same range, the
  reconciler knows exactly where to look, and padding can fence exactly the aborted bytes. The price
  is two Raft commits per append (prepare and commit); Raft batches concurrent commands, so this
  costs about 1–2 ms per append at moderate load (see the latency breakdown).
- **Exactly-once instead of GFS's at-least-once.** GFS leaves duplicates and padding for readers to
  filter. Here duplicates never reach the file; padding still exists (after aborts) but readers and
  the verifier skip it by its header.
- **Commit is conditional, and so are roll-forward and abort.** The Raft log orders them; the state
  machine applies only the first one that finds the attempt still `PENDING`.
- **Readers see only resolved bytes** (the readable watermark), never a pending range.
- **Replica changes happen only on sealed, fully resolved chunks**, so a copy can never miss a
  record that is still being written.
- **hashicorp/raft** provides consensus, the fsync'd Raft log (bbolt) and snapshots. The state
  machine, deduplication, recovery and everything else is this project's code.

### Limitations

- One leader handles every metadata request (as in GFS); there is no sharding of the master.
- Raft membership is fixed at three masters (no reconfiguration commands).
- No security, authentication or quotas; files can be created and appended to, not deleted or
  overwritten.
- All experiments ran on one machine, where every server shares one disk and the network is
  loopback; absolute latencies are lower, and fsync costs higher, than on separate machines.

## Repository layout

```
cmd/gfs/                 the single binary: servers, client commands, workload, verify, lab
proto/                   gRPC service definitions (gfs.proto) and generated code
internal/record/         on-disk record format
internal/master/         replicated state machine, Raft setup, handlers, reconciler, re-replication
internal/chunkserver/    chunk storage with journal, data path, heartbeats
internal/client/         client library and durable request log
internal/workload/       concurrent appending clients with deterministic payloads
internal/verify/         invariant checker
internal/lab/            local process cluster, crash points, chaos, failover, recovery, benchmarks
internal/failpoint/      crash points
internal/durable/        durability modes
internal/netx/           connection pool, partitionable Raft transport, admin service
internal/integration/    in-process cluster test
deploy/                  Dockerfile, docker-compose.yml, docker fault script
scripts/                 run-experiments.sh, plot.py
results/                 experiment outputs, SUMMARY.md and plots/
docs/explainer.html      illustrated end-to-end walkthrough (viva preparation)
```
