### Crash points (deduplication on)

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

### Baseline: the same crash points with deduplication off

| Point | Trials | Trials failing verification | Duplicate records | Acknowledged requests stored twice (I1) |
|---|---:|---:|---:|---:|
| M4 | 30 | 30 | 75 | 75 |
| C2 | 30 | 30 | 75 | 75 |
| C3 | 30 | 30 | 103 | 103 |
| P2 | 30 | 0 | 0 | 0 |

### Random faults (fsync durability, 5 minutes, seed 42)

- 99 faults injected (armed-M2 4, armed-M3 2, armed-P1 5, armed-R1 7, armed-S1 4, crashpoint-fired 16, kill-chunkserver 15, kill-client 14, kill-leader 10, kill-master 12, partition-leader 6, pause-chunkserver 14, pause-master 6); client process restarts: 14.
- 321,329 appends acknowledged; worst append latency 7,667 ms.
- Verification **PASS**: 321,339 records on 723 chunks (2169 replicas read), 230 padded ranges, 0 duplicates; 321331 acknowledged (85 via dedup), 8 unacknowledged stored once, 0 not stored; 0 under-replicated chunks after recovery.
- Violations: none

### Random faults (full durability (F_FULLFSYNC), 2 minutes, seed 7)

- 41 faults injected (armed-M1 4, armed-P1 1, armed-S1 1, crashpoint-fired 4, kill-chunkserver 5, kill-client 9, kill-leader 8, kill-master 4, partition-leader 2, pause-chunkserver 4, pause-master 3); client process restarts: 9.
- 2,135 appends acknowledged; worst append latency 5,372 ms.
- Verification **PASS**: 2,139 records on 36 chunks (108 replicas read), 39 padded ranges, 0 duplicates; 2136 acknowledged (43 via dedup), 3 unacknowledged stored once, 5 not stored; 0 under-replicated chunks after recovery.
- Violations: none

### Leader failover (30 leader kills under load, Raft heartbeat timeout 500 ms)

| Measure | Mean | Median | p95 | Max |
|---|---:|---:|---:|---:|
| kill -> new leader ready | 1040 ms | 1030 ms | 1321 ms | 1732 ms |
| kill -> next acknowledged append | 1277 ms | 1156 ms | 1768 ms | 1960 ms |

### Reconciling unfinished appends after leader failover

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

### Re-replication after a chunk server dies

| Data written | Chunks | Replicas lost | Failure detected | Three replicas restored | Copies made | Verify |
|---:|---:|---:|---:|---:|---:|---|
| 8 MB | 11 | 7 | 3.4 s | 5.1 s | 7 | PASS |
| 32 MB | 35 | 21 | 3.8 s | 9.5 s | 21 | PASS |
| 64 MB | 67 | 41 | 3.9 s | 14.5 s | 41 | PASS |

### Throughput and latency (1 KiB records, 10 s per point)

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

