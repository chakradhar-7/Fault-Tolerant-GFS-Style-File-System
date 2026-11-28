# How to run and visualize everything

Step-by-step instructions for this machine (macOS, zsh). Every command is run from the `gfs/`
folder:

```sh
cd "/Users/chakradhar/Mtech/Sem3/Distributed Systems/Project/gfs"
```

For what the system does and why, read [README.md](README.md), or open the illustrated walkthrough
[docs/explainer.html](docs/explainer.html) in a browser (also published as a private claude.ai page).
The final report is `../report/Team19_Project14_Report.pdf`.

---

## 0. One-time setup

Go and protoc were installed into your home folder (not Homebrew). Put them on the PATH in every
new terminal, or add this line to `~/.zshrc`:

```sh
export PATH=$HOME/.local/go/bin:$HOME/go/bin:$HOME/.local/protoc/bin:$PATH
go version          # go1.27.3 here; any Go 1.26 or later works
```

The plotting environment (matplotlib) is already in `gfs/.venv`. If it is ever missing:

```sh
python3 -m venv .venv && .venv/bin/pip install matplotlib
```

---

## 1. Build and test (1 minute)

```sh
make build          # -> bin/gfs, one binary for every role
make test           # unit tests, an in-process cluster failover test, and a real-process
                    # test: crash the leader at M4, the retry must be stored exactly once
go test -short ./... # the same without the real-process test (faster)
```

Expected: every package prints `ok`.

`make proto` regenerates the gRPC code after editing `proto/gfs.proto` (needs protoc on the PATH).

---

## 2. The 2-minute demonstration (best place to start)

```sh
bin/gfs lab demo
```

What you will see, step by step:

1. A cluster starts: 3 master replicas (Raft) and 5 chunk servers, all as separate processes.
2. Three records are appended normally.
3. Crash point **M4** is armed on the leader: it will die right *after* committing the next append
   and *before* telling the client.
4. The client appends `"important record"`. The leader commits it and is killed (`SIGKILL`). Raft
   elects a new leader. The client, not knowing whether its append worked, retries with the **same
   request ID**. The new leader finds the request already `COMMITTED` and returns the original
   offset: `dedup=true`.
5. The file is read back: `"important record"` appears **once**.
6. The verifier reads the raw bytes on every replica and checks them against the client's log:
   `verification: PASS`.

Now the same scenario without deduplication:

```sh
bin/gfs lab demo --no-dedup
```

The record now appears **twice** and the verifier reports `FAIL` (I1, I2). The request table is
what prevents the duplicate.

---

## 3. Play with a cluster by hand

Terminal 1 starts a cluster and keeps it running:

```sh
bin/gfs lab up                 # logs in run/up/logs/, Ctrl-C stops everything
```

Terminal 2 (run the PATH export first):

```sh
export GFS_MASTERS=127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003

bin/gfs status                 # leader/followers, Raft term, applied index, state hash, chunk servers
bin/gfs create /log
bin/gfs append /log "hello world"
bin/gfs append /log "second record"
bin/gfs read -v /log           # offset, request ID and payload of every record
bin/gfs ls
bin/gfs dump | less            # the whole replicated metadata as JSON

# 8 concurrent clients, then check every invariant
bin/gfs workload --clients 8 --appends 200 --files /log --logdir clientlogs
bin/gfs verify --logdir clientlogs
```

The client log (default `~/.gfs/client.log`, or `clientlogs/client-*.log` for the workload) shows
the `intent` line written before each request and the `acked` line written after it.

### Crash things yourself

Use the addresses from `bin/gfs status`:

```sh
bin/gfs failpoint 127.0.0.1:17001 M4      # leader dies after its next COMMIT
bin/gfs append /log "watch the retry"      # prints dedup true: answered from the request table
bin/gfs status                             # a new leader; the old one shows as unreachable
```

Killing processes works too (`kill -9 <pid>` of a `gfs master` or `gfs chunkserver`). The
`lab up` cluster does not restart them; start another `bin/gfs lab up` if you need a clean
cluster again.

Crash point names: `M1 M2 M3 M4 R1` on masters, `P1 P2 S1` on chunk servers. `C1 C2 C3 C4` are
client crash points, armed through an environment variable, for example
`GFS_FAILPOINTS=C2=crash bin/gfs append /log x`. The table in [README.md](README.md#crash-points)
says what each one does.

---

## 4. The experiments

All experiments start their own cluster in `run/<name>/`, print their progress and write CSV files.
None of them needs anything else running. Use a different `--port` if two run at the same time.

| What | Command | Time |
|---|---|---|
| Every crash point, 100 trials each, verified after every trial | `bin/gfs lab crashtest --trials 100 --out results/crashtest.csv` | ~60 min |
| Quick version | `bin/gfs lab crashtest --trials 3` | ~3 min |
| One crash point | `bin/gfs lab crashtest --points M4 --trials 20` | ~1 min |
| Baseline without dedup | `bin/gfs lab crashtest --no-dedup --points M4,C2,C3,P2 --trials 30` | ~6 min |
| Random faults under load | `bin/gfs lab chaos --duration 5m` | ~6 min |
| Leader failover time | `bin/gfs lab failover --trials 30` | ~4 min |
| Recovery of unfinished appends | `bin/gfs lab recovery` | ~3 min |
| Re-replication after a chunk server dies | `bin/gfs lab rereplicate --mb 8,32,64` | ~2 min |
| Throughput and latency | `bin/gfs lab bench --durability fsync` (also `full`, `none`, `--no-dedup`) | ~1 min each |

Or run them all exactly as used for `results/` (about 1.5 hours):

```sh
make experiments               # = scripts/run-experiments.sh
```

### Reading an experiment's output

- `crashtest` prints one line per trial:
  `trial 12  crash=true m3  acked 40  max latency 1586ms  verify PASS (records 480, pads 0, dedup acks 4, ...)`.
  `crash=true` means the crash point really fired; `verify PASS` means all six invariants held for
  everything written to that cluster so far. A summary table per crash point comes at the end.
- `chaos` prints every fault it injects (`fault kill-leader m2 for 2.3s`) and ends with the
  verifier's report.
- Every verifier report ends with six lines, I1 to I6, each `ok` or `N VIOLATIONS` followed by
  examples.

---

## 5. Visualize the results

```sh
.venv/bin/python scripts/plot.py results       # figures -> results/plots/*.png
python3 scripts/summarize.py results           # all result tables as Markdown
open results/plots                             # look at the figures in Finder
```

| Figure | Shows |
|---|---|
| `throughput.png` | appends/second vs number of clients, for each durability mode |
| `latency.png` | median and 99th-percentile append latency vs clients |
| `phases.png` | where an append's time goes: prepare (Raft), write (3 replicas), commit (Raft) |
| `duplicates.png` | duplicate records per crash point with deduplication off vs on |
| `failover.png` | distribution of time to a new leader and to the next acknowledged append |
| `recovery.png` | time for a new leader to resolve N unfinished appends |
| `rereplicate.png` | detection and re-replication time after a chunk server dies |
| `record-size.png` | MB/s vs record size |

---

## 6. Logs and debugging

- Server logs: `run/<experiment>/logs/m1.log ... cs5.log`. Look for `became leader`,
  `FAILPOINT M4: crashing`, `rolled forward`, `aborted`, `re-replicated`, `sealed chunk`.
- Workload output: `run/<experiment>/logs/workload.log`.
- Client request logs: `run/<experiment>/clients/**/client-*.log` (JSON lines).
- Per-append timings: the `trial-*.csv` / `workload.csv` / `run-*.csv` files.
- Chaos fault timeline: `run/chaos/events.csv`.

---

## 7. Docker

Docker was installed on this Mac without Homebrew or admin rights, using Colima (a command-line Docker
runtime in a small Linux VM). Everything lives in `~/.local/bin` and `~/.docker/cli-plugins`:

```sh
export PATH=$HOME/.local/bin:$PATH
colima start --vm-type vz --cpu 4 --memory 6 --disk 40   # first start downloads a ~330 MB Linux image
docker info                                              # should show "Ubuntu 24.04"
colima stop                                              # when finished: frees the VM's memory
```

(To set it up on another Mac: download `lima-<ver>-Darwin-arm64.tar.gz` and unpack it into `~/.local`,
`colima-Darwin-arm64` into `~/.local/bin/colima`, the Docker CLI from
`download.docker.com/mac/static/stable/aarch64/`, and `docker-compose-darwin-aarch64` into
`~/.docker/cli-plugins/docker-compose`. Docker Desktop works too.)

The fault test, about 2 minutes, from the `gfs/` folder:

```sh
sh deploy/docker-faults.sh
```

It prints a timeline (leader killed, M4 fired, leader disconnected, chunk server paused, chunk server
killed), the workload summary, and the verifier's report, which should end with I1 to I6 all `ok`.

By hand:

```sh
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml run --rm client status
docker compose -f deploy/docker-compose.yml run --rm client workload --clients 8 --appends 200 --logdir /logs
docker compose -f deploy/docker-compose.yml run --rm client verify --logdir /logs
deploy/docker-faults.sh        # kill / crash-point / partition the leader, pause a chunk server, verify
docker compose -f deploy/docker-compose.yml down -v
```

---

## 8. Cleaning up and troubleshooting

- Ctrl-C (or `kill <pid>` of the `gfs lab ...` process) stops an experiment and every process it
  started.
- If something was killed hard and servers are left over: `pkill -f "gfs master"; pkill -f "gfs chunkserver"`.
- `address already in use`: another cluster is still running on the same ports. Stop it, or pass
  `--port 18000` (or any free base port) to `gfs lab ...`.
- Experiment data accumulates in `run/`; delete that folder when you no longer need it.
- zsh does not split `$VAR` into several arguments: write `--log=/path` as one word instead of
  storing `--log /path` in a variable.
