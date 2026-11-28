#!/usr/bin/env python3
"""Summarise the experiment CSVs in a results directory as Markdown tables.

Usage: python3 scripts/summarize.py results > results/SUMMARY.md
Only the standard library is needed.
"""
import csv
import json
import os
import statistics
import sys

POINTS = {
    "M1": "master, before PENDING is committed",
    "M2": "master, PENDING committed, before reply",
    "M3": "master, chunks written, before commit",
    "M4": "master, COMMITTED, before reply",
    "R1": "recovery, ABORTED, before padding",
    "P1": "primary, local write, before forwarding",
    "P2": "primary, all replicas written, before reply",
    "S1": "secondary, torn write",
    "C1": "client, intent logged, before send",
    "C2": "client, acknowledged, before logging it",
    "C3": "client, chunks written, before commit",
    "C4": "client, reserved, before writing",
}


def read(res, name):
    path = os.path.join(res, name)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return list(csv.DictReader(f))


def pct(vals, p):
    s = sorted(vals)
    return s[int((len(s) - 1) * p / 100)]


def crashtest(res):
    rows = read(res, "crashtest.csv")
    if not rows:
        return
    print("### Crash points (deduplication on)\n")
    print("Each trial: arm the point, run 4 clients x 10 appends, restart whatever crashed, verify I1-I6 over")
    print("everything written to that cluster so far.\n")
    print("| Point | Crash location | Trials | Crash fired | Trials failing verification | Acked appends | "
          "Acked via dedup | Unacked but stored once | Padded ranges | Worst append latency |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    tot = {"trials": 0, "fired": 0, "fail": 0, "acked": 0}
    order = []
    by = {}
    for r in rows:
        by.setdefault(r["point"], []).append(r)
        if r["point"] not in order:
            order.append(r["point"])
    for p in order:
        rs = by[p]
        fired = sum(r["triggered"] == "true" for r in rs)
        fail = sum(r["verify_ok"] != "true" for r in rs)
        acked = sum(int(r["acked"]) for r in rs)
        last = rs[-1]
        worst = max(int(r["max_latency_ms"]) for r in rs)
        print("| %s | %s | %d | %d | %d | %s | %s | %s | %s | %s ms |" % (
            p, POINTS.get(p, ""), len(rs), fired, fail, "{:,}".format(acked), last["acked_via_dedup"],
            last["unacked_present"], last["pads"], "{:,}".format(worst)))
        tot["trials"] += len(rs)
        tot["fired"] += fired
        tot["fail"] += fail
        tot["acked"] += acked
    print("| **all** | | **%d** | **%d** | **%d** | **%s** | | | | |\n" % (
        tot["trials"], tot["fired"], tot["fail"], "{:,}".format(tot["acked"])))


def nodedup(res):
    rows = read(res, "crashtest-nodedup.csv")
    if not rows:
        return
    print("### Baseline: the same crash points with deduplication off\n")
    print("| Point | Trials | Trials failing verification | Duplicate records | Acknowledged requests stored twice (I1) |")
    print("|---|---:|---:|---:|---:|")
    by, order = {}, []
    for r in rows:
        by.setdefault(r["point"], []).append(r)
        if r["point"] not in order:
            order.append(r["point"])
    for p in order:
        rs = by[p]
        fail = sum(r["verify_ok"] != "true" for r in rs)
        print("| %s | %d | %d | %s | %s |" % (p, len(rs), fail, rs[-1]["duplicates"], rs[-1]["I1"]))
    print()


def chaos(res):
    for name, label in (("chaos-report.json", "fsync durability, 5 minutes"),
                        ("chaos-full-report.json", "full durability (F_FULLFSYNC), 2 minutes")):
        path = os.path.join(res, name)
        if not os.path.exists(path):
            continue
        with open(path) as f:
            r = json.load(f)
        v = r["verify"]
        faults = ", ".join("%s %d" % (k, n) for k, n in sorted(r["faults"].items()))
        # "crashpoint-fired" is the consequence of an armed crash point, not a separate fault.
        injected = sum(n for k, n in r["faults"].items() if k != "crashpoint-fired")
        print("### Random faults (%s, seed %d)\n" % (label, r["seed"]))
        print("- %d faults injected (%s); client process restarts: %d." % (injected, faults, r["client_restarts"]))
        print("- %s appends acknowledged; worst append latency %s ms." % ("{:,}".format(r["acked"]),
                                                                          "{:,}".format(r["max_latency_ms"])))
        print("- Verification **%s**: %s records on %d chunks (%d replicas read), %d padded ranges, %d duplicates; "
              "%d acknowledged (%d via dedup), %d unacknowledged stored once, %d not stored; "
              "%d under-replicated chunks after recovery." % (
                  "PASS" if v["ok"] else "FAIL", "{:,}".format(v["records"]), v["chunks"], v["replicas_read"],
                  v["pads"], v["duplicates"], v["acked"], v["acked_via_dedup"], v["unacked_present"],
                  v["unacked_absent"], v["under_replicated"]))
        bad = {k: n for k, n in v["violations"].items() if n}
        print("- Violations: %s\n" % (bad if bad else "none"))


def failover(res):
    rows = read(res, "failover.csv")
    if not rows:
        return
    print("### Leader failover (%d leader kills under load, Raft heartbeat timeout 500 ms)\n" % len(rows))
    print("| Measure | Mean | Median | p95 | Max |")
    print("|---|---:|---:|---:|---:|")
    for key, label in (("election_ms", "kill -> new leader ready"), ("first_ack_after_ms", "kill -> next acknowledged append")):
        v = [float(r[key]) for r in rows]
        print("| %s | %.0f ms | %.0f ms | %.0f ms | %.0f ms |" % (label, statistics.mean(v), pct(v, 50), pct(v, 95), max(v)))
    print()


def recovery(res):
    rows = read(res, "recovery.csv")
    if not rows:
        return
    print("### Reconciling unfinished appends after leader failover\n")
    print("| Unfinished appends | Kind | New leader ready | Time to resolve all | Rolled forward | Aborted + padded | Verify |")
    print("|---:|---|---:|---:|---:|---:|---|")
    for r in rows:
        kind = "reserved, nothing written" if r["mode"] == "reserve" else "written, never committed"
        print("| %s | %s | %.0f ms | %.0f ms | %s | %s | %s |" % (r["pending"], kind, float(r["election_ms"]),
              float(r["resolve_ms"]), r["rolled_forward"], r["padded"], "PASS" if r["verify_ok"] == "true" else "FAIL"))
    print()


def rereplicate(res):
    rows = read(res, "rereplicate.csv")
    if not rows:
        return
    print("### Re-replication after a chunk server dies\n")
    print("| Data written | Chunks | Replicas lost | Failure detected | Three replicas restored | Copies made | Verify |")
    print("|---:|---:|---:|---:|---:|---:|---|")
    for r in rows:
        print("| %s MB | %s | %s | %.1f s | %.1f s | %s | %s |" % (r["mb"], r["chunks"], r["victim_chunks"],
              float(r["detect_ms"]) / 1000, float(r["restore_ms"]) / 1000, r["rereplicated"],
              "PASS" if r["verify_ok"] == "true" else "FAIL"))
    print()


def bench(res):
    modes = [(m, read(res, "bench-%s.csv" % m)) for m in ("full", "fsync", "none", "nodedup")]
    modes = [(m, r) for m, r in modes if r]
    if not modes:
        return
    print("### Throughput and latency (1 KiB records, 10 s per point)\n")
    labels = {"full": "full", "fsync": "fsync", "none": "none", "nodedup": "fsync, dedup off"}
    clients = [r["clients"] for r in modes[0][1]]
    print("Acknowledged appends per second:\n")
    print("| Durability | " + " | ".join("%s clients" % c for c in clients) + " |")
    print("|---|" + "---:|" * len(clients))
    for m, rows in modes:
        print("| %s | " % labels[m] + " | ".join("{:,.0f}".format(float(r["throughput_per_s"])) for r in rows) + " |")
    print("\nLatency with fsync durability (median / p99) and mean time per phase:\n")
    rows = dict(modes).get("fsync")
    if rows:
        print("| Clients | Median | p99 | Prepare (Raft) | Write (3 replicas) | Commit (Raft) |")
        print("|---:|---:|---:|---:|---:|---:|")
        for r in rows:
            print("| %s | %s ms | %s ms | %s ms | %s ms | %s ms |" % (r["clients"], r["p50_ms"], r["p99_ms"],
                  r["prepare_ms"], r["write_ms"], r["commit_ms"]))
    size = read(res, "bench-size.csv")
    if size:
        print("\nRecord size (8 clients, fsync):\n")
        print("| Payload | Appends/s | MB/s | Median latency |")
        print("|---:|---:|---:|---:|")
        for r in size:
            print("| %s B | %s | %s | %s ms |" % ("{:,}".format(int(r["size"])), "{:,.0f}".format(float(r["throughput_per_s"])),
                  r["mb_per_s"], r["p50_ms"]))
    print()


def main():
    res = sys.argv[1] if len(sys.argv) > 1 else "results"
    for fn in (crashtest, nodedup, chaos, failover, recovery, rereplicate, bench):
        fn(res)


if __name__ == "__main__":
    main()
