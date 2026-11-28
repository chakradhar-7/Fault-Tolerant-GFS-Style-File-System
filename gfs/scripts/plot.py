#!/usr/bin/env python3
"""Draw the report figures from the CSVs in a results directory.

Usage: python3 scripts/plot.py results     (needs matplotlib)
Figures are written to <results>/plots/*.png. Plots whose CSV is missing are
skipped.
"""
import csv
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

# Reference palette (light mode): chart chrome and the first three
# categorical slots, which are validated for all-pairs use.
SURFACE = "#fcfcfb"
INK = "#0b0b0b"
INK2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
AXIS = "#c3c2b7"
SERIES = ["#2a78d6", "#eb6834", "#1baf7a"]

plt.rcParams.update({
    "figure.facecolor": SURFACE,
    "axes.facecolor": SURFACE,
    "savefig.facecolor": SURFACE,
    "font.family": ["Helvetica", "Arial", "DejaVu Sans"],
    "font.size": 9,
    "axes.edgecolor": AXIS,
    "axes.linewidth": 0.8,
    "axes.labelcolor": INK2,
    "axes.titlecolor": INK,
    "axes.titlesize": 10,
    "axes.titleweight": "bold",
    "axes.titlelocation": "left",
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "axes.grid.axis": "y",
    "axes.axisbelow": True,
    "grid.color": GRID,
    "grid.linewidth": 0.6,
    "grid.linestyle": "-",
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "xtick.labelcolor": INK2,
    "ytick.labelcolor": INK2,
    "legend.frameon": False,
    "legend.labelcolor": INK2,
    "lines.linewidth": 2,
    "lines.markersize": 6,
})


def read(path):
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return list(csv.DictReader(f))


def save(fig, out, name):
    fig.tight_layout()
    path = os.path.join(out, name)
    fig.savefig(path, dpi=180)
    plt.close(fig)
    print("wrote", path)


def end_label(ax, x, y, text, color_index, dy=0):
    """Direct label at the end of a line, in secondary ink (never the series color)."""
    ax.annotate(text, (x, y), xytext=(6, dy), textcoords="offset points", va="center",
                fontsize=8, color=INK2)
    ax.plot([x], [y], marker="o", color=SERIES[color_index], markeredgecolor=SURFACE, markeredgewidth=1.5)


def log2_clients_axis(ax, xs):
    ax.set_xscale("log", base=2)
    ax.set_xticks(xs)
    ax.set_xticklabels([str(x) for x in xs])
    ax.minorticks_off()


def bench_throughput(res, out):
    modes = [("full", "full  (F_FULLFSYNC)"), ("fsync", "fsync"), ("none", "none")]
    data = [(label, read(os.path.join(res, "bench-%s.csv" % m))) for m, label in modes]
    data = [(l, rows) for l, rows in data if rows]
    if not data:
        return
    fig, ax = plt.subplots(figsize=(6.4, 3.4))
    xs = None
    ends = []
    for i, (label, rows) in enumerate(data):
        xs = [int(r["clients"]) for r in rows]
        ys = [float(r["throughput_per_s"]) for r in rows]
        ax.plot(xs, ys, color=SERIES[i], marker="o", label=label, markeredgecolor=SURFACE, markeredgewidth=1.5)
        ends.append((ys[-1], i, label))
    # Nudge end labels apart when two lines finish close together (log axis).
    ends.sort()
    offsets = [0] * len(ends)
    for k in range(1, len(ends)):
        if ends[k][0] / ends[k - 1][0] < 1.3:
            offsets[k - 1] -= 6
            offsets[k] += 6
    for (y, i, label), dy in zip(ends, offsets):
        end_label(ax, xs[-1], y, "%s  %s/s" % (label.split()[0], "{:,.0f}".format(y)), i, dy)
    log2_clients_axis(ax, xs)
    ax.set_yscale("log")
    ticks = [t for t in (10, 30, 100, 300, 1000, 3000, 10000, 30000)
             if ax.get_ylim()[0] <= t <= ax.get_ylim()[1] * 1.5]
    ax.set_yticks(ticks)
    ax.set_yticklabels(["{:,}".format(t) for t in ticks])
    ax.yaxis.set_minor_locator(matplotlib.ticker.NullLocator())
    ax.set_xlabel("concurrent clients")
    ax.set_ylabel("acknowledged appends per second (log scale)")
    ax.set_title("Append throughput by durability mode (1 KiB records)")
    ax.set_xlim(right=xs[-1] * 1.9)
    if len(data) > 1:
        ax.legend(loc="upper left")
    save(fig, out, "throughput.png")


def bench_latency(res, out):
    rows = read(os.path.join(res, "bench-fsync.csv"))
    if not rows:
        return
    xs = [int(r["clients"]) for r in rows]
    fig, ax = plt.subplots(figsize=(6.4, 3.2))
    for i, (key, label) in enumerate([("p50_ms", "median"), ("p99_ms", "99th percentile")]):
        ys = [float(r[key]) for r in rows]
        ax.plot(xs, ys, color=SERIES[i], marker="o", label=label, markeredgecolor=SURFACE, markeredgewidth=1.5)
        end_label(ax, xs[-1], ys[-1], "%s %.1f ms" % (label.split()[0], ys[-1]), i)
    log2_clients_axis(ax, xs)
    ax.set_ylim(bottom=0)
    ax.set_xlim(right=xs[-1] * 2.2)
    ax.set_xlabel("concurrent clients")
    ax.set_ylabel("append latency (ms)")
    ax.set_title("Append latency, fsync durability (1 KiB records)")
    ax.legend(loc="upper left")
    save(fig, out, "latency.png")


def bench_phases(res, out):
    rows = read(os.path.join(res, "bench-fsync.csv"))
    if not rows:
        return
    labels = [r["clients"] for r in rows]
    parts = [("prepare_ms", "prepare (Raft: reserve)"), ("write_ms", "write (3 replicas)"),
             ("commit_ms", "commit (Raft: COMMITTED)")]
    fig, ax = plt.subplots(figsize=(6.4, 3.2))
    bottom = [0.0] * len(rows)
    for i, (key, label) in enumerate(parts):
        vals = [float(r[key]) for r in rows]
        ax.bar(labels, vals, bottom=bottom, width=0.6, color=SERIES[i], label=label,
               edgecolor=SURFACE, linewidth=1.5)
        bottom = [b + v for b, v in zip(bottom, vals)]
    for x, total in zip(labels, bottom):
        ax.annotate("%.1f" % total, (x, total), xytext=(0, 3), textcoords="offset points",
                    ha="center", fontsize=8, color=INK2)
    ax.set_xlabel("concurrent clients")
    ax.set_ylabel("mean time per append (ms)")
    ax.set_title("Where an append spends its time (fsync durability)")
    ax.legend(loc="upper left")
    ax.set_ylim(top=max(bottom) * 1.25)
    save(fig, out, "phases.png")


def duplicates(res, out):
    base = read(os.path.join(res, "crashtest-nodedup.csv"))
    if not base:
        return
    ded = read(os.path.join(res, "crashtest.csv")) or []
    points, dups, trials = [], [], {}
    for r in base:
        if r["point"] not in points:
            points.append(r["point"])
            dups.append(0)
        dups[points.index(r["point"])] = int(r["duplicates"])  # cumulative per point
        trials[r["point"]] = trials.get(r["point"], 0) + 1
    with_dedup = {}
    for r in ded:
        with_dedup[r["point"]] = int(r["duplicates"])
    fig, ax = plt.subplots(figsize=(6.4, 3.0))
    ax.bar(points, dups, width=0.55, color=SERIES[0])
    for p, d in zip(points, dups):
        ax.annotate(str(d), (p, d), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8, color=INK2)
        ax.annotate("on: %d" % with_dedup.get(p, 0), (p, 0), xytext=(0, -24), textcoords="offset points",
                    ha="center", fontsize=8, color=MUTED, annotation_clip=False)
    n = max(trials.values())
    ax.set_ylabel("duplicate records stored\n(deduplication off)")
    ax.set_title("Duplicate records after %d crash trials per point" % n)
    ax.set_xlabel("crash point   (grey: duplicates with deduplication on)", labelpad=18)
    ax.set_ylim(top=max(dups) * 1.2 + 1)
    save(fig, out, "duplicates.png")


def failover(res, out):
    rows = read(os.path.join(res, "failover.csv"))
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.4, 3.2))
    for i, (key, label) in enumerate([("election_ms", "new leader ready"),
                                      ("first_ack_after_ms", "first acknowledged append")]):
        vals = sorted(float(r[key]) for r in rows)
        n = len(vals)
        ys = [(k + 1) / n for k in range(n)]
        med = vals[(n - 1) // 2]  # same median as scripts/summarize.py
        ax.step([0] + vals, [0] + ys, where="post", color=SERIES[i],
                label="%s (median %.0f ms)" % (label, med))
    ax.set_ylim(0, 1.05)
    ax.set_xlim(left=0)
    ax.set_xlabel("time after killing the leader (ms)")
    ax.set_ylabel("fraction of %d leader kills" % len(rows))
    ax.set_title("Leader failover under load")
    ax.legend(loc="lower right")
    save(fig, out, "failover.png")


def recovery(res, out):
    rows = read(os.path.join(res, "recovery.csv"))
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.4, 3.2))
    for i, (mode, label) in enumerate([("reserve", "nothing written: abort + pad"),
                                       ("write", "written, not committed: roll forward")]):
        pts = [r for r in rows if r["mode"] == mode]
        if not pts:
            continue
        xs = [int(r["pending"]) for r in pts]
        ys = [float(r["resolve_ms"]) for r in pts]
        ax.plot(xs, ys, color=SERIES[i], marker="o", label=label, markeredgecolor=SURFACE, markeredgewidth=1.5)
        end_label(ax, xs[-1], ys[-1], "%.0f ms" % ys[-1], i)
    ax.set_xscale("log")
    ax.set_xticks(sorted({int(r["pending"]) for r in rows}))
    ax.get_xaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
    ax.minorticks_off()
    ax.set_ylim(bottom=0)
    ax.set_xlabel("unfinished appends left by crashed clients")
    ax.set_ylabel("time for the new leader to resolve all (ms)")
    ax.set_title("Reconciling unfinished appends after leader failover")
    ax.legend(loc="upper left")
    save(fig, out, "recovery.png")


def rereplicate(res, out):
    rows = read(os.path.join(res, "rereplicate.csv"))
    if not rows:
        return
    labels = ["%s MB\n(%s replicas)" % (r["mb"], r["victim_chunks"]) for r in rows]
    detect = [float(r["detect_ms"]) / 1000 for r in rows]
    copy = [(float(r["restore_ms"]) - float(r["detect_ms"])) / 1000 for r in rows]
    fig, ax = plt.subplots(figsize=(6.4, 3.0))
    ax.bar(labels, detect, width=0.5, color=SERIES[0], label="failure detection (heartbeat timeout)",
           edgecolor=SURFACE, linewidth=1.5)
    ax.bar(labels, copy, bottom=detect, width=0.5, color=SERIES[1], label="re-replication",
           edgecolor=SURFACE, linewidth=1.5)
    for x, d, c in zip(labels, detect, copy):
        ax.annotate("%.1f s" % (d + c), (x, d + c), xytext=(0, 3), textcoords="offset points",
                    ha="center", fontsize=8, color=INK2)
    ax.set_ylabel("seconds after the chunk server died")
    ax.set_title("Restoring three replicas after a chunk server failure")
    ax.legend(loc="upper left")
    ax.set_ylim(top=max(d + c for d, c in zip(detect, copy)) * 1.3)
    save(fig, out, "rereplicate.png")


def record_size(res, out):
    rows = read(os.path.join(res, "bench-size.csv"))
    if not rows:
        return
    xs = [int(r["size"]) for r in rows]
    ys = [float(r["mb_per_s"]) for r in rows]
    fig, ax = plt.subplots(figsize=(6.4, 3.0))
    ax.plot(xs, ys, color=SERIES[0], marker="o", markeredgecolor=SURFACE, markeredgewidth=1.5)
    for x, y, r in zip(xs, ys, rows):
        ax.annotate("%.1f MB/s\n%.0f appends/s" % (y, float(r["throughput_per_s"])), (x, y), xytext=(0, 8),
                    textcoords="offset points", ha="center", fontsize=7.5, color=INK2)
    ax.set_xscale("log", base=2)
    ax.set_xticks(xs)
    ax.set_xticklabels(["%d B" % x if x < 1024 else "%d KiB" % (x // 1024) for x in xs])
    ax.minorticks_off()
    ax.set_ylim(0, max(ys) * 1.35)
    ax.set_xlabel("record payload size")
    ax.set_ylabel("payload throughput (MB/s)")
    ax.set_title("Throughput by record size (8 clients, fsync durability)")
    save(fig, out, "record-size.png")


def main():
    res = sys.argv[1] if len(sys.argv) > 1 else "results"
    out = os.path.join(res, "plots")
    os.makedirs(out, exist_ok=True)
    for fn in (bench_throughput, bench_latency, bench_phases, duplicates, failover, recovery,
               rereplicate, record_size):
        fn(res, out)


if __name__ == "__main__":
    main()
