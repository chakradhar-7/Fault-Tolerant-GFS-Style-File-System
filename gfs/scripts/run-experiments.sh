#!/bin/sh
# Runs every experiment reported in results/ (about 1.5 hours on a laptop).
# Cluster data goes to $RUN (default ./run); summaries and CSVs to results/.
set -eu
cd "$(dirname "$0")/.."
BIN=${BIN:-bin/gfs}
RUN=${RUN:-run}
mkdir -p results

echo "== crash points: 12 points x 100 trials, verified after every trial"
$BIN lab crashtest --quiet --dir "$RUN/crashtest" --trials 100 --out results/crashtest.csv | tee results/crashtest.txt

echo "== baseline without deduplication"
$BIN lab crashtest --quiet --no-dedup --dir "$RUN/crashtest-nodedup" --trials 30 --points M4,C2,C3,P2 \
  --out results/crashtest-nodedup.csv | tee results/crashtest-nodedup.txt

echo "== random faults"
$BIN lab chaos --dir "$RUN/chaos" --duration 5m --seed 42 | tee results/chaos.txt
cp "$RUN/chaos/report.json" results/chaos-report.json
cp "$RUN/chaos/events.csv" results/chaos-events.csv
$BIN lab chaos --dir "$RUN/chaos-full" --duration 2m --seed 7 --durability full | tee results/chaos-full.txt

echo "== leader failover"
$BIN lab failover --quiet --dir "$RUN/failover" --trials 30 | tee results/failover.txt
cp "$RUN/failover/failover.csv" results/failover.csv

echo "== recovery of unfinished appends"
$BIN lab recovery --dir "$RUN/recovery" --pending 10,50,100,250,500,1000 | tee results/recovery.txt
cp "$RUN/recovery/recovery.csv" results/recovery.csv

echo "== re-replication"
$BIN lab rereplicate --dir "$RUN/rereplicate" --mb 8,32,64 | tee results/rereplicate.txt
cp "$RUN/rereplicate/rereplicate.csv" results/rereplicate.csv

echo "== throughput and latency"
for mode in full fsync none; do
  $BIN lab bench --quiet --durability "$mode" --dir "$RUN/bench-$mode" --clients 1,2,4,8,16,32 \
    --duration 10s | tee "results/bench-$mode.txt"
  cp "$RUN/bench-$mode/bench.csv" "results/bench-$mode.csv"
done
$BIN lab bench --quiet --no-dedup --dir "$RUN/bench-nodedup" --clients 1,2,4,8,16,32 --duration 10s \
  | tee results/bench-nodedup.txt
cp "$RUN/bench-nodedup/bench.csv" results/bench-nodedup.csv
$BIN lab bench --quiet --dir "$RUN/bench-size" --clients 8 --sizes 128,1024,8192,65536 --duration 10s --tag size \
  | tee results/bench-size.txt
cp "$RUN/bench-size/bench.csv" results/bench-size.csv

echo "== plots"
python3 scripts/plot.py results || echo "(install matplotlib to draw the plots)"
