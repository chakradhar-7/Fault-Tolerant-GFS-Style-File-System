#!/bin/sh
# Fault injection against the Docker Compose deployment. A 60-second workload
# runs while, one after another, the master leader is killed (SIGKILL), the next
# leader hits crash point M4 (crash after COMMIT, before replying), the leader is
# disconnected from the network, a chunk server is paused and another is killed.
# Then every fault is healed and the verifier checks invariants I1-I6.
# Usage: deploy/docker-faults.sh   (from the repository root; needs docker compose)
set -eu
cd "$(dirname "$0")"
dc() { docker compose -f docker-compose.yml "$@" 2>&1 | grep -v "orphan containers" || true; }
gfs() { docker compose -f docker-compose.yml run --rm -T client "$@" 2>&1 | grep -v "orphan containers"; }
leader() { gfs status | awk '/Leader \(ready\)/ {print $1; exit}'; }
say() { echo "$(date +%H:%M:%S) >>> $*"; }
running() { [ "$(docker inspect -f '{{.State.Running}}' "$(docker compose -f docker-compose.yml ps -aq "$1")")" = true ]; }

say "fresh cluster: 3 masters (Raft) + 5 chunk servers, each in its own container"
docker rm -f gfs-workload >/dev/null 2>&1 || true
docker compose -f docker-compose.yml --profile tools down -v --remove-orphans >/dev/null 2>&1
dc up -d --build >/dev/null
sleep 6
gfs status

say "workload: 8 clients appending for 60 s"
docker compose -f docker-compose.yml run -d --name gfs-workload client \
  workload --clients 8 --appends 0 --duration 60s --files /log/a,/log/b,/log/c,/log/d --logdir /logs \
  --csv /logs/workload.csv >/dev/null 2>&1
sleep 8

L=$(leader); say "fault 1: SIGKILL master leader $L"
dc kill -s SIGKILL "$L"; sleep 3; dc start "$L"
sleep 6

L=$(leader); say "fault 2: arm crash point M4 on leader $L (dies right after its next COMMIT, before replying)"
gfs failpoint "$L:7000" M4
for i in $(seq 1 40); do running "$L" || break; sleep 0.5; done
if running "$L"; then say "  M4 did not fire"; else say "  M4 fired: $L crashed after committing"; fi
sleep 2; dc start "$L"
sleep 6

L=$(leader); say "fault 3: disconnect leader $L from the network for 5 s"
C=$(docker compose -f docker-compose.yml ps -q "$L")
NET=$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$C")
docker network disconnect "$NET" "$C"; sleep 5
docker network connect --alias "$L" "$NET" "$C"
sleep 4

say "fault 4: pause chunk server cs2 for 5 s"
dc pause cs2; sleep 5; dc unpause cs2
sleep 3

say "fault 5: SIGKILL chunk server cs4, restart after 3 s"
dc kill -s SIGKILL cs4; sleep 3; dc start cs4

say "waiting for the workload to finish"
docker wait gfs-workload >/dev/null
docker logs gfs-workload 2>&1 | tail -1
docker rm gfs-workload >/dev/null
gfs status

say "verifying (waits for recovery and re-replication to finish)"
gfs verify --logdir /logs --rf 3 --quiesce 90s
