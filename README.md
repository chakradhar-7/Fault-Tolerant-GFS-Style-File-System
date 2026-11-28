# GFS with Reliable Append and Metadata Recovery

Distributed Systems course project by Kotha Chakradhar (2025201053) and Kagana Karthikeya (2025201071).

A GFS-style file system with **exactly-once record append**: every append carries a request ID that the
client logs before sending; the completion status of every request ID lives in metadata replicated on three
masters with Raft, so a retry after a master crash is answered with the original result instead of writing
the record twice. Five chunk servers store the data (three replicas per chunk). Tested with 1,200 crash
trials at 12 named crash points, random-fault runs and a Docker deployment: no lost acknowledged appends and
no duplicates; with deduplication switched off, the same crashes produce 253 duplicates.

| Folder | Contents |
|---|---|
| [gfs/](gfs/) | The implementation (Go), tests, experiment harness, results and plots. Start with [gfs/README.md](gfs/README.md); [gfs/RUNNING.md](gfs/RUNNING.md) explains how to run and visualize everything. |
| [gfs/docs/explainer.html](gfs/docs/explainer.html) | Illustrated end-to-end walkthrough (download and open in a browser). |
| [report/](report/) | Final report ([PDF](report/Team19_Project14_Report.pdf) and LaTeX source). |
| [writeup/](writeup/) | Project scope write-up submitted at the start. |

Quick start (Go 1.26 or later):

```sh
cd gfs
make build && make test
bin/gfs lab demo              # crash the master during an append; the retry is deduplicated
bin/gfs lab demo --no-dedup   # the same without deduplication: the record is stored twice
```
