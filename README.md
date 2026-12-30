# Distributed Stream Processing System

[![CI](https://github.com/SeanKraemer/distributed-stream-processor/actions/workflows/ci.yml/badge.svg)](https://github.com/SeanKraemer/distributed-stream-processor/actions/workflows/ci.yml)

A distributed, fault-tolerant stream processing framework built from scratch in Go. The system implements a full distributed computing stack — gossip-based failure detection, a consistent-hashing distributed file system, and a real-time stream processing engine with exactly-once semantics and dynamic autoscaling — all running across a 10-node cluster simulated locally via Docker Compose.

Originated as the cumulative project for UIUC's CS 425 Distributed Systems graduate course (Fall 2025); the stage-by-stage requirements are summarized in [docs/REQUIREMENTS.md](docs/REQUIREMENTS.md).

![Demo: cluster boot, SWIM membership, HyDFS replication, and a streaming job surviving a mid-run task kill with exactly-once results](docs/demo.gif)

*One take, no cuts: 10-node cluster boots, SWIM membership converges, a dataset replicates to 3 HyDFS nodes, a streaming job starts — then a live worker task is killed mid-stream. The leader detects the failure, restarts the task on another node, and the final counts are still exact with zero duplicates.*

---

## Architecture

```
  Client
    │  submit job (TCP)
    ▼
┌──────────────────────────────────────────────────────────┐
│  Leader (node1)                                          │
│                                                          │
│  ┌──────────────┐   ┌──────────────┐                     │
│  │ RainStorm RM │   │ SWIM Member  │                     │
│  │ (scheduler)  │   │ (gossip/UDP) │                     │
│  └──────┬───────┘   └──────────────┘                     │
│         │ assign tasks                                   │
└─────────┼────────────────────────────────────────────────┘
          │
          ▼ (TCP, hash-partitioned tuples)
┌──────────────────────────────────────────────────────────┐
│  Workers (node2–node10)                                  │
│                                                          │
│   Stage 1 Tasks           Stage 2 Tasks                  │
│   ┌──────────┐            ┌──────────┐                   │
│   │ Operator │ ─tuples──► │ Operator │ ─► HyDFS output   │
│   │ (filter) │            │ (count)  │                   │
│   └──────────┘            └──────────┘                   │
│                                                          │
│   Each worker also runs: HyDFS node + SWIM member        │
└──────────────────────────────────────────────────────────┘
          │  ▲
          │  │  replicated file I/O (TCP)
          ▼  │
┌──────────────────────────────────────────────────────────┐
│  HyDFS — Distributed File System                         │
│  Consistent hashing ring, 3× replication                 │
│  Per-client append ordering + eventual consistency       │
└──────────────────────────────────────────────────────────┘
```

---

## Core Subsystems

### 1. Stream Processing Engine — RainStorm (`pkg/rainstorm/`)

- Leader-worker model: leader schedules tasks, workers execute operator binaries
- Up to 3 pipeline stages; parallel tasks per stage with hash partitioning
- Operator types: **Filter** (grep), **Transform** (field extraction), **AggregateByKey** (count)
- User-defined operators are standalone binaries, decoupled from the framework
- Two key features:
  - **Exactly-once semantics**: every tuple is committed to a write-ahead log in HyDFS before it is ACKed; a restarted task replays its log to rebuild its state
  - **Dynamic autoscaling** (separate mode): ResourceManager monitors per-task throughput and adds/removes tasks at runtime

### 2. Distributed File System — HyDFS (`pkg/fileops/`, `pkg/storage/`)

- Flat namespace, consistent hashing ring for O(1) file routing
- 3× replication across successor nodes in the ring
- Operations: `create`, `get`, `append`, `merge`
- Guarantees: per-client append ordering, read-your-writes, eventual consistency
- Automatic re-replication and re-balancing on node join/leave

### 3. Failure Detection — SWIM Gossip Protocol (`pkg/membership/`)

- Each node maintains a full membership list updated via UDP gossip
- Direct ping + indirect ping-request for failure detection
- Suspicion mechanism reduces false positives under packet loss
- Converges across 10 nodes within 3–6 seconds of a failure

### 4. Distributed Log Query (`pkg/logging/`)

- Parallel grep across all live cluster nodes
- Used for cluster-wide debugging and monitoring

---

## Running Locally

**Requirements:** Docker, Docker Compose, Go 1.26+

For a concise operator-focused walkthrough, see [docs/operations.md](docs/operations.md).

```bash
# 1. Build the Docker image (first time only, or after code changes)
make build-docker

# 2. Start the 10-node cluster
make up

# 3. Verify all 10 nodes joined (SWIM membership table)
make test

# 4. Run the end-to-end demo: upload a dataset to HyDFS, submit a
#    2-stage filter+count pipeline with exactly-once semantics, and
#    check the results against ground truth
make demo

# 5. Stop the cluster
make down
```

Write-ahead logs persist in the HyDFS volumes and are named after task IDs, so a second job would recover the first job's state. Re-running the demo needs a clean slate:

```bash
make reset && make demo
```

To submit a job by hand (the CLI takes positional arguments — stages, tasks per stage, one operator + args per stage, then source, destination, exactly-once, autoscale, input rate, and low/high watermarks):

```bash
docker exec node1 ./rainstorm-cli \
  2 3 \
  grep --pattern=STOP --column=4 \
  count \
  dataset1.csv output.txt \
  true false 100 10 50
```

You can also attach to node1's interactive CLI with `make node1` (detach with `ctrl+a` then `ctrl+d`) — run `help` there for HyDFS and membership commands. Set `LOG_LEVEL=debug` before `make up` to enable per-tuple diagnostics in the node logs.

### Fault tolerance demo

```bash
# Kill the task that holds the running counts, mid-stream:
./scripts/mp4/run_test.sh 2 STOP 4 count

# The worker reports the crash and the leader restarts the task
# The restarted task replays its write-ahead log and carries on
# The script compares every count with ground truth
```

To see failure detection and storage recovery, stop a node while no job is running:

```bash
docker stop node5   # SWIM marks it failed within ~6 seconds; HyDFS re-replicates its files
```

---

## Testing

Unit tests cover the deterministic cores of each subsystem — the consistent-hash ring (including the minimal-movement redistribution property), SWIM membership state transitions, the HyDFS block store's per-client sequencing and merge ordering, RainStorm's hash partitioning, and the operators. The exactly-once tests run the real operator binaries and `kill -9` them mid-stream:

```bash
go test ./... -race
```

End-to-end behavior is exercised against the live cluster:

```bash
./scripts/mp4/run_test.sh 1   # filter & count, verified against ground truth
./scripts/mp4/run_test.sh 2   # exactly-once, killing a grep task mid-run
./scripts/mp4/run_test.sh 2 STOP 4 count   # same, killing the task that holds the counts
./scripts/mp4/run_test.sh 3   # autoscaling under load
```

CI runs build, vet, gofmt, the race-enabled test suite, golangci-lint, and a Docker job that boots the full 10-node cluster, asserts membership converges, and kills a `count` task mid-job to check exactly-once.

---

## Project Structure

```
.
├── main.go                   # Node server entrypoint (SWIM + HyDFS + RainStorm)
├── cmd/cli/main.go           # Job submission CLI
├── pkg/
│   ├── membership/           # SWIM gossip failure detector
│   ├── fileops/              # HyDFS file coordinator + replica handler
│   ├── storage/              # Block-level storage engine
│   ├── hashing/              # Consistent hashing ring
│   ├── rainstorm/            # Stream processing (leader, worker, API)
│   ├── logging/              # Distributed log query
│   └── common/               # Shared config and types
├── ops/                      # Stream operator binaries
│   ├── grep/                 # Filter operator
│   ├── count/                # AggregateByKey operator
│   ├── transform/            # Transform operator
│   ├── identity/             # Pass-through (baseline)
│   ├── echo/                 # Echo operator
│   └── output/               # Output writer
├── scripts/
│   ├── local/                # Docker cluster management scripts
│   ├── mp4/                  # End-to-end demo and verification scripts
│   └── experiments/          # RainStorm vs Spark scripts (see the note under Performance)
├── spark_apps/               # Spark equivalents of the two pipelines
├── data/                     # Sample datasets
├── experiment_results/       # CSVs from the course report (see Performance)
├── plots/                    # Charts from the course report (see Performance)
├── Dockerfile
├── docker-compose.yml        # 10-node cluster definition
└── Makefile
```

---

## Performance

The cost of exactly-once, measured on one 2-core machine running all 10 containers: a filter+count job over `data/synthetic_large.csv` (10,000 rows, 3 tasks per stage, no rate limit), 3 runs each.

| Mode | Job time | Throughput |
|---|---|---|
| Exactly-once off | 6-7 s | ~1,600 rows/s |
| Exactly-once on | 33-41 s | ~270 rows/s |

With it on, each tuple waits for a confirmed HyDFS write at every stage before it is ACKed. Both modes produced exactly the right counts in these failure-free runs.

**Retracted:** this section used to compare RainStorm with Spark Streaming (3.2-4.4× slower, but more consistent). Those RainStorm numbers were wrong. The benchmark script waited a fixed 45 or 60 seconds instead of timing the job, so it measured the wait. The original CSVs and charts are still in `experiment_results/` and `plots/` as a record of the course report.

---

## Fault Tolerance Model

- **Failure detection:** SWIM with suspicion — O(log n) convergence, tunable false-positive rate
- **Storage failures:** HyDFS re-replicates to 3 successors when a node leaves; re-balances on join
- **Task failures (exactly-once):** For each tuple, a task delivers its outputs and waits for their ACKs, appends the tuple to a write-ahead log in HyDFS and waits for the write to be confirmed, and only then ACKs upstream. A restarted task replays the log to rebuild operator state such as counts. Output IDs are deterministic, so anything sent twice is dropped downstream. See [`pkg/rainstorm/exactly_once.go`](pkg/rainstorm/exactly_once.go).
- **Task failures (autoscaling mode):** At-least-once delivery; duplicates possible but throughput is maintained. Rescaling is not epoch-coordinated, so a small number of in-flight tuples can be lost or duplicated at the moment tasks are added or drained — the autoscaling verifier allows a 0.5% tolerance for this
- **Worker node failure:** HyDFS recovers its files, but the leader does not reschedule the stream tasks that ran there, so a running job does not finish
- **Source task and leader failure:** Not tolerated

---

## Design Notes & Limitations

- Single leader is a bottleneck and single point of failure for the control plane
- Autoscaling and exactly-once are mutually exclusive (autoscaling uses at-least-once)
- Practical cluster size: tested up to 10 nodes; SWIM gossip scales to hundreds but the HyDFS coordinator is not distributed
- A write-ahead log lives on one HyDFS replica until the file is merged, so losing that node mid-job loses the log
- Exactly-once covers each task's committed output file. The copy appended to the HyDFS destination is best effort and could repeat lines if a sink crashes in its last moments
- Write-ahead logs are keyed by task ID, so consecutive jobs share state — reset the cluster (`make reset`) between runs rather than relying on job isolation
- HyDFS create replication waits a fixed delay for the pipelined ACK instead of tracking per-request ACKs; failures surface later through re-replication and merge
- Final job output is collected from per-worker files out-of-band (`scripts/mp4/collect_output.sh`) rather than merged into HyDFS by the leader
- Two parallel ring implementations exist (`pkg/hashing` using SHA-256 with liveness filtering; `pkg/fileops` using SHA-1 without it) — drift from an earlier coordinator design rather than intent. Kept as-is and pinned by tests; unifying on the SHA-256 ring is the obvious refactor
- Autoscaling decisions require the watermark breach to be sustained for ~3 s, observe a cooldown between scaling events, and never scale the source stage; downscaled tasks drain via routing-table update and EOF markers before exiting
- No encryption or authentication on inter-node communication

---

## What I Learned

Building this system end-to-end reinforced several distributed systems principles that are easy to understand abstractly but hard to get right in practice:

- **Gossip is surprisingly robust** — SWIM's indirect ping-request dramatically reduces false positives under network congestion without adding much complexity.
- **Consistency is a spectrum** — HyDFS's per-client ordering guarantee is weaker than linearizability but sufficient for stream processing, and it's far easier to implement correctly.
- **Exactly-once is expensive** — waiting for a durable write before every ACK makes the same job about 6× slower here. Production systems like Kafka and Flink use epoch-based checkpointing to amortize this.
- **A passing demo is not a proof** — the original exactly-once demo only killed `grep`, which holds no state. Killing `count` lost its counts. The test that matters is the one that kills the task with something to lose.
- **Autoscaling and fault tolerance interact** — adding tasks mid-stream invalidates in-flight tuple routing tables, which is why the two features cannot be combined safely without a global coordination step.
- **Operator isolation is valuable** — making operators standalone binaries (rather than plugins or goroutines) made the system much easier to debug and test independently.

---

## Tech Stack

- **Language:** Go 1.26+
- **Communication:** TCP (control plane, file ops, tuple routing), UDP (SWIM gossip)
- **Storage:** Custom block store with append-only log semantics
- **Infrastructure:** Docker, Docker Compose
- **Benchmark scripts:** Apache Spark, Python (data generation + plotting)
