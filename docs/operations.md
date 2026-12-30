# Local Operations Guide

This guide captures the fastest way to demonstrate the 10-node RainStorm/HyDFS cluster locally.

## Prerequisites

- Docker and Docker Compose
- Go 1.26 or newer for local binary builds
- `tmux` for the optional monitoring layout

## Quick Demo

```bash
make build-docker
make up
make test
make demo
make down
```

`make up` starts one leader/introducer node and nine worker nodes. Each node runs SWIM membership, HyDFS storage, and RainStorm stream processing services.

`make demo` uploads a dataset to HyDFS, submits a 2-stage filter+count pipeline with exactly-once semantics, waits for completion, and checks the aggregated results against ground truth (pattern `STOP`: 34 rows, 14 unique sign messages).

To re-run the demo, reset first — each task's write-ahead log persists in the HyDFS volumes, so a second job would recover the first job's state:

```bash
make reset && make demo
```

## End-to-End Test Suite

```bash
./scripts/mp4/run_test.sh 1    # filter & count, verified against ground truth
./scripts/mp4/run_test.sh 2    # exactly-once, killing a grep task mid-run
./scripts/mp4/run_test.sh 2 STOP 4 count    # same, killing the task that holds the counts
./scripts/mp4/run_test.sh 3    # autoscaling under load
```

Each run resets the cluster, uploads data, submits the job, collects per-task outputs from all containers, and runs the matching `verify_test*.sh` script.

## Useful Commands

```bash
make logs      # stream all container logs
make status    # show container state and exposed ports
make tmux      # open node1 CLI, logs, and shell panes
make node1     # attach to the node1 interactive CLI
```

Detach from `docker attach node1` without stopping the container with `ctrl+a`, then `ctrl+d`.

## Fault Tolerance Check

With the cluster running and no job in progress:

```bash
docker stop node5
make logs
```

SWIM should mark the node failed within about 6 seconds, and HyDFS should re-replicate its files to the next nodes in the ring. The leader does not reschedule stream tasks from a lost node, so a job running at that moment does not finish. To test recovery of a stream task, use Test 2 above.

## Artifact Policy

Runtime logs, built binaries, and local Docker storage are intentionally ignored. Benchmark CSVs and plots may stay in the repository when they are small enough to explain system behavior, but new large raw datasets should be kept outside Git.
