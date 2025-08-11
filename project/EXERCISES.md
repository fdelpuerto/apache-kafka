# Exercises & Hints

## Table of Contents
- [Exercises & Hints](#exercises--hints)
  - [Level 1](#level-1)
  - [Level 2](#level-2)
  - [Level 3](#level-3)
  - [Level 4](#level-4)
    - [Level 3 / Exercise 10 — Merge Historical + Live (Watermark)](#level-3--exercise-10--merge-historical-+-live-(watermark))


Levels 1..4 as discussed. Each exercise lists Goal, Tasks, Success, Hints/Commands.
Search for `TODO(Level X/Y)` in code.

## Level 1
1) Hello Kafka (produce/consume)
2) Keyed Partitioning
3) At-least-once & manual acks

## Level 2
4) DLQ via DefaultErrorHandler + DLT
5) Micrometer → Prometheus → Grafana (lag/throughput)
6) Batch consumption & backpressure

## Level 3
7) Offset reset via CLI
8) Live Replay (new group)
9) Seek by timestamp (programmatic)
10) Merge historical + live (two pipelines)
11) Idempotent sink (dedup by event_id)
12) Transactions & EOS

## Level 4
13) Throttling & SLOs (ETA)
14) Multi-cluster replay (mirror)
15) Schema evolution with Registry
16) Observability deep-dive


### Level 3 / Exercise 10 — Merge Historical + Live (Watermark)
- **Goal:** Combine replay (historical) and live streams safely.
- **Read:** `WATERMARK_MERGE.md`.
- **Tasks:**
  1) Snapshot watermark using AdminClient endOffsets.
  2) Start replay at timestamp; track highestProcessed per partition.
  3) Stop when highestProcessed >= watermark-1 for all partitions.
  4) Produce to a single output topic using the same key (ordering preserved).
- **Success:** Replay completes automatically at watermark; live continues seamlessly.
- **Hints:** Expose metrics (lag, rate, ETA). Add alert when ETA ~ 0.
