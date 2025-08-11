# Kafka Practice — Install & Run (Docker + Spring Boot)

## Table of Contents
- [Kafka Practice — Install & Run (Docker + Spring Boot)](#kafka-practice--install--run-(docker-+-spring-boot))
  - [Prerequisites](#prerequisites)
  - [1) Start Infra (Kafka, Prometheus, Grafana)](#1)-start-infra-(kafka-prometheus-grafana))
- [Wait until kafka is healthy](#wait-until-kafka-is-healthy)
    - [Linux note](#linux-note)
  - [2) Create Topic](#2)-create-topic)
  - [3) Run the Apps](#3)-run-the-apps)
- [App on http://localhost:8081](#app-on-httplocalhost8081)
- [App on http://localhost:8082](#app-on-httplocalhost8082)
  - [4) Send Sample Events](#4)-send-sample-events)
  - [5) Explore Metrics & Dashboards](#5)-explore-metrics--dashboards)
  - [6) Offset Reset Examples (Replay Prep)](#6)-offset-reset-examples-(replay-prep))
  - [7) Shut Down](#7)-shut-down)
  - [Repository Contents (What’s in the ZIP)](#repository-contents-(what’s-in-the-zip))
    - [Solutions Included](#solutions-included)
    - [Good References](#good-references)
  - [Running the Apps INSIDE Docker](#running-the-apps-inside-docker)
    - [Option A — Dev (hot reload-ish via `bootRun`)](#option-a--dev-(hot-reload-ish-via-bootrun))
- [live-app on :8081, replay-app on :8082](#live-app-on-8081-replay-app-on-8082)
- [Edit code locally; containers run gradle bootRun reading mounted sources.](#edit-code-locally;-containers-run-gradle-bootrun-reading-mounted-sources)
    - [Option B — Production-like images (bootJar)](#option-b--production-like-images-(bootjar))
  - [Common Live Replay Scenarios](#common-live-replay-scenarios)
    - [Typical Safe Pattern](#typical-safe-pattern)
  - [Live Replay Pattern Diagram](#live-replay-pattern-diagram)
  - [Live Replay Pattern (Diagram)](#live-replay-pattern-(diagram))
  - [Dual-Flow Replay + Live with Watermark Merge (Diagram)](#dual-flow-replay-+-live-with-watermark-merge-(diagram))
  - [Watermark Merge — Concept & Implementation](#watermark-merge--concept--implementation)
    - [How it Works](#how-it-works)
    - [Implementation Outline (Spring Kafka)](#implementation-outline-(spring-kafka))
    - [Prometheus Alerts (ETA)](#prometheus-alerts-(eta))


This repo lets you spin up **Kafka + Prometheus + Grafana** with Docker and run the **live** and **replay** Spring Boot apps locally.

## Prerequisites
- Java 21
- Gradle 8.9 (or run `gradle wrapper --gradle-version 8.9`)
- Docker (and Docker Compose v2)
- (Optional) curl

## 1) Start Infra (Kafka, Prometheus, Grafana)
```bash
docker compose up -d
# Wait until kafka is healthy
docker compose ps
```

> **Grafana**: http://localhost:3000 (anonymous login enabled)  
> **Prometheus**: http://localhost:9090

### Linux note
`host.docker.internal` may not resolve on Linux. Options:
- Replace `host.docker.internal` with your host IP in `dashboards/prometheus/prometheus.yml`, e.g. `192.168.x.x:8081` and `:8082`.
- Or run Spring Boot apps inside Docker and point Prometheus to container names.

## 2) Create Topic
```bash
docker exec -it kp-kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create --topic orders.v1 --partitions 3 --replication-factor 1
```

## 3) Run the Apps
In one terminal:
```bash
./gradlew :live-app:bootRun
# App on http://localhost:8081
```
In another terminal:
```bash
./gradlew :replay-app:bootRun
# App on http://localhost:8082
```

## 4) Send Sample Events
```bash
curl -X POST "http://localhost:8081/orders/demo?customerId=u1&total=10.5"
curl -X POST "http://localhost:8081/orders/demo?customerId=u2&total=42.0"
```

## 5) Explore Metrics & Dashboards
- Prometheus scrapes `/actuator/prometheus` from both apps.
- Grafana auto-provisions a dashboard: **Kafka Replay & Live Consumers** under the *Kafka* folder.

## 6) Offset Reset Examples (Replay Prep)
```bash
docker exec -it kp-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --describe --group orders-live

docker exec -it kp-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --group orders-replay \
  --topic orders.v1 --reset-offsets --to-earliest --execute
```

## 7) Shut Down
```bash
docker compose down -v
```

---

## Repository Contents (What’s in the ZIP)

```
kafka-practice/
  common/                # Shared DTOs, e.g., Order
  live-app/              # REST producer + live consumer (TODOs & configs)
  replay-app/            # Replay consumer (timestamp seek hooks, output topic)
  mirror-replay/         # Template for mirror-cluster replays
  dashboards/
    prometheus/          # Prometheus scrape config
    grafana/
      provisioning/      # Auto-provisioned datasource + dashboards
      dashboards/        # Kafka Replay dashboard JSON
  docker-compose.yml     # Kafka + Prometheus + Grafana stack
  README.md              # Overview + quick start
  INSTALL.md             # This file (full install & usage)
  EXERCISES.md           # Exercises per level + hints
  solutions/             # Reference solutions for key exercises
  settings.gradle.kts
  build.gradle.kts
```

### Solutions Included
- **Manual Acks + Error Handling (DLT)**
- **Dead Letter Topic (DLQ)**
- **Replay with Timestamp Seek + Produce to Output**

### Good References
- Apache Kafka Docs — https://kafka.apache.org/documentation/
- Spring for Apache Kafka — https://docs.spring.io/spring-kafka/reference/
- Testcontainers Kafka — https://www.testcontainers.org/modules/kafka/
- Micrometer Prometheus — https://micrometer.io/docs/registry/prometheus
- Kafka Semantics (EOS) — https://kafka.apache.org/documentation/#semantics


---

## Running the Apps INSIDE Docker

### Option A — Dev (hot reload-ish via `bootRun`)
```bash
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d
# live-app on :8081, replay-app on :8082
# Edit code locally; containers run gradle bootRun reading mounted sources.
```

### Option B — Production-like images (bootJar)
```bash
docker compose build live-app-img replay-app-img
docker compose up -d live-app-img replay-app-img
```

> Both options connect to the Kafka broker at `kp-kafka:9092` inside the compose network.  
> Prometheus scrapes your apps at host ports 8081/8082 (adjust targets on Linux if needed).

---

## Common Live Replay Scenarios

Live replay in Kafka is essential when you need to **reprocess historical events** without stopping or disrupting the live consumer flow. 
Here are the most common real-world scenarios:

1. **Data Recovery (Error Correction)**
   - **When:** A bug caused incorrect processing; you need to re-run logic on past events.
   - **Example:** Tax calculation bug fixed; replay all invoices from the start of the month.
   - **Benefit:** Fixes historical data without interrupting live processing.

2. **System or Pipeline Migrations**
   - **When:** Moving to a new database or downstream sink.
   - **Example:** Migrate notifications from an old engine to a new one, populating it via replay.
   - **Benefit:** Populate new systems while keeping live events flowing.

3. **New Features Requiring Past Data**
   - **When:** Adding a feature that needs historical events to work effectively.
   - **Example:** Launch a recommendation engine and replay last 6 weeks of purchases to train it.
   - **Benefit:** Immediate availability of data for new features.

4. **Auditing, Compliance, Forensics**
   - **When:** Need an exact reproduction of events in a timeframe.
   - **Example:** Audit a day’s transactions in a bank system for fraud investigation.
   - **Benefit:** Reproduce and analyze the exact event flow safely.

5. **Rebuilding Projections or Materialized Views**
   - **When:** Materialized views, indexes, or caches are corrupted or outdated.
   - **Example:** Rebuild Elasticsearch index from the original Kafka topic.
   - **Benefit:** Kafka acts as the source of truth.

6. **Testing and Validation of Changes**
   - **When:** Validate new logic with real data without impacting production.
   - **Example:** Compare scoring algorithm results between old and new versions using the same data.
   - **Benefit:** Deterministic, realistic testing.

7. **Reprocessing with New Business Rules or ML Models**
   - **When:** Updated rules or retrained models require recalculating past outputs.
   - **Example:** Replay interactions with a new recommendation model for consistent historical predictions.
   - **Benefit:** Consistent metrics and predictions without gaps.

### Typical Safe Pattern
1. Keep the **live consumer** running with its own group ID.
2. Launch a **replay consumer** with a different group ID starting from historical offsets.
3. Process and write output to a different topic or idempotent sink.
4. Stop replay when lag reaches ~0.



---

## Live Replay Pattern Diagram

Below is a visual representation of the **typical live replay pattern** in Kafka.

![Live Replay Pattern](live_replay_pattern.png)

- **Live Consumer** reads from latest offsets, processing events in real-time.
- **Replay Consumer** starts from historical offsets (e.g., earliest or a timestamp), processes them, and writes to a separate output or idempotent sink.
- Both run in parallel without interfering with each other.


## Live Replay Pattern (Diagram)
![Live Replay Pattern](assets/live_replay_pattern.png)


## Dual-Flow Replay + Live with Watermark Merge (Diagram)
![Dual Flow Replay + Live](assets/dual_flow_replay_live.png)

---

## Watermark Merge — Concept & Implementation

**What is Watermark Merge?**  
When running **both a live consumer and a replay consumer** at the same time, there is a moment when the replay catches up to the point where the live stream started.  
The **watermark** is the exact offset position per partition that marks the boundary between historical (replay) events and live events.

Without a watermark merge, you risk:
- **Duplicating** events (processing same offset in both flows)
- **Missing** events (gap between replay and live handoff)
- **Breaking ordering** for events with the same key

**Why use it?**
- Guarantees per-partition ordering
- Smooth handover from replay to live without gaps/overlaps
- Allows both consumers to run concurrently

### How it Works

1. **Snapshot end offsets** at the moment the live consumer starts (or when replay is initiated).  
   ```java
   Map<TopicPartition, Long> watermarkOffsets = consumer.endOffsets(partitions);
   ```

2. **Replay consumer** starts from its historical offset and processes until it reaches the watermark offset for each partition.

3. **Merge processor** receives events from **both live and replay flows**:
   - If `record.offset() <= watermark[partition]` → replay stream is the source of truth.
   - If `record.offset() > watermark[partition]` → live stream is the source of truth.

4. Once replay reaches watermark on all partitions, **stop replay**.

### Implementation Outline (Spring Kafka)

**Step 1 — Get Watermarks**
Use an **AdminClient** or a `KafkaConsumer` in setup mode:
```java
try (AdminClient admin = AdminClient.create(props)) {
    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> offsets =
        admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get();
    offsets.forEach((tp, info) -> watermarkMap.put(tp, info.offset()));
}
```

**Step 2 — Tag Streams**
- Use two listener containers: one for live, one for replay.
- Add metadata (`isReplay=true/false`) in processing stage.

**Step 3 — Merge Logic**
```java
void merge(Event e) {
    TopicPartition tp = new TopicPartition(e.topic(), e.partition());
    long watermark = watermarkMap.get(tp);
    if (e.offset() <= watermark && e.isReplay()) {
        process(e);
    } else if (e.offset() > watermark && !e.isReplay()) {
        process(e);
    }
}
```

**Step 4 — Stop Replay**
```java
if (replayOffsetsReachedWatermark()) {
    stopReplayContainer();
}
```

**Best Practices**
- Keep **watermark map immutable** during the run.
- Ensure **idempotency** on downstream processing.
- Log lag and progress towards watermark per partition.
- Use **metrics** (lag, ETA) to monitor replay completion.

For the visual representation, see:  
![Dual Flow Replay + Live](assets/dual_flow_replay_live.png)


### Prometheus Alerts (ETA)
- Rule file: `dashboards/prometheus/alerts.yml` (loaded via `rule_files`).
- Alert **ReplayStuckETA** fires if `replay_eta_seconds` does not decrease for 10 minutes.
- To receive notifications, configure **Alertmanager** and point Prometheus to it.
