
# Apache Kafka 80/20 Guide – Basics + Advanced (Live Replays & Live Consumers)

## 📌 Part 1 – Kafka Basics (80/20)

### 1. Kafka’s Core Model
- **Topic**: Named stream of records.
- **Partition**: Ordered, immutable sequence of records.
- **Offset**: Position of a record in a partition.
- **Broker**: Kafka server that stores and serves messages.
- **Producer**: Writes messages to a topic.
- **Consumer**: Reads messages from a topic.
- **Consumer Group**: Set of consumers sharing work.

### 2. Delivery Semantics
- **At-most-once**: Process before committing offset.
- **At-least-once** *(default)*: Commit offset after processing (may get duplicates).
- **Exactly-once**: Requires producer idempotence + transactions.

### 3. Retention & Compaction
- **Time-based**: `log.retention.hours` (default 168h/7d)
- **Size-based**: `log.retention.bytes`
- **Compacted topics** keep only latest record for each key.

### 4. Partitioning Strategies
- **Key-based** (deterministic routing)
- **Round-robin** (even distribution)
- **Custom partitioners** for advanced routing.

### 5. Core CLI Commands
```bash
# List topics
kafka-topics --bootstrap-server localhost:9092 --list

# Create topic
kafka-topics --bootstrap-server localhost:9092 --create   --topic my-topic --partitions 3 --replication-factor 1

# Describe topic
kafka-topics --bootstrap-server localhost:9092 --describe --topic my-topic

# Produce messages
kafka-console-producer --broker-list localhost:9092 --topic my-topic

# Consume messages from earliest
kafka-console-consumer --bootstrap-server localhost:9092 --topic my-topic --from-beginning

# Check consumer groups
kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Describe group
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group my-group
```

---

## 📌 Part 2 – Intermediate/Advanced 80/20 (Live Replays & Live Consumers)

### 1. Consumer Groups & Offset Control
- Offset = "bookmark" per partition per group.
- Create a **new group** for replay.
- Use `seek()` API or `--reset-offsets` CLI.

### 2. Replay Patterns
- **Dual consumers**: One replay, one live → merge results.
- **Seek & catch-up**: Move to old offset, read until live position.
- **Separate replay topics**: Avoid disturbing production traffic.

### 3. Throughput Tuning
- `max.poll.records`, `fetch.max.bytes`, `fetch.min.bytes` control replay pace.
- Pause/resume consumers to avoid backpressure.

### 4. Monitoring
- Key metrics: `consumer_lag`, `records-consumed-rate`, `records-lag-max`.
- Use Prometheus + Grafana for alerts.

### 5. Idempotency
- Avoid duplicates when replaying by:
  - Deduplication in consumers.
  - Idempotent producers with `enable.idempotence=true`.

---

## 📌 Part 3 – Cheat Sheet & Diagram

### Kafka Replay Workflow
```
   +-------------+       +----------------+
   | Replay Cons |       | Live Consumer  |
   | group=G_re  |       | group=G_live   |
   +------+------+       +-------+--------+
          |                      |
    Seek to old offset           |
          |                      |
          v                      v
   Catch-up until                Consume from latest
   reaching live position        in real-time
          |__________________________merge_________________________|
```

### CLI Commands for Replays
```bash
# Reset offsets for a consumer group to earliest
kafka-consumer-groups --bootstrap-server localhost:9092   --group my-replay-group --topic my-topic   --reset-offsets --to-earliest --execute

# Reset to a specific timestamp
kafka-consumer-groups --bootstrap-server localhost:9092   --group my-replay-group --topic my-topic   --reset-offsets --to-datetime 2025-08-10T10:00:00.000 --execute

# Check lag for a group
kafka-consumer-groups --bootstrap-server localhost:9092   --describe --group my-replay-group
```

### Monitoring Essentials
| Metric                  | Why it matters |
|------------------------|----------------|
| `consumer_lag`         | Replay speed & catch-up ability |
| `records-consumed-rate`| Processing throughput |
| `fetch-latency-avg`    | Broker → consumer health |
| `records-lag-max`      | Worst-case delay per partition |

---

## 📌 Why Consumer Groups are Needed

A **consumer group** in Kafka allows multiple consumers to coordinate so they can process messages in parallel without duplication, while also tracking progress (offsets) for each group independently.

### 1. Parallelism without duplication
- Each partition is read by only **one consumer** in a group at a time.
- Multiple consumers in the **same group** share the partitions between them.
- Consumers in **different groups** each get their own full copy of the data.

### 2. Automatic load balancing
- When consumers join or leave a group, Kafka automatically reassigns partitions.
- No need for manual partition assignment in most cases.

### 3. Offset tracking per group
- Group ID is the key for storing offsets in Kafka’s internal topic `__consumer_offsets`.
- This ensures each group has its own independent reading position.

### 4. Basis for replays
- You can replay data by creating a **new group** or **resetting offsets** for an existing group.
- This allows you to reprocess data without affecting live consumers.

### 5. Scaling horizontally
- Scaling is as simple as running more instances with the same group ID.
- Maximum parallelism is limited by the number of partitions.

### Diagram – Same group vs different groups

```
Topic: orders  (3 partitions: P0, P1, P2)

Case 1 – Same Group ("groupA"):
+-----------+      +-----------+
| Consumer1 | ---> | P0        |
|           |      | P1        |
+-----------+      +-----------+
                      ↑
+-----------+      +-----------+
| Consumer2 | ---> | P2        |
+-----------+

Result: Partitions split among consumers, no duplicates.

Case 2 – Different Groups ("groupA" and "groupB"):
Group A:
  C1A -> P0,P1,P2
Group B:
  C1B -> P0,P1,P2

Result: Both groups read ALL partitions independently (duplication between groups is intentional).
```
