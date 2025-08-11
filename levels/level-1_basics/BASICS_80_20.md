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

## Table of Contents
  - [📌 Part 1 – Kafka Basics (80/20)](#📌-part-1--kafka-basics-(8020))
    - [1. Kafka’s Core Model](#1-kafka’s-core-model)
    - [2. Delivery Semantics](#2-delivery-semantics)
    - [3. Retention & Compaction](#3-retention--compaction)
    - [4. Partitioning Strategies](#4-partitioning-strategies)
    - [5. Core CLI Commands](#5-core-cli-commands)
- [List topics](#list-topics)
- [Create topic](#create-topic)
- [Describe topic](#describe-topic)
- [Produce messages](#produce-messages)
- [Consume messages from earliest](#consume-messages-from-earliest)
- [Check consumer groups](#check-consumer-groups)
- [Describe group](#describe-group)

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
