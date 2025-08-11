# Watermark Merge for Dual Replay + Live Consumption (Kafka + Spring)

## Table of Contents
- [Watermark Merge for Dual Replay + Live Consumption (Kafka + Spring)](#watermark-merge-for-dual-replay-+-live-consumption-(kafka-+-spring))
  - [What is a Watermark?](#what-is-a-watermark?)
  - [Why Use a Watermark?](#why-use-a-watermark?)
  - [High-Level Algorithm](#high-level-algorithm)
  - [Spring Kafka Implementation Outline](#spring-kafka-implementation-outline)
    - [1) Capture Watermark (AdminClient)](#1)-capture-watermark-(adminclient))
    - [2) Start Replay at Historical Offsets](#2)-start-replay-at-historical-offsets)
    - [3) Track Highest Processed Offsets](#3)-track-highest-processed-offsets)
    - [4) Stop Replay Cleanly](#4)-stop-replay-cleanly)
    - [5) Ordering](#5)-ordering)
  - [Reference Spring Beans (Skeleton)](#reference-spring-beans-(skeleton))
  - [ETA and Monitoring](#eta-and-monitoring)
  - [Edge Cases & Gotchas](#edge-cases--gotchas)
  - [Testing Strategy](#testing-strategy)


**Goal:** Safely merge a **replay stream** (historical) with a **live stream** (real-time) so that:
1) No gaps or duplicates occur.
2) Per-partition ordering is respected.
3) Replay automatically **stops** when it catches up to the live position (**the watermark**).

---

## What is a Watermark?
A **watermark** is a *snapshot of the end offsets* (per partition) taken **before** the replay job starts.  
It represents the **latest known position** in each partition at the moment you kick off the replay.

- If a topic has partitions `P0..Pn`, the watermark is a map:
  ```text
  watermark[P] = endOffsets[P]  // the next offset that will be written at snapshot time
  ```
- The replay must **process up to (but not beyond)** this watermark to avoid colliding with new live data.

> After processing all records with `offset < watermark[P]` in each partition P, the replay is **done** and can be stopped. The live pipeline (already running) continues seamlessly from there.

---

## Why Use a Watermark?
- **Deterministic** reprocessing of a bounded historical range without mixing with new live events.
- Ensures **no duplicates** or **re-ordering** across replay vs live.
- Makes it clear **when to stop** the replay job automatically (no manual babysitting).

---

## High-Level Algorithm
1. **Take a watermark snapshot** of `endOffsets` for the input topic (per partition).
2. **Start the replay consumer** from the chosen historical offsets (earliest/timestamp).
3. **Process records** while tracking the *highest processed offset* per partition.
4. **Stop condition:** when `highestProcessed[P] >= watermark[P]` for **all** partitions P.
5. **Shutdown replay** (or pause it) and keep only the live consumer running.

Pseudo:
```java
Map<TopicPartition, Long> watermark = admin.endOffsets(allPartitions(topic));

// run replay consumer
while (running) {
  ConsumerRecord<K, V> rec = poll();
  process(rec);

  highestProcessed.merge(rec.partition(), rec.offset(), Math::max);

  if (allPartitionsReached(highestProcessed, watermark)) {
    break; // replay completed
  }
}
```

---

## Spring Kafka Implementation Outline

### 1) Capture Watermark (AdminClient)
```java
try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
    List<TopicPartition> tps = // ... describe the topic and list partitions
    Map<TopicPartition, ListOffsetsResultInfo> end = new HashMap<>();
    var req = tps.stream().collect(java.util.stream.Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
    var result = admin.listOffsets(req).all().get();
    // Watermark: tp -> end offset
}
```

### 2) Start Replay at Historical Offsets
- By **timestamp**:
  ```java
  Map<TopicPartition, Long> times = // ts per partition
  Map<TopicPartition, OffsetAndTimestamp> o = consumer.offsetsForTimes(times);
  consumer.seek(tp, o.get(tp).offset());
  ```
- Or via CLI before launch (`--reset-offsets --to-earliest|--to-datetime`).

### 3) Track Highest Processed Offsets
- Maintain a concurrent map `highestProcessed[tp] = lastOffset`.
- Update after each processed record.
- Evaluate `reachedWatermark(tp) = highestProcessed[tp] >= watermark[tp]`.

### 4) Stop Replay Cleanly
- When **all** partitions reach their watermark → close replay container.
- Alternatively: pause the listener and mark the job finished.

### 5) Ordering
- Do **not** merge replay and live in the same consumer group.
- If you must merge outputs into a **single sink**, enforce per-partition ordering rules:
  - Use the **same key** partitioning for replay & live paths.
  - If producing to a single topic, keep the **same partition count** and key so that ordering per key is preserved.

---

## Reference Spring Beans (Skeleton)

```java
@Configuration
public class WatermarkConfig {

  @Bean
  public Map<TopicPartition, Long> watermark(AdminClient admin,
                                            @Value("${app.topics.orders}") String topic) throws Exception {
    var partitions = admin.describeTopics(List.of(topic))
                          .allTopicNames().get()
                          .get(topic).partitions();
    var tps = partitions.stream()
                        .map(p -> new TopicPartition(topic, p.partition()))
                        .toList();
    Map<TopicPartition, OffsetSpec> req = new HashMap<>();
    tps.forEach(tp -> req.put(tp, OffsetSpec.latest()));
    var result = admin.listOffsets(req).all().get();
    Map<TopicPartition, Long> wm = new HashMap<>();
    result.forEach((tp, info) -> wm.put(tp, info.offset()));
    return wm;
  }
}

// Inside your replay listener:
@Component
public class WatermarkAwareReplay {

  private final Map<TopicPartition, Long> watermark;
  private final ConcurrentMap<TopicPartition, Long> highest = new ConcurrentHashMap<>();

  public WatermarkAwareReplay(Map<TopicPartition, Long> watermark) {
    this.watermark = watermark;
  }

  @KafkaListener(topics = "${app.topics.orders}", id = "replay-listener")
  public void on(ConsumerRecord<String, Order> rec) {
    process(rec);
    TopicPartition tp = new TopicPartition(rec.topic(), rec.partition());
    highest.merge(tp, rec.offset(), Math::max);

    if (reachedAll()) {
      // trigger a graceful shutdown of this container
      // e.g., via SmartLifecycle or ListenerEndpointRegistry
    }
  }

  private boolean reachedAll() {
    for (var tp : watermark.keySet()) {
      long wm = watermark.get(tp);
      long hp = highest.getOrDefault(tp, -1L);
      if (hp < wm - 1) return false; // consume up to wm-1
    }
    return true;
  }
}
```

> Note: Consume **up to `wm - 1`** since `endOffsets` returns the *next* offset (one past the last existing record).

---

## ETA and Monitoring
- Replay **lag** ≈ `sum(watermark[P] - highestProcessed[P])` across partitions.
- **ETA (sec)** ≈ `remaining / max(ε, records_processed_per_sec)`.
- Chart in Grafana: lag, rate, and ETA trend.  
  If ETA shrinks steadily and crosses near-zero, the replay is close to completion.

---

## Edge Cases & Gotchas
- **New partitions** created after the watermark snapshot → define a rule (ignore or set separate watermark).
- **Compacted topics** → replays may skip tombstoned keys; ensure business semantics handle it.
- **Transactional producers** → use `read_committed` to avoid dirty reads during replay.
- **Backpressure** → throttle during replay to protect downstreams; merge should not overload sinks.
- **Schema evolution** → validate deserializers across history; set defaults for added fields.

---

## Testing Strategy
- **Unit:** reached-all logic with synthetic offsets & watermark.
- **Integration:** Testcontainers Kafka; snapshot endOffsets, produce N records, run replay → assert stop exactly at watermark.
- **Property-based:** Random partitions/offsets to validate boundary conditions.
