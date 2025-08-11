# ETA (Estimated Time of Arrival) in Kafka Replay

## Table of Contents
- [ETA (Estimated Time of Arrival) in Kafka Replay](#eta-(estimated-time-of-arrival)-in-kafka-replay)
  - [Concept](#concept)
  - [Implementation in Micrometer / Prometheus](#implementation-in-micrometer--prometheus)
- [HELP replay_eta_seconds Estimated seconds to finish replay (reach watermark)](#help-replay_eta_seconds-estimated-seconds-to-finish-replay-(reach-watermark))
- [TYPE replay_eta_seconds gauge](#type-replay_eta_seconds-gauge)
  - [Grafana Dashboard Example](#grafana-dashboard-example)
  - [Best Practices](#best-practices)


## Concept
**ETA** = *Estimated Time of Arrival*.  
In Kafka replay scenarios, it represents the **estimated time remaining until the replay finishes processing all historical records up to the watermark**.

**Purpose:**
- **Operations**: Understand whether replay will complete in minutes, hours, or days.
- **Alerts**: Detect stalled replays (ETA not decreasing).
- **Scaling Decisions**: Determine if you need to scale consumers/partitions to finish faster.
- **Communication**: Provide stakeholders with a reliable completion forecast.

**Calculation:**
```
ETA (seconds) = RemainingRecords / ProcessingRate
```
Where:
- **RemainingRecords** = total records left across all partitions until watermark is reached.
- **ProcessingRate** = average records per second consumed.

> Note: If processing rate is 0 or undefined, ETA is considered unknown (NaN).

---

## Implementation in Micrometer / Prometheus

From `ReplayMetrics` bean:
```java
Gauge.builder("replay_eta_seconds", this::getEtaSeconds)
     .description("Estimated seconds to finish replay (reach watermark)")
     .register(registry);
```

This gauge is scraped by **Prometheus**:
```yaml
scrape_configs:
  - job_name: 'kafka-replay'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets: ['localhost:8080']
```

Example output in Prometheus:
```
# HELP replay_eta_seconds Estimated seconds to finish replay (reach watermark)
# TYPE replay_eta_seconds gauge
replay_eta_seconds 325.0
```

---

## Grafana Dashboard Example

1. **Panel: Stat**
   - Query: `replay_eta_seconds`
   - Unit: `seconds`
   - Thresholds:
     - Green: ETA < 600 (10 min)
     - Yellow: ETA < 3600 (1 h)
     - Red: ETA >= 3600

2. **Panel: Time Series**
   - Query: `replay_eta_seconds`
   - Display trend of ETA decreasing over time.

3. **Alert rule in Grafana (v9+)**:
```yaml
title: "Replay ETA not decreasing"
condition: WHEN last() OF query(A) IS ABOVE 0 FOR 5m
data:
  queries:
    A: "rate(replay_eta_seconds[5m]) >= 0"
```
**Purpose**: Triggers if ETA doesn't go down for 5 minutes — indicating potential stall.

---

## Best Practices
- **Smooth the rate**: Use a sliding window to compute processing rate, avoiding spikes that cause ETA jumps.
- **Partition-aware ETA**: If partitions have uneven load, compute ETA per partition and take the max.
- **Expose NaN clearly**: If ETA is unknown, show "Unknown" instead of 0 in dashboards.
