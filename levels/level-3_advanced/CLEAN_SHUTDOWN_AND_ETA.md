# Graceful Shutdown of Replay Listener & ETA Metrics (Purpose & How-To)

## Table of Contents
- [Graceful Shutdown of Replay Listener & ETA Metrics (Purpose & How-To)](#graceful-shutdown-of-replay-listener--eta-metrics-(purpose--how-to))
  - [Why this exists](#why-this-exists)
  - [What you get](#what-you-get)
  - [How ETA works (simple form)](#how-eta-works-(simple-form))
  - [Grafana](#grafana)
  - [Clean stop approaches](#clean-stop-approaches)
  - [Notes](#notes)
  - [ETA Concept (Explained)](#eta-concept-(explained))


## Why this exists
- **Graceful shutdown**: When a replay reaches the **watermark**, we want the replay container to stop cleanly—no half-processed batches or abrupt termination.
- **ETA metrics**: Operators need a quick answer to: *"How long until replay finishes?"* Exposing **ETA** helps set expectations and drive auto-scaling/throttling decisions.

## What you get
- `solutions/replay-app/CleanShutdownExample.java` — shows how to:
  - Track highest processed offsets per partition.
  - Compute **remaining records** to the watermark.
  - Stop the **specific** listener container via `KafkaListenerEndpointRegistry`.
- `solutions/replay-app/ReplayLifecycle.java` — demonstrates controlling containers with `SmartLifecycle`.
- `replay-app/.../metrics/ReplayMetrics.java` — exports Micrometer gauges:
  - `replay_eta_seconds`
  - `replay_remaining_records`
  - `replay_processing_rate_rps`

## How ETA works (simple form)
- Let **remaining** = sum over partitions of `(watermark[p] - 1 - highestProcessed[p])`.
- Let **rate** = records processed per second (you can observe this via a counter or sampling).
- ETA (sec) = `remaining / max(rate, epsilon)` — exported as `replay_eta_seconds`.

## Grafana
- Add a Stat panel bound to `replay_eta_seconds`.
- Trend it alongside lag and processing rate to validate the replay is converging.

## Clean stop approaches
1) **Registry-based stop** (targeted):
   - Call `registry.getListenerContainer("<id>").stop(callback)` when watermark reached.
   - Purpose: stop only the replay, leave live consumers running.

2) **SmartLifecycle** (orchestrated):
   - Manage start/stop phases across multiple beans/containers.
   - Purpose: ensure deterministic app shutdown, or custom stop order in complex flows.

## Notes
- `endOffsets` returns the **next** offset; consume until `wm - 1`.
- Update **processing rate** periodically (e.g., slide window count), then call `ReplayMetrics#setProcessingRateRps(...)`.
- For production, pair this with backpressure and idempotent sinks.


## ETA Concept (Explained)
**ETA (Estimated Time of Arrival)** is the predicted time remaining for the replay job to finish.
- It answers: *When will the replay reach the watermark?*
- Calculated as: `ETA = remaining_records / processing_rate_rps`.
- Use it to set expectations with stakeholders, scale consumers, or throttle to meet SLOs.
