# Repository Contents

## Table of Contents
- [Repository Contents](#repository-contents)
  - [Root](#root)
  - [Modules](#modules)
    - [common/](#common)
    - [live-app/](#live-app)
    - [replay-app/](#replay-app)
    - [mirror-replay/](#mirror-replay)
    - [dashboards/](#dashboards)
  - [solutions/](#solutions)


## Root
- `settings.gradle.kts` — Gradle multi-project settings.
- `build.gradle.kts` — Common build config for all modules.
- `docker-compose.yml` — Starts Kafka, Prometheus, Grafana.
- `README.md` — Overview, quick start, reference links.
- `INSTALL.md` — Installation & setup instructions.
- `EXERCISES.md` — List of exercises grouped by difficulty.
- `CONTENTS.md` — This document.

## Modules
### common/
- Shared DTOs, e.g., `Order.java`
- Will be used by all apps.

### live-app/
- REST endpoints to publish orders to Kafka.
- Kafka listener for live consumption.
- Config placeholders for manual ack, DLQ, batching, pause/resume.

### replay-app/
- Consumer group for replay.
- Placeholder for timestamp seek logic.
- Template for transforming & sending replayed data to another topic.

### mirror-replay/
- Placeholder to connect to mirrored Kafka clusters for disaster recovery replays.

### dashboards/
- **prometheus/** — Prometheus scrape config.
- **grafana/** — Provisioned Prometheus datasource & Kafka replay dashboard.

## solutions/
- Reference implementations for selected exercises.
- Examples: manual ack config, DLQ config, replay timestamp seek.

