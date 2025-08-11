# ETA Alerts (Prometheus)

## Table of Contents
- [ETA Alerts (Prometheus)](#eta-alerts-(prometheus))


- Rule file: `project/dashboards/prometheus/alerts.yml`
- Alert: **ReplayStuckETA**
```yaml
expr: replay_eta_seconds > 0 and deriv(replay_eta_seconds[10m]) >= 0
for: 10m
```
- Purpose: Fire when ETA does **not decrease** for 10 minutes (replay stalled or too slow).
- Tip: Wire Alertmanager to notify Slack/Email.
