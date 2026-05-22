# Project Discussion Brief
## Real-Time Node Anomaly Detection Pipeline

**Prepared by:** Vijit
**Purpose:** Mentor discussion — project formalization and feedback

---

## Background

I am an ML engineer actively transitioning into ML systems engineering. This project was conceived from our earlier discussion about building something that demonstrates end-to-end ML systems thinking — not just model development, but the full pipeline: data ingestion, stream processing, feature serving, model inference, and operational observability.

The goal is to build something production-realistic enough to be meaningful, while keeping it scoped to what one person can implement and learn from.

---

## What I Am Building

A real-time pipeline that monitors the health of multiple compute nodes, detects anomalies in their system metrics as they occur, and surfaces them on a live dashboard.

The emphasis is on **the system around the model** — how data flows, how features are served, how the model is deployed and versioned, and how the pipeline itself stays healthy. The ML model is an open-source component (Isolation Forest), not something I am training from scratch.

---

## Problem Statement

Given a stream of system metrics from N nodes (CPU, memory, disk, network, GPU), detect anomalies in real-time and surface them within 10 seconds of occurrence — with enough operational visibility to diagnose pipeline failures independently of anomaly detection failures.

---

## High-Level Architecture

```
[5 Node Containers]
  psutil + pynvml — 1 event/sec per node
        |
        v
[Apache Kafka]
  5 partitions, keyed by node_id
        |
        v
[Apache Flink (PyFlink)]
  60s sliding window, 5s slide
  Event time + 5s watermark
  Exactly-once semantics
        |
        +--------------------+
        |                    |
        v                    v
[Feast Feature Store]    [FastAPI Model Server]
  Redis online store       Isolation Forest (PyOD)
  Parquet offline store    /predict endpoint
  30-day baselines         MLflow model registry
        |                    |
        +--------------------+
                 |
                 v
          [PostgreSQL]
          anomaly records
                 |
                 v
           [Grafana]
    Pipeline Health Dashboard
    Anomaly Detection Dashboard

[Prometheus] ← scrapes all components
```

---

## Key Design Decisions

These are the decisions I have made and the reasoning behind each. I would like your input on whether these are the right calls.

### 1. Data Source: System Metrics via psutil + pynvml
Chose host metrics (CPU, memory, disk I/O, network, GPU) over financial tick data or external APIs. Rationale: self-contained, always available, and allows anomaly injection via stress tests. Each "node" is a Docker container with isolated CPU/memory via cgroups — so metrics are genuinely independent per node.

### 2. Detection Mode: Reactive First, Predictive in Phase 2
Phase 1 detects anomalies as they happen. Phase 2 will predict them before they occur. Chose this split because reactive detection exercises every component of the pipeline and is easier to evaluate. Predictive detection requires sequence models and more complex Flink state — better tackled once the foundation is solid.

### 3. Exactly-Once Semantics from the Start
Configured Flink checkpointing + Kafka transactional producer + `read_committed` consumer isolation from Slice 2 (the first time Flink is introduced), rather than adding it later. Adding exactly-once after state accumulates is significantly harder.

### 4. Separate Model Serving Layer (FastAPI)
The model runs in a dedicated FastAPI service rather than embedded inside the Flink job. This means model updates do not require redeploying Flink, and the serving layer can be scaled or replaced independently. Trade-off: one additional network hop per inference (~50ms).

### 5. Feast + Redis for Feature Store
Used Feast (open-source) with Redis as the online store and Parquet files as the offline store. Historical baselines (mean, std dev per metric per node per hour of day) are computed nightly and pushed to Redis. Flink looks up baselines per window from Redis — sub-5ms lookup latency.

### 6. MLflow for Model Registry
Every nightly retrained model is versioned, tracked, and promoted through staging → production in MLflow. FastAPI loads the production-tagged model and hot-reloads when a new version is promoted. This means rollback is a one-line tag change.

### 7. Python Across the Entire Stack (PyFlink)
Using PyFlink instead of Java/Scala Flink. The trade-off is that PyFlink is slightly less feature-complete than the Java API, but it keeps the entire stack in one language and keeps the focus on ML systems concepts rather than JVM tooling.

### 8. 5 Nodes via Docker Cgroups
Simulating 5 nodes on one machine using Docker resource limits (cgroups). psutil inside each container reads container-scoped metrics, not host metrics — so anomalies injected inside one container do not affect the others. This mirrors how isolated EC2 instances behave.

---

## Tech Stack Summary

| Layer | Technology |
|---|---|
| Node monitoring | Python, psutil, pynvml (NVIDIA) |
| Message broker | Apache Kafka |
| Stream processing | Apache Flink (PyFlink) |
| Feature store | Feast + Redis (online) + Parquet (offline) |
| Model serving | FastAPI + PyOD (Isolation Forest) |
| Model registry | MLflow |
| Sink | PostgreSQL |
| Observability | Prometheus |
| Dashboards | Grafana |
| Orchestration | Docker Compose (local) → EC2 spot instance (cloud) |
| Language | Python throughout |

---

## Implementation Roadmap

The project is broken into vertical slices — each slice delivers one complete, end-to-end working feature before moving to the next.

### Phase 1 — Core Pipeline

| Slice | Feature | What it adds |
|---|---|---|
| 1 | Raw metric visibility | psutil producers → Kafka → PostgreSQL → Grafana |
| 2 | Streaming features + exactly-once | PyFlink windowing, checkpointing, Kafka transactions |
| 3 | Historical baseline serving | Feast offline store, Redis online store, nightly batch job |
| 4 | Live anomaly detection | FastAPI model server, Isolation Forest, anomaly dashboard |
| 5 | Model lifecycle management | MLflow registry, nightly retraining, model promotion |
| 6 | Pipeline observability | Prometheus, pipeline health dashboard |
| 7 | Cloud deployment | EC2 t3.large spot instance (~$20-30/month) |

### Phase 2 — Enhancements

| Slice | Feature | What it adds |
|---|---|---|
| 8 | Predictive detection | Forecasting model, prediction horizon, early warning alerts |
| 9 | Severity + email alerting | Severity tiers (high/critical/very critical), SMTP email alerts |

---

## What I Would Like Your Feedback On

1. **Scope** — Is this the right level of complexity for demonstrating ML systems engineering? Too much? Not enough?

2. **Feature store necessity** — For a single-node anomaly detection case, is Feast adding genuine value or is it over-engineering? Would a simpler Redis-direct approach be more honest about what the problem actually requires?

3. **Isolation Forest choice** — Is Isolation Forest the right starting model for multivariate system metrics, or would a different unsupervised approach (e.g., RRCF, LSTM autoencoder) be more appropriate and interesting to implement?

4. **Slice ordering** — Does the vertical slice order make sense to you? Any slices you would reorder or combine?

5. **Gaps** — What is missing from this design that a production ML system would have that I should consider adding, even if simplified?

6. **Learning priorities** — Given my goal of transitioning into ML systems engineering, which components in this stack should I go deepest on versus treating as a black box?

---

## Current Status

Requirements gathering and project formalization complete. No implementation has started. Ready to begin with Slice 1 once the design is validated.

---

## Supporting Documents

- `SPEC.md` — full system specification (architecture, components, tech stack, latency budget, reliability)
- `PRD.md` — detailed implementation requirements per slice (tasks, Docker Compose changes, done criteria)
