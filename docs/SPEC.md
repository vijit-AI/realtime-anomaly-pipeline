# Real-Time Node Anomaly Detection Pipeline
## Formal Project Specification

---

## 1. Project Overview

A real-time ML system that monitors the health metrics of multiple nodes, detects anomalies as they occur, and visualizes them on a live dashboard. The focus is on ML systems engineering — streaming data ingestion, real-time feature computation, feature serving, and low-latency model inference.

**Primary goal:** Build and deploy a production-realistic ML pipeline, not train a novel ML model.

---

## 2. Phase Roadmap

Each slice delivers one complete, independently demonstrable feature touching every layer it needs — producer, streaming, storage, serving, and dashboard.

### Phase 1 — Core Pipeline

| Slice | Feature | Layers touched |
|---|---|---|
| **1** | Raw metric visibility | psutil → Kafka → PostgreSQL → Grafana |
| **2** | Streaming feature computation + exactly-once | Add Flink windowing, checkpointing, Kafka transactions, update sink + Grafana |
| **3** | Historical baseline serving | Add Feast offline store (Parquet) + Redis online store, nightly batch job |
| **4** | Live anomaly detection | Add FastAPI + Isolation Forest (PyOD), cold start bootstrap, anomaly Grafana dashboard |
| **5** | Model lifecycle management | Add MLflow, nightly retraining job, model promotion workflow |
| **6** | Pipeline observability | Add Prometheus scraping all components, pipeline health Grafana dashboard |
| **7** | Cloud deployment | Deploy full Docker Compose stack to EC2 t3.large spot instance |

### Phase 2 — Enhancements

| Slice | Feature | Layers touched |
|---|---|---|
| **8** | Predictive detection | New forecasting model, prediction horizon config, Flink pipeline update, Grafana dashboard update |
| **9** | Severity classification + email alerting | Severity classifier, alert threshold config, email integration, Grafana alerting rules |

### Future
- Kubernetes deployment
- Multi-machine node monitoring
- Online/continual model learning

---

### Slice Dependencies

**Phase 1 — strict linear chain for core pipeline:**
```
1 → 2 → 3 → 4 → 5 ──┐
                 → 6 ─┴──→ 7
```
- Slice 2 requires Slice 1 — Kafka must be producing events before Flink can consume
- Slice 3 requires Slice 2 — Flink must be running to fetch baselines from Feast
- Slice 4 requires Slices 2 + 3 — needs both windowed features and historical baselines
- Slices 5 and 6 require Slice 4 — MLflow needs a model; observability most useful on full pipeline
- Slice 7 requires Slices 5 + 6 — cloud deployment after pipeline is fully stable locally

**Phase 2 — both depend on Slice 4, independent of each other:**
```
4 → 8
4 → 9
```

---

## 3. Architecture

```
[5 Node Containers]
  psutil + pynvml (1 event/sec per node)
        |
        v
[Apache Kafka]
  5 partitions — one per node, keyed by node_id
        |
        v
[Apache Flink (PyFlink)]
  60-second sliding window, 5-second slide interval
  Event time semantics, 5-second watermark lag
  Exactly-once semantics (checkpointing + Kafka transactions)
        |
        +------------------+
        |                  |
        v                  v
[Feast Feature Store]   [FastAPI Model Server]
  Redis online store      PyOD Isolation Forest
  Parquet offline store   /predict endpoint
  30-day retention        MLflow model registry
        |                  |
        +------------------+
                |
                v
        [Anomaly Sink]
         (PostgreSQL)
                |
                v
          [Grafana]
    Pipeline Health Dashboard
    Anomaly Detection Dashboard
```

---

## 4. Components

### 4.1 Node Producers
- **Library:** psutil + pynvml (NVIDIA GPUs only)
- **Sampling rate:** 1 event per second per node
- **Nodes:** 5 Docker containers with isolated CPU/memory via cgroups
- **Output:** JSON event published to Kafka

**Metrics per event:**

| Category | Metrics |
|---|---|
| CPU | cpu_percent, cpu_load_avg_1m, cpu_load_avg_5m, cpu_ctx_switches_per_sec |
| Memory | mem_percent, mem_available_bytes, swap_percent |
| Disk I/O | disk_read_bytes_per_sec, disk_write_bytes_per_sec, disk_io_busy_percent |
| Network | net_bytes_sent_per_sec, net_bytes_recv_per_sec, net_drop_in, net_drop_out, net_err_in, net_err_out |
| System | open_file_descriptors, tcp_connections_established, process_count |
| GPU | gpu_utilization_percent, gpu_memory_used_bytes, gpu_memory_free_bytes, gpu_memory_percent, gpu_temperature_celsius, gpu_power_draw_watts |
| Metadata | timestamp, node_id |

**Docker resource allocation:**
```
node-01: 4 cores, 8 GB RAM
node-02: 2 cores, 4 GB RAM
node-03: 2 cores, 4 GB RAM
node-04: 2 cores, 4 GB RAM
node-05: 2 cores, 4 GB RAM
```

---

### 4.2 Apache Kafka
- **Topics:** 1 topic — `node-metrics`
- **Partitions:** 5 — one per node, partitioned by `node_id`
- **Retention:** 7 days
- **Consumer:** Flink with `read_committed` isolation (exactly-once)

---

### 4.3 Apache Flink (PyFlink)
- **Window type:** Sliding event time window
- **Window size:** 60 seconds
- **Slide interval:** 5 seconds (inference triggers every 5 seconds)
- **Watermark lag:** 5 seconds
- **Semantics:** Exactly-once via checkpointing + Kafka transactional producer
- **Parallelism:** 5 task slots — one per node partition

**Per window, Flink computes:**
- Mean, max, min, std dev per metric over the 60-second window
- Rate of change per metric (delta from previous window)

---

### 4.4 Feast Feature Store
- **Offline store:** Parquet files — 30 days of raw metrics
- **Online store:** Redis — pre-computed baselines per node per metric per hour_of_day
- **Baseline schema:** `{ node_id, metric, hour_of_day } → { mean, std_dev, min, max }`
- **Refresh:** Nightly batch job recomputes baselines from 30-day offline store

---

### 4.5 FastAPI Model Server
- **Framework:** FastAPI
- **Model:** Isolation Forest via PyOD
- **Endpoint:** `POST /predict` — accepts feature vector, returns anomaly score
- **Model source:** MLflow model registry (loads "production" tagged model)
- **Inference latency target:** <50ms per request

---

### 4.6 MLflow Model Registry
- **Purpose:** Version, track, and serve model artifacts
- **Nightly retraining job:**
  1. Read 30 days of metrics from Feast offline store
  2. Retrain Isolation Forest
  3. Log parameters, metrics, and artifact to MLflow
  4. Register new version — promote to production after validation
- **Cold start strategy:** Bootstrap on first 30-60 minutes of real data, enable detection after, improve nightly

---

### 4.7 Pipeline Observability (Prometheus + Grafana)

**Prometheus scrapes:**

| Component | Metrics |
|---|---|
| Kafka | Consumer group lag, topic throughput |
| Flink | Job status, checkpoint duration, records/sec, backpressure |
| FastAPI | Request latency (p50/p95/p99), error rate, throughput |
| Redis | Command latency, memory usage |

**Grafana Dashboard 1 — Pipeline Health:**
- Kafka consumer lag per partition
- Flink checkpoint duration over time
- FastAPI p99 latency and error rate
- Redis command latency

**Grafana Dashboard 2 — Anomaly Detection:**
- Anomaly score per node over time
- Flagged anomaly timeline per node
- Raw metric trends alongside anomaly scores
- Per-metric breakdown of what triggered each flag

---

## 5. End-to-End Data Flow

```
1. psutil+pynvml samples metrics every 1 second
2. Producer publishes JSON event to Kafka (node-metrics topic, partition = node_id)
3. Flink consumes event, assigns to 60-second sliding window (event time)
4. Every 5 seconds, window closes and Flink computes feature vector
5. Flink fetches historical baseline from Feast Redis store (keyed by node_id + hour_of_day)
6. Flink calls FastAPI /predict with combined feature vector + baseline
7. FastAPI runs Isolation Forest inference, returns anomaly score
8. If score exceeds threshold, Flink writes anomaly record to PostgreSQL sink
9. Grafana polls PostgreSQL and renders anomaly on dashboard
10. Prometheus scrapes all component metrics every 15 seconds
11. Pipeline Health Dashboard updates in Grafana
```

---

## 6. Latency Budget

| Stage | Target latency |
|---|---|
| psutil → Kafka | <100ms |
| Kafka → Flink | <500ms |
| Flink window slide | 5 seconds |
| Feast/Redis lookup | <5ms |
| FastAPI inference | <50ms |
| Write to sink | <100ms |
| Grafana refresh | 5 seconds |
| **End-to-end** | **~7-10 seconds** |

---

## 7. Tech Stack

| Component | Technology |
|---|---|
| Node monitoring | Python, psutil, pynvml |
| Message broker | Apache Kafka |
| Stream processing | Apache Flink (PyFlink) |
| Feature store | Feast |
| Online store | Redis |
| Offline store | Parquet files |
| Model serving | FastAPI + PyOD (Isolation Forest) |
| Model tracking | MLflow |
| Anomaly sink | PostgreSQL |
| Observability | Prometheus |
| Dashboards | Grafana |
| Orchestration | Docker Compose |
| Language | Python (entire stack) |

---

## 8. Infrastructure

- **Local:** Docker Compose — single `docker-compose.yml` orchestrates all components
- **Machine:** 24 cores, 32 GB RAM (estimated stack usage: ~5.5 GB RAM)
- **Cloud (phase 2):** Single EC2 t3.large spot instance (~$20-30/month) running Docker Compose — no managed services
- **Future:** Kubernetes deployment of the same Docker Compose services

---

## 9. Reliability

- **Delivery guarantee:** Exactly-once end-to-end
- **Mechanism:** Flink checkpointing + Kafka transactional producer + `read_committed` consumer isolation
- **Recovery:** Flink recovers from last checkpoint on failure — no lost or duplicate events

---

## 10. Open Questions / Future Work

**Phase 2:**
- [ ] Slice 8: Predictive detection with configurable prediction horizon
- [ ] Slice 9: Severity classification (high / critical / very critical)
- [ ] Slice 9: Email alerting per severity level with user-configurable thresholds

**Future:**
- [ ] Kubernetes deployment
- [ ] Multi-machine node monitoring (real distributed setup)
- [ ] Online/continual model learning (replace nightly batch retraining)
