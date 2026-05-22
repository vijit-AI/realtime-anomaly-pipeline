# Real-Time Node Anomaly Detection Pipeline
## Product Requirements Document

---

## How to Read This Document

Each slice is a vertical cut through the stack — it delivers one complete, independently demonstrable feature. The system is in a working state at the end of every slice. Slices must be implemented in dependency order (see SPEC.md Section 2 for the dependency graph).

Each slice entry follows this structure:
- **Goal** — what it delivers in one sentence
- **Why** — the problem it solves
- **Depends on** — slices that must be complete first
- **New components** — services or tools introduced
- **Implementation tasks** — step-by-step breakdown
- **Docker Compose changes** — services added or modified
- **Done criteria** — how to verify the slice is complete

---

## Phase 1 — Core Pipeline

---

### Slice 1 — Raw Metric Visibility

**Goal:** Stream live node metrics from all 5 nodes into a visible Grafana dashboard with no processing layer.

**Why:** Establishes the foundation of the entire pipeline — producers, Kafka, storage, and visualization. Every subsequent slice builds on top of this. Also provides an early sanity check that data is flowing correctly before any complexity is added.

**Depends on:** Nothing — this is the starting point.

**New components:**
- 5 Node producer containers (psutil + pynvml)
- Apache Kafka + Zookeeper
- Python Kafka consumer (lightweight sink)
- PostgreSQL (raw metrics table)
- Grafana

**Implementation tasks:**

1. **Set up Docker Compose skeleton**
   - Define services: zookeeper, kafka, postgresql, grafana, and 5 node containers
   - Configure Docker resource limits per node container (node-01: 4 cores/8GB, node-02 to node-05: 2 cores/4GB each)
   - Create shared Docker network

2. **Write the node producer script** (`producer/producer.py`)
   - Import psutil and pynvml
   - Sample all metrics every 1 second
   - Construct JSON event with all metric fields + `timestamp` (ISO8601) + `node_id`
   - Handle GPU unavailability gracefully (set GPU fields to null if pynvml unavailable)
   - Publish to Kafka topic `node-metrics`, partition key = `node_id`
   - Run one instance per node container, each with a unique `NODE_ID` env var

3. **Configure Kafka**
   - Create topic `node-metrics` with 5 partitions and replication factor 1
   - Set retention to 7 days

4. **Write the raw metrics consumer** (`consumer/raw_sink.py`)
   - Simple Python Kafka consumer (no Flink yet)
   - Read from `node-metrics` topic
   - Write each event as a row to PostgreSQL table `raw_metrics`
   - Schema: `(id, node_id, timestamp, cpu_percent, cpu_load_avg_1m, cpu_load_avg_5m, cpu_ctx_switches_per_sec, mem_percent, mem_available_bytes, swap_percent, disk_read_bytes_per_sec, disk_write_bytes_per_sec, disk_io_busy_percent, net_bytes_sent_per_sec, net_bytes_recv_per_sec, net_drop_in, net_drop_out, net_err_in, net_err_out, open_file_descriptors, tcp_connections_established, process_count, gpu_utilization_percent, gpu_memory_used_bytes, gpu_memory_free_bytes, gpu_memory_percent, gpu_temperature_celsius, gpu_power_draw_watts)`

5. **Configure Grafana**
   - Add PostgreSQL as a data source
   - Create dashboard: "Node Metrics — Raw"
   - One panel per metric category (CPU, Memory, Disk, Network, GPU) with node_id as a series separator
   - Set auto-refresh to 5 seconds

**Docker Compose changes:**
```
+ zookeeper
+ kafka
+ postgresql
+ grafana
+ node-01 (producer)
+ node-02 (producer)
+ node-03 (producer)
+ node-04 (producer)
+ node-05 (producer)
+ raw-sink (consumer)
```

**Done criteria:**
- `docker compose up` starts cleanly with no errors
- All 5 node containers publish events visible in Kafka topic
- Grafana dashboard shows live metric lines for all 5 nodes
- Injecting `stress --cpu 4` inside node-01 container causes its CPU panel to spike while other nodes remain flat

---

### Slice 2 — Streaming Feature Computation + Exactly-Once

**Goal:** Replace the raw Kafka consumer with a PyFlink job that computes windowed features and guarantees exactly-once delivery end-to-end.

**Why:** Raw metrics alone are too noisy for anomaly detection. Windowed aggregates (mean, std dev, rate of change) are what the model actually needs. Exactly-once semantics must be configured at this stage — bolting it on later after state accumulates is significantly harder and risks data inconsistency.

**Depends on:** Slice 1 (Kafka must be producing events)

**New components:**
- Apache Flink (JobManager + TaskManager)
- PyFlink job

**Implementation tasks:**

1. **Add Flink to Docker Compose**
   - Add `flink-jobmanager` and `flink-taskmanager` services
   - Configure 5 task slots on the TaskManager (one per node partition)
   - Mount checkpoint directory to a persistent volume

2. **Write the PyFlink job** (`flink/job.py`)
   - Create Kafka source with `read_committed` isolation level (exactly-once consumer side)
   - Assign event timestamps from the `timestamp` field in each JSON event
   - Configure watermark strategy: bounded out-of-orderness with 5-second lag
   - Key stream by `node_id`
   - Apply 60-second sliding window with 5-second slide interval
   - For each window, compute per metric: mean, max, min, std dev, and rate of change (delta vs previous window)
   - Output: enriched feature vector JSON per node per window

3. **Configure exactly-once semantics**
   - Enable Flink checkpointing: interval 10 seconds, mode EXACTLY_ONCE
   - Set checkpoint storage to local filesystem (or mounted volume)
   - Configure Kafka sink with transactional producer (two-phase commit)
   - Set `transaction.timeout.ms` on Kafka to exceed checkpoint interval

4. **Write feature vector to PostgreSQL**
   - Flink writes feature vectors to new PostgreSQL table `feature_vectors`
   - Schema: `(id, node_id, window_start, window_end, metric, mean, max, min, std_dev, rate_of_change)`
   - Remove raw-sink consumer from Slice 1 (Flink replaces it)

5. **Update Grafana dashboard**
   - Replace raw metrics panels with computed feature panels
   - Add std dev and rate of change panels per metric
   - Keep node_id series separator

**Docker Compose changes:**
```
+ flink-jobmanager
+ flink-taskmanager
- raw-sink (replaced by Flink)
~ postgresql (add feature_vectors table)
```

**Done criteria:**
- Flink Web UI (port 8081) shows job running with 5 parallel task slots
- Flink checkpoint UI shows successful checkpoints every 10 seconds
- `feature_vectors` table in PostgreSQL populates with one row per node per 5-second slide
- Kill the Flink job mid-stream, restart it — verify it recovers from last checkpoint with no duplicate or missing rows in PostgreSQL
- Grafana shows windowed feature values (not raw events)

---

### Slice 3 — Historical Baseline Serving

**Goal:** Compute per-node historical baselines from 30 days of data and serve them to Flink via a Feast + Redis feature store.

**Why:** A metric at 90% CPU means nothing without context. Baselines (what normal looks like per node per hour of day) give the model the context it needs to distinguish genuine anomalies from expected peaks. Without this slice, the model would flag every morning CPU ramp-up as an anomaly.

**Depends on:** Slice 2 (Flink must be running and writing feature vectors; same raw data feeds the offline store)

**New components:**
- Feast feature store
- Redis (online store)
- Parquet offline store
- Nightly baseline computation job

**Implementation tasks:**

1. **Add Redis to Docker Compose**
   - Add `redis` service
   - Configure max memory limit

2. **Set up Feast**
   - Initialize Feast feature repository (`feast/feature_store.yaml`)
   - Configure offline store: local Parquet files at `data/offline/`
   - Configure online store: Redis
   - Define feature view: `node_baselines` — fields: mean, std_dev, min, max per metric, keyed by `node_id + hour_of_day`

3. **Write the offline data writer** (`jobs/offline_writer.py`)
   - Runs alongside the producer — appends each raw metric event to a daily Parquet file partitioned by date
   - Prunes files older than 30 days on each run
   - This creates the 30-day offline store

4. **Write the nightly baseline computation job** (`jobs/compute_baselines.py`)
   - Scheduled to run at midnight via Docker Compose cron container or APScheduler
   - Read all Parquet files from the last 30 days
   - For each `node_id + hour_of_day + metric`, compute: mean, std_dev, min, max
   - Write results to Feast offline store
   - Run `feast materialize` to push latest baselines to Redis online store

5. **Seed initial baselines (cold start)**
   - On first run, wait 60 minutes before running compute_baselines.py for the first time
   - This ensures at least 60 minutes of real data exists before baselines are computed
   - Until baselines exist, Flink skips the baseline enrichment step (feature vector sent without baseline)

6. **Update Flink job to fetch baselines**
   - After computing window features, Flink looks up `node_id + current_hour_of_day` in Redis
   - Merge baseline fields into the feature vector: `{...window_features, baseline_mean, baseline_std_dev, baseline_min, baseline_max}` per metric
   - If no baseline exists for a node yet, pass feature vector without baseline (model handles nulls)

**Docker Compose changes:**
```
+ redis
+ feast (feature repository initialization container)
+ baseline-job (nightly cron container)
~ flink/job.py (add Redis lookup step)
~ offline_writer runs as sidecar to producers
```

**Done criteria:**
- After 60 minutes of pipeline running, `feast materialize` completes without error
- Redis contains baseline keys for all 5 nodes for the current hour
- Flink feature vectors in PostgreSQL contain non-null baseline fields
- Manually change `hour_of_day` in a test query — confirm different baseline values are returned for different hours

---

### Slice 4 — Live Anomaly Detection

**Goal:** Serve an Isolation Forest model via FastAPI, have Flink call it per window, and display flagged anomalies in a dedicated Grafana dashboard.

**Why:** This is the core ML feature — the reason the pipeline exists. Every prior slice was infrastructure to support this moment: a real-time anomaly score computed against enriched features and historical baselines, visible within 10 seconds of the anomaly occurring.

**Depends on:** Slices 2 + 3 (needs windowed features and historical baselines in the feature vector)

**New components:**
- FastAPI model server
- PyOD Isolation Forest model
- PostgreSQL anomaly table
- Grafana Anomaly Detection Dashboard

**Implementation tasks:**

1. **Write the FastAPI model server** (`model_server/main.py`)
   - `POST /predict` endpoint
     - Input: JSON feature vector (all window features + baseline fields per metric)
     - Output: `{ anomaly_score: float, is_anomaly: bool, triggered_metrics: list[str] }`
   - `GET /health` endpoint — returns model status and last training time
   - On startup: check if a trained model exists. If yes, load it. If no, enter warmup mode.
   - Warmup mode: collect incoming feature vectors for 60 minutes, train Isolation Forest, enable scoring
   - Anomaly threshold: configurable via env var (default: -0.1 for Isolation Forest score)

2. **Configure Isolation Forest**
   - Use `IsolationForest` from PyOD
   - Parameters: `contamination=0.05` (assume 5% of data is anomalous), `n_estimators=100`
   - Input: flattened feature vector of all metrics (mean, max, min, std_dev, rate_of_change, baseline_mean, baseline_std_dev per metric)
   - `triggered_metrics`: identify which metrics contributed most to the anomaly score (top 3 by deviation from baseline)

3. **Update Flink job to call model server**
   - After enriching feature vector with baselines, Flink makes HTTP POST to `http://model-server:8000/predict`
   - On response: if `is_anomaly == true`, write anomaly record to PostgreSQL
   - Handle timeout (>200ms): log and skip — do not block the stream
   - Handle model server unavailable: log metric, continue stream without scoring

4. **Create PostgreSQL anomaly table**
   - Schema: `(id, node_id, timestamp, anomaly_score, triggered_metrics, window_start, window_end)`
   - Index on `(node_id, timestamp)` for Grafana query performance

5. **Create Grafana Anomaly Detection Dashboard**
   - Panel 1: Anomaly score over time, one line per node
   - Panel 2: Flagged anomaly events timeline (scatter plot — each dot = one anomaly)
   - Panel 3: Raw CPU/memory/GPU trends per node alongside anomaly score
   - Panel 4: Table of recent anomalies with node_id, timestamp, triggered_metrics, score
   - Set auto-refresh to 5 seconds

**Docker Compose changes:**
```
+ model-server (FastAPI)
~ postgresql (add anomalies table)
~ flink/job.py (add HTTP call to model server)
~ grafana (add anomaly detection dashboard)
```

**Done criteria:**
- `GET /health` returns `{ status: "ready", model_loaded: true }` after 60-minute warmup
- Run `stress --cpu 4 --timeout 60` inside node-01 container
- Within 10 seconds, anomaly record appears in PostgreSQL with `node_id = "node-01"`
- Grafana Anomaly Detection Dashboard shows the spike for node-01 only
- node-02 through node-05 show no anomalies during the same period

---

### Slice 5 — Model Lifecycle Management

**Goal:** Track every trained model version in MLflow, automate nightly retraining from the offline store, and have FastAPI always serve the production-tagged model.

**Why:** Without versioning, there is no way to know which model is running, roll back to a previous version if quality degrades, or compare models trained on different data windows. Nightly retraining ensures the model adapts as node behavior evolves over time.

**Depends on:** Slice 4 (a model must exist before it can be versioned and tracked)

**New components:**
- MLflow tracking server
- MLflow model registry
- Updated nightly retraining job

**Implementation tasks:**

1. **Add MLflow to Docker Compose**
   - Add `mlflow` service with PostgreSQL backend for the tracking store
   - Mount artifact storage to a local volume
   - Expose MLflow UI on port 5000

2. **Update the nightly retraining job** (`jobs/retrain_model.py`)
   - Read 30 days of feature vectors from Feast offline store
   - Train Isolation Forest with PyOD (same parameters as Slice 4)
   - Start an MLflow run: log parameters (contamination, n_estimators, training_data_days), metrics (anomaly rate on training set, score distribution), and model artifact
   - Register the new model in MLflow model registry under name `node-anomaly-detector`
   - Tag new version as `staging`
   - Run basic validation: score the last 1 hour of data, check anomaly rate is within expected range (0-10%). If valid, promote to `production`. If not, keep as `staging` and alert.

3. **Update FastAPI to load from MLflow**
   - On startup: load model tagged `production` from MLflow registry
   - Add `/reload-model` endpoint: re-fetches the current `production` model from MLflow without restart
   - Log every inference request to MLflow as a trace (optional, for debugging)

4. **Migrate existing model into MLflow**
   - Take the bootstrap model trained in Slice 4 and register it as version 1 in MLflow, tagged `production`
   - This ensures FastAPI can load from MLflow from day one

**Docker Compose changes:**
```
+ mlflow
~ retrain-job (update to log to MLflow)
~ model-server (update to load from MLflow)
~ postgresql (add MLflow tracking tables)
```

**Done criteria:**
- MLflow UI (port 5000) shows at least 1 registered model version tagged `production`
- Run retraining job manually: new version appears in MLflow registry as `staging`, then auto-promotes to `production` if validation passes
- Call `/reload-model` on FastAPI: confirm it loads the new production model without restart
- Roll back: manually tag an older version as `production`, call `/reload-model`, confirm FastAPI switches models

---

### Slice 6 — Pipeline Observability

**Goal:** Instrument all pipeline components with Prometheus metrics and build a dedicated Grafana Pipeline Health Dashboard separate from the anomaly dashboard.

**Why:** Without observability, failures are invisible until anomaly detection silently stops working. The case study from requirements: a FastAPI OOM would cause Kafka lag to spike and Flink checkpoints to stall — without this dashboard, diagnosing that would take 20+ minutes of manual log inspection.

**Depends on:** Slice 4 (all components must be running before they can be instrumented meaningfully)

**New components:**
- Prometheus
- Kafka JMX exporter
- Redis exporter
- Grafana Pipeline Health Dashboard

**Implementation tasks:**

1. **Add Prometheus and exporters to Docker Compose**
   - Add `prometheus` service with `prometheus.yml` config
   - Add `kafka-jmx-exporter` sidecar to Kafka container
   - Add `redis-exporter` service pointing at Redis

2. **Configure Kafka JMX exporter**
   - Expose: consumer group lag per partition, messages in/out per second, under-replicated partitions

3. **Configure Flink Prometheus metrics reporter**
   - Add `metrics.reporter.prom.class: org.apache.flink.metrics.prometheus.PrometheusReporter` to Flink config
   - Expose: job status (0/1), checkpoint duration (ms), checkpoint failures, records processed/sec, backpressure ratio per task

4. **Instrument FastAPI with Prometheus**
   - Add `prometheus-fastapi-instrumentator` library
   - Expose: request latency histogram (p50, p95, p99), request count by status code, in-flight requests

5. **Configure Redis exporter**
   - Expose: command latency per command type, memory used, connected clients, keyspace hits/misses

6. **Configure Prometheus scrape targets**
   - Scrape all exporters every 15 seconds
   - Add alerting rules: Kafka lag > 10,000, Flink checkpoint duration > 30s, FastAPI p99 > 500ms, Redis latency > 50ms

7. **Create Grafana Pipeline Health Dashboard**
   - Row 1 — Kafka: consumer lag per partition (area chart), messages in/out per second
   - Row 2 — Flink: job status (green/red), checkpoint duration over time, records/sec, backpressure ratio
   - Row 3 — Model Server: request latency p50/p95/p99, error rate (%), in-flight requests
   - Row 4 — Redis: command latency, memory usage %, hit rate
   - Add threshold annotations: red zones at critical levels

**Docker Compose changes:**
```
+ prometheus
+ kafka-jmx-exporter
+ redis-exporter
~ kafka (add JMX port)
~ flink-jobmanager + taskmanager (add metrics reporter config)
~ model-server (add prometheus-fastapi-instrumentator)
~ grafana (add pipeline health dashboard + Prometheus data source)
```

**Done criteria:**
- Prometheus UI shows all scrape targets as UP
- Stop model-server container: observe FastAPI error rate spike to 100% in Grafana within 30 seconds
- Restart model-server: observe recovery in Grafana
- Kafka consumer lag panel shows 0 lag under normal operation
- Flink checkpoint duration panel shows consistent sub-1-second checkpoints

---

### Slice 7 — Cloud Deployment

**Goal:** Deploy the complete pipeline to an AWS EC2 spot instance so it runs independently of the local machine.

**Why:** Demonstrates that the pipeline is not just a local demo — it runs on real infrastructure. Also provides a persistent environment for longer-running validation (30-day baseline accumulation, nightly retraining over multiple cycles).

**Depends on:** Slices 5 + 6 (pipeline must be fully stable and observable before deploying to cloud)

**New components:**
- AWS EC2 t3.large spot instance (8 vCPU, 32 GB RAM)
- Elastic IP
- Security group rules

**Implementation tasks:**

1. **Provision EC2 spot instance**
   - Region: us-east-1 (lowest spot price)
   - Instance type: t3.large (2 vCPU, 8 GB RAM) — sufficient for all services
   - AMI: Ubuntu 22.04 LTS
   - Spot instance with interruption handling (save checkpoint on SIGTERM)
   - Attach Elastic IP for stable access

2. **Configure security groups**
   - Port 22: SSH (your IP only)
   - Port 3000: Grafana (your IP only)
   - Port 5000: MLflow UI (your IP only)
   - Port 8081: Flink Web UI (your IP only)
   - Port 9090: Prometheus (your IP only)
   - All internal ports closed to public

3. **Prepare instance**
   - Install Docker Engine and Docker Compose plugin
   - Clone project repository
   - Copy any local secrets (Kafka credentials, etc.) via SSH

4. **Deploy**
   - `docker compose up -d` on the instance
   - Verify all services healthy via `docker compose ps`
   - Run smoke test: confirm metrics flowing from all 5 nodes, anomaly detection active

5. **Handle spot interruption**
   - Configure Flink to checkpoint to EBS volume on SIGTERM
   - Add restart policy `unless-stopped` to all Docker Compose services
   - On instance restart, pipeline recovers from last Flink checkpoint automatically

**Docker Compose changes:**
- No application changes — same `docker-compose.yml` as local
- Add `restart: unless-stopped` to all services
- Update volume paths to EC2-specific mount points if needed

**Done criteria:**
- Access Grafana at `http://<elastic-ip>:3000` from local browser
- All 5 nodes reporting metrics
- Inject stress test via SSH into node-01 container: confirm anomaly appears in Grafana
- Terminate and restart the EC2 instance: confirm pipeline recovers automatically from Flink checkpoint

---

## Phase 2 — Enhancements

---

### Slice 8 — Predictive Detection

**Goal:** Predict that an anomaly is likely to occur in the next N seconds, before the metric threshold is crossed.

**Why:** Reactive detection (Slice 4) tells you something is wrong now. Predictive detection gives operators lead time to intervene — restart a service, scale resources, or investigate — before the node actually degrades. This is the difference between monitoring and intelligence.

**Depends on:** Slice 4 (reactive detection must exist as the baseline; predictive alerts supplement, not replace it)

**New components:**
- Forecasting model (LSTM autoencoder or Facebook Prophet — to be evaluated)
- New FastAPI endpoint
- PostgreSQL predictive alerts table
- Grafana predictive panel

**Implementation tasks:**

1. **Evaluate and select forecasting model**
   - Option A: LSTM autoencoder — learns normal sequences, flags high reconstruction error as predicted anomaly. More accurate, requires GPU or longer inference time.
   - Option B: Facebook Prophet — statistical time series forecasting, fast inference, interpretable. Less accurate on abrupt spikes.
   - Recommended starting point: Prophet for speed of implementation, migrate to LSTM if accuracy is insufficient.

2. **Train forecasting model**
   - Input: sequences of the last 5 minutes of feature vectors per node per metric
   - Output: predicted value for the next 30 seconds
   - Train on Feast offline store data (same 30-day window)
   - Register in MLflow alongside detection model

3. **Add `POST /predict-forecast` endpoint to FastAPI**
   - Input: time series of last 5 minutes of a metric per node
   - Output: `{ predicted_value: float, prediction_horizon_sec: int, anomaly_probability: float }`

4. **Update Flink job**
   - Maintain a 5-minute rolling buffer of feature vectors per node (Flink state)
   - Every 30 seconds, send buffer to `/predict-forecast`
   - If `anomaly_probability > 0.7`, write predictive alert to PostgreSQL

5. **Create PostgreSQL predictive alerts table**
   - Schema: `(id, node_id, timestamp, metric, predicted_value, anomaly_probability, prediction_horizon_sec)`

6. **Update Grafana Anomaly Detection Dashboard**
   - Add "Predicted Anomalies" panel: shows future-facing alerts with probability score
   - Visually distinguish predictive alerts (dashed line) from reactive detections (solid dot)

**Done criteria:**
- Gradually ramp CPU stress over 3 minutes (not a sudden spike): predictive alert fires before CPU exceeds anomaly threshold
- Reactive detection (Slice 4) still fires correctly for sudden spikes
- Both alert types visible and visually distinct in Grafana

---

### Slice 9 — Severity Classification + Email Alerting

**Goal:** Classify anomalies into severity tiers and send email alerts to configured recipients when thresholds are crossed.

**Why:** Not all anomalies are equally urgent. A brief disk I/O spike is noise; a sustained GPU temperature at 95°C is a hardware emergency. Without severity tiers, operators are either flooded with alerts or miss critical ones. Email alerting closes the loop — anomalies become actionable outside of the Grafana dashboard.

**Depends on:** Slice 4 (anomaly records in PostgreSQL must exist before they can be classified and alerted on)

**New components:**
- Severity classifier
- Alert configuration table in PostgreSQL
- Alert dispatcher service
- Email integration (SMTP)

**Implementation tasks:**

1. **Define severity tiers**
   - `high`: anomaly score between 0.5 and 0.7 — worth watching, not urgent
   - `critical`: anomaly score between 0.7 and 0.9 — requires attention within 30 minutes
   - `very_critical`: anomaly score > 0.9 — requires immediate action

2. **Update anomaly table schema**
   - Add `severity` column (enum: high / critical / very_critical) to the `anomalies` PostgreSQL table
   - Backfill severity for all existing anomaly records based on score thresholds

3. **Create alert configuration table** (`alert_configs`)
   - Schema: `(id, user_email, node_id, min_severity, metric_filter, created_at)`
   - `node_id`: null means alert on any node
   - `metric_filter`: null means alert on any metric
   - Example: `{ user_email: "ops@company.com", node_id: "node-01", min_severity: "critical", metric_filter: null }`

4. **Write alert dispatcher service** (`alert_dispatcher/dispatcher.py`)
   - Polls `anomalies` table every 10 seconds for new records
   - For each new anomaly, checks `alert_configs` for matching rows
   - For each match, sends email via SMTP (configurable: Gmail SMTP or SendGrid)
   - Email content: node_id, timestamp, severity, triggered_metrics, anomaly_score, link to Grafana dashboard
   - Tracks sent alerts in `alert_log` table to prevent duplicate emails for the same anomaly

5. **Add alert configuration UI in Grafana**
   - Simple Grafana panel with a form-like table showing current alert configs
   - Note: actual config management is done directly via PostgreSQL insert for now (UI is read-only)

6. **Add severity filter to Grafana Anomaly Dashboard**
   - Add severity dropdown filter to the anomaly timeline panel
   - Color-code anomaly dots: yellow = high, orange = critical, red = very_critical

**Docker Compose changes:**
```
+ alert-dispatcher
~ postgresql (add severity column, alert_configs table, alert_log table)
~ grafana (add severity filter, color coding)
```

**Done criteria:**
- Insert a test alert config for your email address: `min_severity = critical`
- Inject severe CPU stress on node-01: confirm email received within 30 seconds with correct content
- Inject mild anomaly (high severity only): confirm no email sent (below threshold)
- Check `alert_log` table: confirm no duplicate emails for the same anomaly event

---

## Future Work

These items are out of scope for Phase 1 and Phase 2 but are natural extensions once the pipeline is stable.

### Kubernetes Deployment
- Convert Docker Compose services to Kubernetes Deployments and StatefulSets
- Use Helm charts for Kafka (Strimzi), Flink (official operator), Redis (Bitnami), PostgreSQL
- Add Horizontal Pod Autoscaler for model server and Flink task managers
- Prerequisites: Phase 1 fully stable on Docker Compose

### Multi-Machine Node Monitoring
- Replace psutil running inside Docker containers with a lightweight agent deployed on real machines
- Agent publishes to the same Kafka topic with real host `node_id`
- Supports monitoring actual EC2 instances, on-prem servers, or edge devices
- No changes to Flink, Feast, or model server — only the producer layer changes

### Online / Continual Learning
- Replace nightly batch retraining with online model updates using the `river` library
- Model updates incrementally with each incoming feature vector — no retraining job needed
- Eliminates the cold start problem entirely
- Trade-off: harder to version and validate incremental updates vs. discrete model versions
