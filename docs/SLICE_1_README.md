# Slice 1 — Raw Metric Visibility

**Goal:** Stream live node metrics from 5 nodes into Grafana with no processing layer.
**Done when:** Grafana shows live CPU/memory/disk/network/GPU panels for all 5 nodes, and a stress test on node-01 causes only node-01's CPU to spike.

---

## Prerequisites

- Docker Desktop running (Windows)
- Python 3.11+ with pip
- At least 8 GB RAM available for Docker

---

## Step 1 — Configure environment

```bash
cd anomaly-pipeline
cp .env.example .env
```

The defaults in `.env.example` work out of the box. Change passwords if needed.

---

## Step 2 — Run unit tests (no Docker needed)

Install test dependencies and verify the producer and consumer logic before starting Docker:

```bash
pip install -r tests/requirements.txt
pytest tests/unit/ -v
```

Expected output: **17 passed** across `test_producer_unit.py` and `test_raw_sink_unit.py`.

---

## Step 3 — Start the stack

```bash
docker compose up --build -d
```

This starts: Zookeeper → Kafka → kafka-init (creates topic) → PostgreSQL → Grafana → 5 node containers → raw-sink.

First build takes ~3-5 minutes. Subsequent starts are faster.

**Check all services are healthy:**

```bash
docker compose ps
```

All services should show `healthy` or `Up`. The `kafka-init` container will show `Exited (0)` — that is correct (it runs once and exits).

**Watch logs for any errors:**

```bash
docker compose logs -f raw-sink
```

You should see lines like: `Flushed 50 events to PostgreSQL`

---

## Step 4 — Open Grafana

Open your browser and go to: **http://localhost:3000**

- Username: `admin`
- Password: `admin` (or whatever you set in `.env`)

Navigate to: **Dashboards → Node Metrics — Raw (Slice 1)**

You should see 7 panels with live data from all 5 nodes refreshing every 5 seconds.

---

## Step 5 — Run integration tests

With Docker running:

```bash
pytest tests/integration/test_slice1_integration.py -v -m integration
```

Expected output: **8 passed**.

Or use the slash command in Claude Code:

```
/test-slice 1
```

---

## Step 6 — Inject an anomaly (done criteria verification)

Inject CPU stress on node-01 only:

```bash
docker exec -it anomaly-pipeline-node-01-1 stress-ng --cpu 4 --timeout 60s
```

**Expected behaviour in Grafana:**
- `node-01` CPU panel spikes toward 100%
- `node-02` through `node-05` remain flat
- After 60 seconds, node-01 returns to baseline

This confirms cgroup isolation is working — node-01's 4 allocated cores are maxed out without affecting the other containers.

---

## Step 7 — Stop the stack

```bash
docker compose down
```

To also remove persisted data volumes (PostgreSQL + Grafana):

```bash
docker compose down -v
```

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `kafka-init` keeps restarting | Kafka not healthy yet | Wait 60 seconds, run `docker compose ps` again |
| No data in Grafana | raw-sink not connecting | Run `docker compose logs raw-sink` — check DB connection errors |
| Grafana shows "No data" | Dashboard time range too narrow | Set time range to "Last 15 minutes" |
| `stress-ng: command not found` | Wrong container name | Run `docker compose ps` to get the exact container name |

---

## File map

```
anomaly-pipeline/
├── docker-compose.yml          ← all services + resource limits
├── producer/
│   ├── producer.py             ← MetricCollector class + main()
│   └── Dockerfile              ← includes stress-ng for anomaly injection
├── consumer/
│   └── raw_sink.py             ← EventSink class + Kafka consumer loop
├── db/
│   └── init.sql                ← raw_metrics table schema + indexes
├── grafana/
│   ├── provisioning/           ← auto-configures datasource + dashboard loading
│   └── dashboards/
│       └── node_metrics_raw.json  ← 7-panel Grafana dashboard
└── tests/
    ├── unit/                   ← 17 unit tests, no Docker needed
    └── integration/            ← 8 integration tests, Docker required
```

---

## What's next

**Slice 2** replaces the `raw-sink` consumer with a PyFlink job that:
- Computes 60-second sliding window features (mean, max, std dev per metric)
- Adds exactly-once semantics via Flink checkpointing + Kafka transactions
- Writes feature vectors instead of raw events to PostgreSQL
