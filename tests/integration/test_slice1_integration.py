"""
Integration tests for Slice 1 — requires Docker Compose to be running.

Automatically skipped if kafka:9092 or postgresql:5432 are not reachable.
See conftest.py for the skip logic.

Run (with Docker Compose up):
    cd anomaly-pipeline
    pytest tests/integration/test_slice1_integration.py -v -m integration
"""

import json
import time
import uuid

import psycopg2
import pytest
import requests
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic

pytestmark = pytest.mark.integration

KAFKA_BOOTSTRAP = "localhost:9093"
KAFKA_TOPIC = "node-metrics"

DB_DSN = dict(
    host="localhost", port=5433,
    dbname="anomaly_pipeline", user="pipeline", password="pipeline_secret"
)

GRAFANA_URL = "http://localhost:3000"


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def pg_conn():
    conn = psycopg2.connect(**DB_DSN)
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def kafka_admin():
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    yield admin
    admin.close()


# ── Kafka topology tests ──────────────────────────────────────────────────────

class TestKafkaTopology:

    def test_topic_node_metrics_exists(self, kafka_admin):
        """
        INPUT:  Kafka broker at localhost:9092
        EXPECTED: topic 'node-metrics' exists
        """
        topics = kafka_admin.list_topics()
        assert KAFKA_TOPIC in topics, f"Topic '{KAFKA_TOPIC}' not found. Found: {topics}"

    def test_topic_has_five_partitions(self, kafka_admin):
        """
        INPUT:  topic 'node-metrics'
        EXPECTED: exactly 5 partitions (one per node)
        """
        metadata = kafka_admin.describe_topics([KAFKA_TOPIC])
        partitions = metadata[0]["partitions"]
        assert len(partitions) == 5, (
            f"Expected 5 partitions, got {len(partitions)}"
        )

    def test_each_node_publishes_to_consistent_partition(self):
        """
        INPUT:  each node_id key sent twice to Kafka
        EXPECTED: same node_id always routes to the same partition on both sends
                  (Kafka default partitioner is deterministic for identical keys)
        """
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

        first_pass = {}
        second_pass = {}
        for node_id in ["node-01", "node-02", "node-03", "node-04", "node-05"]:
            record = producer.send(
                KAFKA_TOPIC,
                key=node_id,
                value={"node_id": node_id, "test": True},
            ).get(timeout=10)
            first_pass[node_id] = record.partition

        for node_id in ["node-01", "node-02", "node-03", "node-04", "node-05"]:
            record = producer.send(
                KAFKA_TOPIC,
                key=node_id,
                value={"node_id": node_id, "test": True},
            ).get(timeout=10)
            second_pass[node_id] = record.partition

        producer.close()

        # Same key must always land on the same partition (deterministic partitioner)
        assert first_pass == second_pass, (
            f"Partitioner is not deterministic: first={first_pass}, second={second_pass}"
        )


# ── End-to-end flow tests ─────────────────────────────────────────────────────

class TestEndToEndFlow:

    def _publish_test_event(self, node_id: str) -> dict:
        """Publishes a test event to Kafka and returns it."""
        test_id = str(uuid.uuid4())
        event = {
            "node_id": node_id,
            "timestamp": "2026-01-01T12:00:00+00:00",
            "cpu_percent": 55.0,
            "cpu_load_avg_1m": 1.5,
            "cpu_load_avg_5m": 1.2,
            "cpu_ctx_switches_per_sec": 800.0,
            "mem_percent": 70.0,
            "mem_available_bytes": 3_000_000_000,
            "swap_percent": 5.0,
            "disk_read_bytes_per_sec": 500_000.0,
            "disk_write_bytes_per_sec": 250_000.0,
            "disk_io_busy_percent": 3.0,
            "net_bytes_sent_per_sec": 50_000.0,
            "net_bytes_recv_per_sec": 100_000.0,
            "net_drop_in": 0, "net_drop_out": 0,
            "net_err_in": 0, "net_err_out": 0,
            "open_file_descriptors": 10,
            "tcp_connections_established": 5,
            "process_count": 120,
            "gpu_utilization_percent": None,
            "gpu_memory_used_bytes": None,
            "gpu_memory_free_bytes": None,
            "gpu_memory_percent": None,
            "gpu_temperature_celsius": None,
            "gpu_power_draw_watts": None,
            "_test_id": test_id,
        }
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        producer.send(KAFKA_TOPIC, key=node_id, value=event)
        producer.flush()
        producer.close()
        return event

    def test_event_published_to_kafka_reaches_postgresql(self, pg_conn):
        """
        INPUT:  one valid metric event published to Kafka for 'node-01'
        EXPECTED: within 10 seconds, that event appears in raw_metrics table in PostgreSQL
        """
        event = self._publish_test_event("node-01")

        deadline = time.time() + 15
        with pg_conn.cursor() as cur:
            while time.time() < deadline:
                cur.execute(
                    "SELECT COUNT(*) FROM raw_metrics WHERE node_id = %s "
                    "AND timestamp = %s",
                    ("node-01", event["timestamp"]),
                )
                pg_conn.commit()
                count = cur.fetchone()[0]
                if count > 0:
                    return
                time.sleep(1)

        pytest.fail(
            "Event published to Kafka did not appear in PostgreSQL within 15 seconds"
        )

    def test_all_five_nodes_have_events_in_postgresql(self, pg_conn):
        """
        INPUT:  Docker Compose running with all 5 node containers
        EXPECTED: all 5 node_ids have at least 1 row in raw_metrics within 30 seconds
        """
        deadline = time.time() + 30
        with pg_conn.cursor() as cur:
            while time.time() < deadline:
                cur.execute(
                    "SELECT DISTINCT node_id FROM raw_metrics ORDER BY node_id"
                )
                pg_conn.commit()
                found = {row[0] for row in cur.fetchall()}
                expected = {"node-01", "node-02", "node-03", "node-04", "node-05"}
                if expected.issubset(found):
                    return
                missing = expected - found
                time.sleep(2)

        pytest.fail(
            f"Not all nodes produced events. Missing: {expected - found}"
        )

    def test_postgresql_schema_has_all_columns(self, pg_conn):
        """
        INPUT:  PostgreSQL raw_metrics table created by db/init.sql
        EXPECTED: all 27 metric columns exist in the table
        """
        expected_columns = {
            "node_id", "timestamp",
            "cpu_percent", "cpu_load_avg_1m", "cpu_load_avg_5m", "cpu_ctx_switches_per_sec",
            "mem_percent", "mem_available_bytes", "swap_percent",
            "disk_read_bytes_per_sec", "disk_write_bytes_per_sec", "disk_io_busy_percent",
            "net_bytes_sent_per_sec", "net_bytes_recv_per_sec",
            "net_drop_in", "net_drop_out", "net_err_in", "net_err_out",
            "open_file_descriptors", "tcp_connections_established", "process_count",
            "gpu_utilization_percent", "gpu_memory_used_bytes", "gpu_memory_free_bytes",
            "gpu_memory_percent", "gpu_temperature_celsius", "gpu_power_draw_watts",
        }
        with pg_conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'raw_metrics'"
            )
            actual_columns = {row[0] for row in cur.fetchall()}

        missing = expected_columns - actual_columns
        assert not missing, f"raw_metrics table is missing columns: {missing}"

    def test_sampling_rate_approximately_one_per_second(self, pg_conn):
        """
        INPUT:  node-01 has been running for at least 10 seconds
        EXPECTED: event count for node-01 in the last 30 seconds is between 20 and 35
                  (1/sec rate allows for startup delay and minor drift)
        """
        with pg_conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM raw_metrics "
                "WHERE node_id = 'node-01' "
                "AND timestamp >= NOW() - INTERVAL '30 seconds'"
            )
            pg_conn.commit()
            count = cur.fetchone()[0]

        assert 20 <= count <= 35, (
            f"Expected ~30 events in 30 seconds for node-01, got {count}. "
            "Check producer SAMPLE_INTERVAL=1.0 is set."
        )


# ── Grafana health tests ──────────────────────────────────────────────────────

class TestGrafana:

    def test_grafana_is_reachable(self):
        """
        INPUT:  GET http://localhost:3000/api/health
        EXPECTED: HTTP 200 with {'database': 'ok'}
        """
        resp = requests.get(f"{GRAFANA_URL}/api/health", timeout=5)
        assert resp.status_code == 200
        assert resp.json().get("database") == "ok"

    def test_postgresql_datasource_is_configured(self):
        """
        INPUT:  Grafana API with admin credentials
        EXPECTED: datasource named 'AnomalyPipelineDB' exists and is reachable
        """
        resp = requests.get(
            f"{GRAFANA_URL}/api/datasources/name/AnomalyPipelineDB",
            auth=("admin", "admin"),
            timeout=5,
        )
        assert resp.status_code == 200, (
            f"Datasource 'AnomalyPipelineDB' not found. Status: {resp.status_code}"
        )

    def test_node_metrics_dashboard_is_provisioned(self):
        """
        INPUT:  Grafana API with admin credentials
        EXPECTED: dashboard with uid 'node-metrics-raw' exists
        """
        resp = requests.get(
            f"{GRAFANA_URL}/api/dashboards/uid/node-metrics-raw",
            auth=("admin", "admin"),
            timeout=5,
        )
        assert resp.status_code == 200, (
            f"Dashboard 'node-metrics-raw' not found. Status: {resp.status_code}"
        )
