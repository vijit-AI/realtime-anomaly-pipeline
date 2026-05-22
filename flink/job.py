"""
PyFlink streaming job — Slice 2: Windowed Feature Computation.

Pipeline:
  Kafka (node-metrics) → parse JSON → assign event-time watermarks
  → key by node_id → 60s sliding window (5s slide)
  → compute per-metric stats (mean/max/min/std_dev)
  → add rate_of_change vs previous window (keyed state)
  → write to PostgreSQL feature_vectors table

Exactly-once:
  - Kafka source: isolation.level=read_committed
  - Flink:        EXACTLY_ONCE checkpointing every 10 s
  - PostgreSQL:   idempotent INSERT ... ON CONFLICT DO NOTHING
                  (unique key: node_id + window_start + window_end + metric)
"""

import json
import logging
import math
import os
from datetime import datetime, timezone
from typing import Iterator

import psycopg2
from psycopg2.extras import execute_batch

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import CheckpointingMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy,
    KafkaOffsetsInitializer,
    KafkaSource,
)
from pyflink.datastream.functions import (
    KeyedProcessFunction,
    ProcessWindowFunction,
    SinkFunction,
)
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.window import SlidingEventTimeWindows, Time

logger = logging.getLogger(__name__)

# ── Configuration ──────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "node-metrics")
KAFKA_GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "flink-feature-group")
DB_HOST = os.environ.get("DB_HOST", "postgresql")
DB_PORT = int(os.environ.get("DB_PORT", "5432"))
DB_NAME = os.environ.get("DB_NAME", "anomaly_pipeline")
DB_USER = os.environ.get("DB_USER", "pipeline")
DB_PASSWORD = os.environ.get("DB_PASSWORD", "pipeline_secret")
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "file:///opt/flink/checkpoints")

WINDOW_SIZE_SEC = int(os.environ.get("WINDOW_SIZE_SEC", "60"))
SLIDE_SIZE_SEC = int(os.environ.get("SLIDE_SIZE_SEC", "5"))
WATERMARK_LAG_SEC = int(os.environ.get("WATERMARK_LAG_SEC", "5"))

# All numeric metric fields from the producer schema
METRIC_FIELDS = [
    "cpu_percent",
    "cpu_load_avg_1m",
    "cpu_load_avg_5m",
    "cpu_ctx_switches_per_sec",
    "mem_percent",
    "mem_available_bytes",
    "swap_percent",
    "disk_read_bytes_per_sec",
    "disk_write_bytes_per_sec",
    "disk_io_busy_percent",
    "net_bytes_sent_per_sec",
    "net_bytes_recv_per_sec",
    "net_drop_in",
    "net_drop_out",
    "net_err_in",
    "net_err_out",
    "open_file_descriptors",
    "tcp_connections_established",
    "process_count",
]

# ── Pure helper functions (imported by unit tests without pyflink) ─────────────

def parse_timestamp_ms(ts_str: str) -> int:
    """Parse an ISO-8601 timestamp string to milliseconds since Unix epoch."""
    dt = datetime.fromisoformat(ts_str)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def compute_stats(values: list) -> dict:
    """
    Compute descriptive statistics from a list of numeric values.

    Returns a dict with keys: mean, max, min, std_dev.
    Returns all-None dict for an empty list.
    """
    n = len(values)
    if n == 0:
        return {"mean": None, "max": None, "min": None, "std_dev": None}
    mean = sum(values) / n
    variance = sum((v - mean) ** 2 for v in values) / n
    return {
        "mean": mean,
        "max": max(values),
        "min": min(values),
        "std_dev": math.sqrt(variance),
    }


def compute_rate_of_change(current_mean: float, prev_mean: float) -> float:
    """
    Compute relative rate of change between two window means.

    Returns (current - prev) / |prev|, or None if prev is None/zero.
    """
    if prev_mean is None or prev_mean == 0.0:
        return None
    return (current_mean - prev_mean) / abs(prev_mean)


# ── Window function: stats per metric ─────────────────────────────────────────

class StatsWindowFunction(ProcessWindowFunction):
    """
    Emits one record per metric per window containing mean/max/min/std_dev.
    Does NOT compute rate_of_change — that happens downstream in RateFunction.
    """

    def process(self, key: str, context, elements) -> Iterator[dict]:
        events = list(elements)
        if not events:
            return

        window = context.window()
        window_start_ms: int = window.start
        window_end_ms: int = window.end

        for metric in METRIC_FIELDS:
            values = [
                e[metric]
                for e in events
                if e.get(metric) is not None
            ]
            stats = compute_stats(values)
            if stats["mean"] is None:
                continue  # no data for this metric in this window

            yield {
                "node_id": key,
                "window_start_ms": window_start_ms,
                "window_end_ms": window_end_ms,
                "metric": metric,
                "mean": stats["mean"],
                "max": stats["max"],
                "min": stats["min"],
                "std_dev": stats["std_dev"],
                "sample_count": len(values),
            }


# ── Downstream: add rate_of_change via keyed state ────────────────────────────

class RateOfChangeFunction(KeyedProcessFunction):
    """
    Keyed on (node_id, metric). Stores the previous window's mean in
    Flink ValueState so rate_of_change survives checkpoint recovery.
    """

    def open(self, ctx):
        desc = ValueStateDescriptor("prev_mean", Types.DOUBLE())
        self.prev_mean_state = ctx.get_state(desc)

    def process_element(self, value: dict, ctx, out):
        prev_mean = self.prev_mean_state.value()
        current_mean = value["mean"]

        value["rate_of_change"] = compute_rate_of_change(current_mean, prev_mean)
        self.prev_mean_state.update(current_mean)
        out.collect(value)


# ── PostgreSQL sink ────────────────────────────────────────────────────────────

_INSERT_SQL = """
INSERT INTO feature_vectors (
    node_id, window_start, window_end, metric,
    mean, max, min, std_dev, rate_of_change, sample_count
) VALUES (
    %(node_id)s,
    to_timestamp(%(window_start_ms)s / 1000.0) AT TIME ZONE 'UTC',
    to_timestamp(%(window_end_ms)s  / 1000.0) AT TIME ZONE 'UTC',
    %(metric)s,
    %(mean)s, %(max)s, %(min)s, %(std_dev)s,
    %(rate_of_change)s, %(sample_count)s
)
ON CONFLICT (node_id, window_start, window_end, metric) DO NOTHING
"""


class PostgresFeatureSink(SinkFunction):
    """
    Buffers feature records and batch-inserts into PostgreSQL.
    Idempotent inserts (ON CONFLICT DO NOTHING) prevent duplicates on
    Flink checkpoint recovery.
    """

    _BATCH = 100

    def open(self, runtime_context):
        self._cfg = dict(
            host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
            user=DB_USER, password=DB_PASSWORD,
        )
        self._conn = psycopg2.connect(**self._cfg)
        self._buf: list = []

    def close(self):
        self._flush()
        if self._conn:
            self._conn.close()

    def invoke(self, value: dict, context=None):
        self._buf.append(value)
        if len(self._buf) >= self._BATCH:
            self._flush()

    def _flush(self):
        if not self._buf:
            return
        try:
            with self._conn.cursor() as cur:
                execute_batch(cur, _INSERT_SQL, self._buf, page_size=self._BATCH)
            self._conn.commit()
            logger.info("Flushed %d feature vectors to PostgreSQL", len(self._buf))
        except Exception as exc:
            self._conn.rollback()
            logger.error("Flush failed: %s", exc)
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = psycopg2.connect(**self._cfg)
            raise
        finally:
            self._buf.clear()


# ── Job entry point ────────────────────────────────────────────────────────────

def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    env = StreamExecutionEnvironment.get_execution_environment()

    # Exactly-once checkpointing
    env.enable_checkpointing(10_000)  # 10 s
    env.get_checkpoint_config().set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    env.get_checkpoint_config().set_checkpoint_storage_dir(CHECKPOINT_DIR)
    env.get_checkpoint_config().set_min_pause_between_checkpoints(5_000)
    env.get_checkpoint_config().set_checkpoint_timeout(60_000)

    # Kafka source — read_committed ensures we only read committed (non-transactional) msgs
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(KAFKA_TOPIC)
        .set_group_id(KAFKA_GROUP_ID)
        .set_starting_offsets(
            KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST)
        )
        .set_value_only_deserializer(SimpleStringSchema())
        .set_property("isolation.level", "read_committed")
        .build()
    )

    # 1. Read raw strings from Kafka (no watermarks at source level)
    raw = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "Kafka[node-metrics]",
    )

    # 2. Parse JSON strings → Python dicts
    parsed = raw.map(
        lambda s: json.loads(s),
        output_type=Types.PICKLED_BYTE_ARRAY(),
    )

    # 3. Assign event-time timestamps + bounded-out-of-orderness watermarks
    watermarked = parsed.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(WATERMARK_LAG_SEC)
        ).with_timestamp_assigner(
            lambda event, _: parse_timestamp_ms(event.get("timestamp", "1970-01-01T00:00:00+00:00"))
        )
    )

    # 4. Key by node_id → 60 s sliding window (5 s slide) → per-metric stats
    windowed = (
        watermarked
        .key_by(lambda e: e["node_id"])
        .window(SlidingEventTimeWindows.of(
            Time.seconds(WINDOW_SIZE_SEC),
            Time.seconds(SLIDE_SIZE_SEC),
        ))
        .process(StatsWindowFunction(), output_type=Types.PICKLED_BYTE_ARRAY())
    )

    # 5. Key by (node_id, metric) → add rate_of_change via Flink ValueState
    with_rate = (
        windowed
        .key_by(lambda e: f"{e['node_id']}:{e['metric']}")
        .process(RateOfChangeFunction(), output_type=Types.PICKLED_BYTE_ARRAY())
    )

    # 6. Write to PostgreSQL
    with_rate.add_sink(PostgresFeatureSink())

    env.execute("anomaly-pipeline-feature-computation")


if __name__ == "__main__":
    main()
