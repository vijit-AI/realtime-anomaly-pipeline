"""
Raw metrics sink — consumes from Kafka and batch-inserts into PostgreSQL raw_metrics table.
Runs as the 'raw-sink' service. Replaced by Flink in Slice 2.
"""

import json
import logging
import os
import signal
import sys
import time

import psycopg2
from psycopg2.extras import execute_batch

logger = logging.getLogger(__name__)

INSERT_SQL = """
INSERT INTO raw_metrics (
    node_id, timestamp,
    cpu_percent, cpu_load_avg_1m, cpu_load_avg_5m, cpu_ctx_switches_per_sec,
    mem_percent, mem_available_bytes, swap_percent,
    disk_read_bytes_per_sec, disk_write_bytes_per_sec, disk_io_busy_percent,
    net_bytes_sent_per_sec, net_bytes_recv_per_sec,
    net_drop_in, net_drop_out, net_err_in, net_err_out,
    open_file_descriptors, tcp_connections_established, process_count,
    gpu_utilization_percent, gpu_memory_used_bytes, gpu_memory_free_bytes,
    gpu_memory_percent, gpu_temperature_celsius, gpu_power_draw_watts
) VALUES (
    %(node_id)s, %(timestamp)s,
    %(cpu_percent)s, %(cpu_load_avg_1m)s, %(cpu_load_avg_5m)s, %(cpu_ctx_switches_per_sec)s,
    %(mem_percent)s, %(mem_available_bytes)s, %(swap_percent)s,
    %(disk_read_bytes_per_sec)s, %(disk_write_bytes_per_sec)s, %(disk_io_busy_percent)s,
    %(net_bytes_sent_per_sec)s, %(net_bytes_recv_per_sec)s,
    %(net_drop_in)s, %(net_drop_out)s, %(net_err_in)s, %(net_err_out)s,
    %(open_file_descriptors)s, %(tcp_connections_established)s, %(process_count)s,
    %(gpu_utilization_percent)s, %(gpu_memory_used_bytes)s, %(gpu_memory_free_bytes)s,
    %(gpu_memory_percent)s, %(gpu_temperature_celsius)s, %(gpu_power_draw_watts)s
)
"""

REQUIRED_FIELDS = ["node_id", "timestamp", "cpu_percent", "mem_percent"]


class EventSink:
    """Writes metric events to PostgreSQL. Accepts single events or batches."""

    def __init__(self, connection):
        self.conn = connection

    def insert(self, event: dict) -> None:
        self._validate(event)
        with self.conn.cursor() as cur:
            cur.execute(INSERT_SQL, event)
        self.conn.commit()

    def insert_batch(self, events: list) -> None:
        if not events:
            return
        for event in events:
            self._validate(event)
        with self.conn.cursor() as cur:
            execute_batch(cur, INSERT_SQL, events, page_size=100)
        self.conn.commit()

    @staticmethod
    def _validate(event: dict) -> None:
        for field in REQUIRED_FIELDS:
            if field not in event:
                raise ValueError(f"Event missing required field: {field}")


def connect_db(retries: int = 15, delay: float = 3.0):
    dsn = dict(
        host=os.environ.get("DB_HOST", "postgresql"),
        port=os.environ.get("DB_PORT", "5432"),
        dbname=os.environ.get("DB_NAME", "anomaly_pipeline"),
        user=os.environ.get("DB_USER", "pipeline"),
        password=os.environ.get("DB_PASSWORD", "pipeline_secret"),
    )
    for attempt in range(retries):
        try:
            conn = psycopg2.connect(**dsn)
            logger.info("Connected to PostgreSQL at %(host)s:%(port)s/%(dbname)s", dsn)
            return conn
        except psycopg2.OperationalError as exc:
            logger.warning("DB connection attempt %d/%d failed: %s", attempt + 1, retries, exc)
            if attempt < retries - 1:
                time.sleep(delay)
    raise RuntimeError(f"Could not connect to PostgreSQL after {retries} attempts")


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )

    from kafka import KafkaConsumer

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "node-metrics")
    group_id = os.environ.get("KAFKA_GROUP_ID", "raw-sink-group")
    batch_size = int(os.environ.get("BATCH_SIZE", "50"))
    flush_interval = float(os.environ.get("FLUSH_INTERVAL", "2.0"))

    conn = connect_db()
    sink = EventSink(conn)

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    logger.info("Raw sink started: topic=%s group=%s batch=%d flush=%.1fs",
                topic, group_id, batch_size, flush_interval)

    buffer = []
    last_flush = time.monotonic()

    def flush():
        nonlocal last_flush
        if buffer:
            try:
                sink.insert_batch(buffer)
                logger.info("Flushed %d events to PostgreSQL", len(buffer))
            except Exception as exc:
                logger.error("Flush failed: %s", exc)
            buffer.clear()
        last_flush = time.monotonic()

    def handle_signal(sig, frame):
        logger.info("Shutting down gracefully...")
        flush()
        consumer.close()
        conn.close()
        sys.exit(0)

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    for message in consumer:
        buffer.append(message.value)
        elapsed = time.monotonic() - last_flush
        if len(buffer) >= batch_size or elapsed >= flush_interval:
            flush()


if __name__ == "__main__":
    main()
