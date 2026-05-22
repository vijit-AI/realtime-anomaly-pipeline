"""
Node metric producer — samples host metrics every SAMPLE_INTERVAL seconds
and publishes JSON events to a Kafka topic.

Runs inside each node container. NODE_ID env var identifies the node.
"""

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Optional

import psutil

try:
    import pynvml
    pynvml.nvmlInit()
    _GPU_AVAILABLE = True
except Exception:
    _GPU_AVAILABLE = False

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = [
    "node_id", "timestamp",
    "cpu_percent", "cpu_load_avg_1m", "cpu_load_avg_5m", "cpu_ctx_switches_per_sec",
    "mem_percent", "mem_available_bytes", "swap_percent",
    "disk_read_bytes_per_sec", "disk_write_bytes_per_sec", "disk_io_busy_percent",
    "net_bytes_sent_per_sec", "net_bytes_recv_per_sec",
    "net_drop_in", "net_drop_out", "net_err_in", "net_err_out",
    "open_file_descriptors", "tcp_connections_established", "process_count",
    "gpu_utilization_percent", "gpu_memory_used_bytes", "gpu_memory_free_bytes",
    "gpu_memory_percent", "gpu_temperature_celsius", "gpu_power_draw_watts",
]


class MetricCollector:
    """
    Collects system metrics from psutil (and optionally pynvml for GPU).
    Tracks previous counter values to compute per-second rates.
    """

    def __init__(self, node_id: str, gpu_available: bool = _GPU_AVAILABLE):
        self.node_id = node_id
        self.gpu_available = gpu_available
        self._prev_disk = None
        self._prev_net = None
        self._prev_cpu_stats = None
        self._prev_time: Optional[float] = None
        # First call to cpu_percent always returns 0.0 — warm it up silently
        psutil.cpu_percent(interval=None)

    def collect(self) -> dict:
        now = time.monotonic()
        wall_time = datetime.now(timezone.utc).isoformat()

        cpu_percent = psutil.cpu_percent(interval=None)
        load_avg = psutil.getloadavg()
        cpu_stats = psutil.cpu_stats()
        mem = psutil.virtual_memory()
        swap = psutil.swap_memory()
        disk_io = psutil.disk_io_counters()
        net_io = psutil.net_io_counters()

        dt = (now - self._prev_time) if self._prev_time is not None else 1.0

        event = {
            "node_id": self.node_id,
            "timestamp": wall_time,
            "cpu_percent": cpu_percent,
            "cpu_load_avg_1m": load_avg[0],
            "cpu_load_avg_5m": load_avg[1],
            "cpu_ctx_switches_per_sec": round(
                self._delta(cpu_stats, self._prev_cpu_stats, "ctx_switches", dt), 2
            ),
            "mem_percent": mem.percent,
            "mem_available_bytes": mem.available,
            "swap_percent": swap.percent,
            "disk_read_bytes_per_sec": round(
                self._delta(disk_io, self._prev_disk, "read_bytes", dt), 2
            ),
            "disk_write_bytes_per_sec": round(
                self._delta(disk_io, self._prev_disk, "write_bytes", dt), 2
            ),
            "disk_io_busy_percent": round(
                self._disk_busy_pct(disk_io, self._prev_disk, dt), 2
            ),
            "net_bytes_sent_per_sec": round(
                self._delta(net_io, self._prev_net, "bytes_sent", dt), 2
            ),
            "net_bytes_recv_per_sec": round(
                self._delta(net_io, self._prev_net, "bytes_recv", dt), 2
            ),
            "net_drop_in": net_io.dropin if net_io else 0,
            "net_drop_out": net_io.dropout if net_io else 0,
            "net_err_in": net_io.errin if net_io else 0,
            "net_err_out": net_io.errout if net_io else 0,
            "open_file_descriptors": self._safe_open_fds(),
            "tcp_connections_established": self._safe_tcp_connections(),
            "process_count": len(psutil.pids()),
            "gpu_utilization_percent": None,
            "gpu_memory_used_bytes": None,
            "gpu_memory_free_bytes": None,
            "gpu_memory_percent": None,
            "gpu_temperature_celsius": None,
            "gpu_power_draw_watts": None,
        }

        if self.gpu_available:
            self._collect_gpu(event)

        self._prev_disk = disk_io
        self._prev_net = net_io
        self._prev_cpu_stats = cpu_stats
        self._prev_time = now

        return event

    @staticmethod
    def _delta(current, previous, field: str, dt: float) -> float:
        if current is None or previous is None:
            return 0.0
        return max(0.0, (getattr(current, field) - getattr(previous, field)) / dt)

    @staticmethod
    def _disk_busy_pct(current, previous, dt: float) -> float:
        if current is None or previous is None:
            return 0.0
        if not hasattr(current, "busy_time") or not hasattr(previous, "busy_time"):
            return 0.0
        delta_ms = current.busy_time - previous.busy_time
        return min(100.0, delta_ms / (dt * 10.0))

    @staticmethod
    def _safe_open_fds() -> int:
        try:
            return len(psutil.Process().open_files())
        except (psutil.AccessDenied, psutil.NoSuchProcess):
            return 0

    @staticmethod
    def _safe_tcp_connections() -> int:
        try:
            return len([c for c in psutil.net_connections() if c.status == "ESTABLISHED"])
        except (psutil.AccessDenied, psutil.NoSuchProcess):
            return 0

    def _collect_gpu(self, event: dict) -> None:
        try:
            handle = pynvml.nvmlDeviceGetHandleByIndex(0)
            util = pynvml.nvmlDeviceGetUtilizationRates(handle)
            mem_info = pynvml.nvmlDeviceGetMemoryInfo(handle)
            temp = pynvml.nvmlDeviceGetTemperature(handle, pynvml.NVML_TEMPERATURE_GPU)
            power = pynvml.nvmlDeviceGetPowerUsage(handle) / 1000.0
            event["gpu_utilization_percent"] = util.gpu
            event["gpu_memory_used_bytes"] = mem_info.used
            event["gpu_memory_free_bytes"] = mem_info.free
            event["gpu_memory_percent"] = round((mem_info.used / mem_info.total) * 100, 2)
            event["gpu_temperature_celsius"] = temp
            event["gpu_power_draw_watts"] = round(power, 2)
        except Exception as exc:
            logger.warning("GPU metric collection failed: %s", exc)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )

    from kafka import KafkaProducer

    node_id = os.environ["NODE_ID"]
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "node-metrics")
    interval = float(os.environ.get("SAMPLE_INTERVAL", "1.0"))

    collector = MetricCollector(node_id=node_id)

    kafka_producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        retries=10,
        retry_backoff_ms=500,
    )

    logger.info("Producer started: node_id=%s topic=%s interval=%ss", node_id, topic, interval)

    while True:
        try:
            event = collector.collect()
            kafka_producer.send(topic, key=node_id, value=event)
            logger.debug("Published event: node_id=%s ts=%s", node_id, event["timestamp"])
        except Exception as exc:
            logger.error("Failed to publish event: %s", exc)
        time.sleep(interval)


if __name__ == "__main__":
    main()
