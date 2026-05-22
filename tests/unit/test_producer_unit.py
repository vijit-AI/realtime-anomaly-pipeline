"""
Unit tests for MetricCollector in producer/producer.py.

No Docker, Kafka, or real hardware required — all psutil/pynvml calls are mocked.

Run:
    cd anomaly-pipeline
    pip install -r tests/requirements.txt
    pytest tests/unit/test_producer_unit.py -v
"""

import json
import sys
import time
from unittest.mock import MagicMock, patch

import pytest

# Stub out pynvml before importing producer so the module loads without NVIDIA drivers
sys.modules.setdefault("pynvml", MagicMock())

from producer.producer import MetricCollector, REQUIRED_FIELDS


# ── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture
def mock_psutil():
    """Fully mocked psutil with deterministic, realistic return values."""
    with patch("producer.producer.psutil") as m:
        m.cpu_percent.return_value = 42.5
        m.getloadavg.return_value = (1.2, 0.8, 0.5)
        m.cpu_stats.return_value = MagicMock(ctx_switches=1_000_000)
        m.virtual_memory.return_value = MagicMock(percent=65.3, available=4_294_967_296)
        m.swap_memory.return_value = MagicMock(percent=10.0)
        m.disk_io_counters.return_value = MagicMock(
            read_bytes=1_073_741_824, write_bytes=536_870_912, busy_time=5000
        )
        m.net_io_counters.return_value = MagicMock(
            bytes_sent=104_857_600, bytes_recv=209_715_200,
            dropin=0, dropout=0, errin=0, errout=0,
        )
        m.Process.return_value.open_files.return_value = [MagicMock()] * 12
        m.net_connections.return_value = [MagicMock(status="ESTABLISHED")] * 8
        m.pids.return_value = list(range(150))
        yield m


@pytest.fixture
def collector(mock_psutil):
    return MetricCollector(node_id="test-node-01", gpu_available=False)


# ── Schema tests ──────────────────────────────────────────────────────────────

class TestEventSchema:

    def test_event_contains_all_required_fields(self, collector):
        """
        INPUT:  node_id='test-node-01', mocked psutil with deterministic values
        EXPECTED: event dict contains every field in REQUIRED_FIELDS (27 fields)
        """
        event = collector.collect()
        missing = [f for f in REQUIRED_FIELDS if f not in event]
        assert not missing, f"Event is missing fields: {missing}"

    def test_required_fields_count(self):
        """
        INPUT:  REQUIRED_FIELDS constant
        EXPECTED: exactly 27 fields defined
        """
        assert len(REQUIRED_FIELDS) == 27, (
            f"Expected 27 required fields, got {len(REQUIRED_FIELDS)}"
        )

    def test_event_node_id_matches_constructor(self, collector):
        """
        INPUT:  MetricCollector(node_id='test-node-01')
        EXPECTED: event['node_id'] == 'test-node-01'
        """
        event = collector.collect()
        assert event["node_id"] == "test-node-01"

    def test_event_timestamp_is_iso8601_with_timezone(self, collector):
        """
        INPUT:  any call to collect()
        EXPECTED: timestamp is ISO 8601 string that includes timezone offset (UTC)
        """
        from datetime import datetime
        event = collector.collect()
        ts = datetime.fromisoformat(event["timestamp"])
        assert ts.tzinfo is not None, "timestamp must include timezone info (UTC)"

    def test_event_is_json_serializable(self, collector):
        """
        INPUT:  collected event dict (with None GPU fields)
        EXPECTED: json.dumps() produces valid JSON, json.loads() round-trips cleanly
        """
        event = collector.collect()
        serialized = json.dumps(event)
        deserialized = json.loads(serialized)
        assert deserialized["node_id"] == "test-node-01"
        assert deserialized["gpu_utilization_percent"] is None


# ── CPU metric tests ──────────────────────────────────────────────────────────

class TestCpuMetrics:

    def test_cpu_percent_value(self, mock_psutil, collector):
        """
        INPUT:  psutil.cpu_percent returns 42.5
        EXPECTED: event['cpu_percent'] == 42.5
        """
        mock_psutil.cpu_percent.return_value = 42.5
        event = collector.collect()
        assert event["cpu_percent"] == 42.5

    def test_load_avg_1m_and_5m_populated(self, mock_psutil, collector):
        """
        INPUT:  psutil.getloadavg returns (1.2, 0.8, 0.5)
        EXPECTED: cpu_load_avg_1m=1.2, cpu_load_avg_5m=0.8
        """
        mock_psutil.getloadavg.return_value = (1.2, 0.8, 0.5)
        event = collector.collect()
        assert event["cpu_load_avg_1m"] == 1.2
        assert event["cpu_load_avg_5m"] == 0.8

    def test_cpu_percent_boundary_100(self, mock_psutil, collector):
        """
        INPUT:  psutil.cpu_percent returns 100.0 (fully loaded)
        EXPECTED: event['cpu_percent'] == 100.0 (not capped or altered)
        """
        mock_psutil.cpu_percent.return_value = 100.0
        event = collector.collect()
        assert event["cpu_percent"] == 100.0


# ── Rate computation tests ────────────────────────────────────────────────────

class TestRateComputation:

    def test_all_rates_are_zero_on_first_call(self, mock_psutil):
        """
        INPUT:  first call to collect() — no previous state exists
        EXPECTED: disk_read_bytes_per_sec == 0.0 and net_bytes_sent_per_sec == 0.0
        """
        c = MetricCollector(node_id="test-node", gpu_available=False)
        event = c.collect()
        assert event["disk_read_bytes_per_sec"] == 0.0
        assert event["net_bytes_sent_per_sec"] == 0.0

    def test_disk_read_rate_on_second_call(self, mock_psutil):
        """
        INPUT:  two calls ~1 second apart; disk read_bytes increases by exactly 1 MiB
        EXPECTED: disk_read_bytes_per_sec ≈ 1_048_576 bytes/sec (within 10% tolerance)
        """
        c = MetricCollector(node_id="test-node", gpu_available=False)

        mock_psutil.disk_io_counters.return_value = MagicMock(
            read_bytes=0, write_bytes=0, busy_time=0
        )
        c.collect()  # first call sets baseline

        mock_psutil.disk_io_counters.return_value = MagicMock(
            read_bytes=1_048_576, write_bytes=0, busy_time=100
        )
        c._prev_time -= 1.0  # simulate 1 second elapsed

        event = c.collect()
        assert event["disk_read_bytes_per_sec"] == pytest.approx(1_048_576, rel=0.1)

    def test_net_recv_rate_on_second_call(self, mock_psutil):
        """
        INPUT:  two calls ~1 second apart; bytes_recv increases by 512 KiB
        EXPECTED: net_bytes_recv_per_sec ≈ 524_288 bytes/sec
        """
        c = MetricCollector(node_id="test-node", gpu_available=False)

        mock_psutil.net_io_counters.return_value = MagicMock(
            bytes_sent=0, bytes_recv=0, dropin=0, dropout=0, errin=0, errout=0
        )
        c.collect()

        mock_psutil.net_io_counters.return_value = MagicMock(
            bytes_sent=0, bytes_recv=524_288, dropin=0, dropout=0, errin=0, errout=0
        )
        c._prev_time -= 1.0

        event = c.collect()
        assert event["net_bytes_recv_per_sec"] == pytest.approx(524_288, rel=0.1)

    def test_rate_is_never_negative(self, mock_psutil):
        """
        INPUT:  counter decreases between calls (e.g. counter reset after reboot)
        EXPECTED: rate is clamped to 0.0, not negative
        """
        c = MetricCollector(node_id="test-node", gpu_available=False)

        mock_psutil.disk_io_counters.return_value = MagicMock(
            read_bytes=1_000_000, write_bytes=0, busy_time=0
        )
        c.collect()

        mock_psutil.disk_io_counters.return_value = MagicMock(
            read_bytes=0, write_bytes=0, busy_time=0  # counter reset
        )
        c._prev_time -= 1.0

        event = c.collect()
        assert event["disk_read_bytes_per_sec"] >= 0.0


# ── GPU metric tests ──────────────────────────────────────────────────────────

class TestGpuMetrics:

    def test_all_gpu_fields_are_none_when_no_gpu(self, mock_psutil):
        """
        INPUT:  MetricCollector(gpu_available=False)
        EXPECTED: all six gpu_* fields are None
        """
        c = MetricCollector(node_id="test-node", gpu_available=False)
        event = c.collect()

        gpu_fields = [
            "gpu_utilization_percent", "gpu_memory_used_bytes", "gpu_memory_free_bytes",
            "gpu_memory_percent", "gpu_temperature_celsius", "gpu_power_draw_watts",
        ]
        for field in gpu_fields:
            assert event[field] is None, f"Expected {field} to be None when gpu_available=False"

    def test_gpu_fields_populated_when_available(self, mock_psutil):
        """
        INPUT:  gpu_available=True, pynvml returns gpu=75%, temp=68°C, power=150W
        EXPECTED: gpu_utilization_percent=75, gpu_temperature_celsius=68,
                  gpu_power_draw_watts≈150.0
        """
        import producer.producer as prod_module

        mock_pynvml = MagicMock()
        mock_pynvml.nvmlDeviceGetHandleByIndex.return_value = MagicMock()
        mock_pynvml.nvmlDeviceGetUtilizationRates.return_value = MagicMock(gpu=75)
        mock_pynvml.nvmlDeviceGetMemoryInfo.return_value = MagicMock(
            used=4_294_967_296, free=4_294_967_296, total=8_589_934_592
        )
        mock_pynvml.nvmlDeviceGetTemperature.return_value = 68
        mock_pynvml.nvmlDeviceGetPowerUsage.return_value = 150_000  # mW

        with patch.object(prod_module, "pynvml", mock_pynvml):
            c = MetricCollector(node_id="test-node", gpu_available=True)
            event = c.collect()

        assert event["gpu_utilization_percent"] == 75
        assert event["gpu_temperature_celsius"] == 68
        assert event["gpu_power_draw_watts"] == pytest.approx(150.0, rel=0.01)
        assert event["gpu_memory_percent"] == pytest.approx(50.0, rel=0.01)

    def test_gpu_fields_remain_none_when_pynvml_raises(self, mock_psutil):
        """
        INPUT:  gpu_available=True but pynvml.nvmlDeviceGetHandleByIndex raises RuntimeError
        EXPECTED: all gpu_* fields remain None — exception is swallowed, not re-raised
        """
        import producer.producer as prod_module

        mock_pynvml = MagicMock()
        mock_pynvml.nvmlDeviceGetHandleByIndex.side_effect = RuntimeError("NVML failure")

        with patch.object(prod_module, "pynvml", mock_pynvml):
            c = MetricCollector(node_id="test-node", gpu_available=True)
            event = c.collect()  # must not raise

        assert event["gpu_utilization_percent"] is None
        assert event["gpu_temperature_celsius"] is None


# ── Memory / system metric tests ──────────────────────────────────────────────

class TestMemoryAndSystemMetrics:

    def test_mem_percent_value(self, mock_psutil, collector):
        """
        INPUT:  psutil.virtual_memory().percent = 65.3
        EXPECTED: event['mem_percent'] == 65.3
        """
        mock_psutil.virtual_memory.return_value = MagicMock(
            percent=65.3, available=4_294_967_296
        )
        event = collector.collect()
        assert event["mem_percent"] == 65.3

    def test_process_count_from_pids(self, mock_psutil, collector):
        """
        INPUT:  psutil.pids() returns a list of 150 PIDs
        EXPECTED: event['process_count'] == 150
        """
        mock_psutil.pids.return_value = list(range(150))
        event = collector.collect()
        assert event["process_count"] == 150

    def test_open_fds_returns_zero_on_access_denied(self, mock_psutil):
        """
        INPUT:  psutil.Process().open_files() raises AccessDenied (common in containers)
        EXPECTED: event['open_file_descriptors'] == 0 (error is handled, not raised)
        """
        mock_psutil.Process.return_value.open_files.side_effect = mock_psutil.AccessDenied
        mock_psutil.AccessDenied = Exception

        c = MetricCollector(node_id="test-node", gpu_available=False)
        event = c.collect()
        assert event["open_file_descriptors"] == 0
