"""
Shared pytest fixtures for Slice 1 tests.

Unit tests run without Docker.
Integration tests require Docker Compose to be running — they are skipped automatically
if the services are unreachable.
"""

import os
import sys
import socket

import pytest

# Add project root to path so producer/consumer modules are importable
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


def _port_open(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "integration: marks tests that require Docker Compose to be running"
    )


def pytest_collection_modifyitems(config, items):
    kafka_up = _port_open("localhost", 9093)
    pg_up = _port_open("localhost", 5433)

    skip_integration = pytest.mark.skip(
        reason="Integration tests require Docker Compose running "
               "(kafka:9092 or postgresql:5432 not reachable)"
    )
    for item in items:
        if "integration" in item.keywords:
            if not kafka_up or not pg_up:
                item.add_marker(skip_integration)


@pytest.fixture
def sample_event():
    """A minimal valid metric event dict for testing the sink."""
    return {
        "node_id": "test-node-01",
        "timestamp": "2026-01-01T00:00:00+00:00",
        "cpu_percent": 42.5,
        "cpu_load_avg_1m": 1.2,
        "cpu_load_avg_5m": 0.8,
        "cpu_ctx_switches_per_sec": 1200.0,
        "mem_percent": 65.3,
        "mem_available_bytes": 4294967296,
        "swap_percent": 10.0,
        "disk_read_bytes_per_sec": 1048576.0,
        "disk_write_bytes_per_sec": 524288.0,
        "disk_io_busy_percent": 5.0,
        "net_bytes_sent_per_sec": 102400.0,
        "net_bytes_recv_per_sec": 204800.0,
        "net_drop_in": 0,
        "net_drop_out": 0,
        "net_err_in": 0,
        "net_err_out": 0,
        "open_file_descriptors": 12,
        "tcp_connections_established": 8,
        "process_count": 150,
        "gpu_utilization_percent": None,
        "gpu_memory_used_bytes": None,
        "gpu_memory_free_bytes": None,
        "gpu_memory_percent": None,
        "gpu_temperature_celsius": None,
        "gpu_power_draw_watts": None,
    }
