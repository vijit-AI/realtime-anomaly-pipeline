"""
Unit tests for Slice 2 pure helper functions in flink/job.py.

No Flink cluster or Docker required — these functions are pure Python.
Imported directly from flink/job.py.
"""

import math
import sys
import os

import pytest

# Allow importing flink/job.py without pyflink installed locally.
# We stub out every pyflink symbol that job.py imports at module level.
import types
from unittest.mock import MagicMock

def _stub(name):
    m = sys.modules.get(name)
    if m is None:
        m = types.ModuleType(name)
        sys.modules[name] = m
    return m

# Build the module hierarchy
for _path in [
    "pyflink",
    "pyflink.common",
    "pyflink.common.serialization",
    "pyflink.datastream",
    "pyflink.datastream.connectors",
    "pyflink.datastream.connectors.kafka",
    "pyflink.datastream.functions",
    "pyflink.datastream.state",
    "pyflink.datastream.window",
]:
    _stub(_path)

# pyflink.common — symbols used at import time in job.py
_pc = sys.modules["pyflink.common"]
_pc.Duration = MagicMock()
_pc.Types = MagicMock()
_pc.WatermarkStrategy = MagicMock()

# pyflink.common.serialization
sys.modules["pyflink.common.serialization"].SimpleStringSchema = MagicMock()

# pyflink.datastream
_pd = sys.modules["pyflink.datastream"]
_pd.CheckpointingMode = MagicMock()
_pd.StreamExecutionEnvironment = MagicMock()

# pyflink.datastream.connectors.kafka
_kafka = sys.modules["pyflink.datastream.connectors.kafka"]
_kafka.KafkaOffsetResetStrategy = MagicMock()
_kafka.KafkaOffsetsInitializer = MagicMock()
_kafka.KafkaSource = MagicMock()

# pyflink.datastream.functions — base classes that job.py inherits from
_funcs = sys.modules["pyflink.datastream.functions"]
_funcs.ProcessWindowFunction = object
_funcs.KeyedProcessFunction = object
_funcs.SinkFunction = object

# pyflink.datastream.state
sys.modules["pyflink.datastream.state"].ValueStateDescriptor = MagicMock()

# pyflink.datastream.window
_win = sys.modules["pyflink.datastream.window"]
_win.SlidingEventTimeWindows = MagicMock()
_win.Time = MagicMock()

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "flink"))
from job import compute_stats, compute_rate_of_change, parse_timestamp_ms  # noqa: E402


# ── compute_stats ──────────────────────────────────────────────────────────────

class TestComputeStats:

    def test_empty_list_returns_all_none(self):
        """
        INPUT:    []
        EXPECTED: {mean: None, max: None, min: None, std_dev: None}
        """
        result = compute_stats([])
        assert result == {"mean": None, "max": None, "min": None, "std_dev": None}

    def test_single_value(self):
        """
        INPUT:    [42.0]
        EXPECTED: mean=max=min=42.0, std_dev=0.0
        """
        r = compute_stats([42.0])
        assert r["mean"] == 42.0
        assert r["max"] == 42.0
        assert r["min"] == 42.0
        assert r["std_dev"] == 0.0

    def test_uniform_values_have_zero_std_dev(self):
        """
        INPUT:    [5.0, 5.0, 5.0, 5.0]
        EXPECTED: std_dev=0.0, mean=5.0
        """
        r = compute_stats([5.0] * 4)
        assert r["std_dev"] == 0.0
        assert r["mean"] == 5.0

    def test_mean_is_arithmetic_average(self):
        """
        INPUT:    [1.0, 2.0, 3.0, 4.0, 5.0]
        EXPECTED: mean=3.0
        """
        r = compute_stats([1.0, 2.0, 3.0, 4.0, 5.0])
        assert r["mean"] == pytest.approx(3.0)

    def test_max_and_min_are_correct(self):
        """
        INPUT:    [10.0, -5.0, 0.0, 7.5]
        EXPECTED: max=10.0, min=-5.0
        """
        r = compute_stats([10.0, -5.0, 0.0, 7.5])
        assert r["max"] == 10.0
        assert r["min"] == -5.0

    def test_std_dev_known_value(self):
        """
        INPUT:    [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
        EXPECTED: std_dev=2.0  (textbook example)
        """
        r = compute_stats([2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0])
        assert r["std_dev"] == pytest.approx(2.0)

    def test_integer_inputs_are_handled(self):
        """
        INPUT:    [1, 2, 3]  (integers, not floats)
        EXPECTED: no TypeError, mean=2.0
        """
        r = compute_stats([1, 2, 3])
        assert r["mean"] == pytest.approx(2.0)

    def test_large_list_performance(self):
        """
        INPUT:    list of 10,000 values drawn from a 60-second window
        EXPECTED: completes without error, mean ≈ 50.0
        """
        values = [float(i % 100) for i in range(10_000)]
        r = compute_stats(values)
        assert r["mean"] is not None
        assert r["std_dev"] >= 0.0


# ── compute_rate_of_change ────────────────────────────────────────────────────

class TestComputeRateOfChange:

    def test_none_prev_mean_returns_none(self):
        """
        INPUT:    current=50.0, prev=None  (first window — no previous)
        EXPECTED: None
        """
        assert compute_rate_of_change(50.0, None) is None

    def test_zero_prev_mean_returns_none(self):
        """
        INPUT:    current=5.0, prev=0.0
        EXPECTED: None  (avoid division by zero)
        """
        assert compute_rate_of_change(5.0, 0.0) is None

    def test_positive_increase(self):
        """
        INPUT:    current=110.0, prev=100.0
        EXPECTED: +0.10  (10% increase)
        """
        assert compute_rate_of_change(110.0, 100.0) == pytest.approx(0.10)

    def test_negative_decrease(self):
        """
        INPUT:    current=90.0, prev=100.0
        EXPECTED: -0.10  (10% decrease)
        """
        assert compute_rate_of_change(90.0, 100.0) == pytest.approx(-0.10)

    def test_no_change(self):
        """
        INPUT:    current=50.0, prev=50.0
        EXPECTED: 0.0
        """
        assert compute_rate_of_change(50.0, 50.0) == pytest.approx(0.0)

    def test_negative_prev_mean_uses_absolute_value(self):
        """
        INPUT:    current=-5.0, prev=-10.0
        EXPECTED: (-5 - -10) / |-10| = 5/10 = +0.5
        Negative metrics (e.g. net counters on wrap-around) should still
        produce a sensible magnitude.
        """
        assert compute_rate_of_change(-5.0, -10.0) == pytest.approx(0.5)


# ── parse_timestamp_ms ────────────────────────────────────────────────────────

class TestParseTimestampMs:

    def test_utc_timestamp(self):
        """
        INPUT:    '1970-01-01T00:00:01+00:00'
        EXPECTED: 1000 ms  (1 second after epoch in UTC)
        """
        assert parse_timestamp_ms("1970-01-01T00:00:01+00:00") == 1000

    def test_timestamp_with_offset(self):
        """
        INPUT:    '1970-01-01T01:00:00+01:00'  (1 hour ahead of UTC = epoch)
        EXPECTED: 0 ms
        """
        assert parse_timestamp_ms("1970-01-01T01:00:00+01:00") == 0

    def test_naive_timestamp_treated_as_utc(self):
        """
        INPUT:    '1970-01-01T00:00:02'  (no timezone info)
        EXPECTED: 2000 ms  (assumed UTC)
        """
        assert parse_timestamp_ms("1970-01-01T00:00:02") == 2000

    def test_producer_format_is_parseable(self):
        """
        INPUT:    a timestamp in the format the producer emits
        EXPECTED: returns a positive integer (ms since epoch)
        """
        ts = "2026-05-22T11:30:00+00:00"
        result = parse_timestamp_ms(ts)
        assert isinstance(result, int)
        assert result > 0
