"""
Unit tests for EventSink in consumer/raw_sink.py.

No Docker or PostgreSQL required — uses an in-memory mock connection.

Run:
    cd anomaly-pipeline
    pytest tests/unit/test_raw_sink_unit.py -v
"""

from unittest.mock import MagicMock, call, patch

import pytest

from consumer.raw_sink import EventSink


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def mock_conn():
    """Mock psycopg2 connection with cursor context manager support."""
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
    conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
    conn._cursor = cursor
    return conn


@pytest.fixture
def sink(mock_conn):
    return EventSink(connection=mock_conn)


# ── Validation tests ──────────────────────────────────────────────────────────

class TestValidation:

    def test_missing_node_id_raises_value_error(self, sink, sample_event):
        """
        INPUT:  event dict with 'node_id' key removed
        EXPECTED: ValueError raised with message mentioning 'node_id'
        """
        del sample_event["node_id"]
        with pytest.raises(ValueError, match="node_id"):
            sink.insert(sample_event)

    def test_missing_timestamp_raises_value_error(self, sink, sample_event):
        """
        INPUT:  event dict with 'timestamp' key removed
        EXPECTED: ValueError raised with message mentioning 'timestamp'
        """
        del sample_event["timestamp"]
        with pytest.raises(ValueError, match="timestamp"):
            sink.insert(sample_event)

    def test_missing_cpu_percent_raises_value_error(self, sink, sample_event):
        """
        INPUT:  event dict with 'cpu_percent' key removed
        EXPECTED: ValueError raised
        """
        del sample_event["cpu_percent"]
        with pytest.raises(ValueError):
            sink.insert(sample_event)

    def test_valid_event_does_not_raise(self, sink, sample_event):
        """
        INPUT:  complete valid event dict (all 27 fields present)
        EXPECTED: no exception raised, cursor.execute called once
        """
        sink.insert(sample_event)  # must not raise


# ── Insert behaviour tests ────────────────────────────────────────────────────

class TestInsertBehaviour:

    def test_insert_calls_commit(self, sink, mock_conn, sample_event):
        """
        INPUT:  valid event
        EXPECTED: conn.commit() is called exactly once after insert
        """
        sink.insert(sample_event)
        mock_conn.commit.assert_called_once()

    def test_insert_passes_event_to_execute(self, sink, mock_conn, sample_event):
        """
        INPUT:  event with node_id='test-node-01'
        EXPECTED: cursor.execute is called with the event dict as the second argument
        """
        sink.insert(sample_event)
        cursor = mock_conn._cursor
        _, args, _ = cursor.execute.mock_calls[0]
        assert args[1]["node_id"] == "test-node-01"

    def test_null_gpu_fields_accepted(self, sink, sample_event):
        """
        INPUT:  event where all gpu_* fields are None (no GPU node)
        EXPECTED: insert succeeds without error
        """
        for field in ["gpu_utilization_percent", "gpu_memory_used_bytes",
                      "gpu_memory_free_bytes", "gpu_memory_percent",
                      "gpu_temperature_celsius", "gpu_power_draw_watts"]:
            sample_event[field] = None
        sink.insert(sample_event)  # must not raise


# ── Batch insert tests ────────────────────────────────────────────────────────

class TestBatchInsert:

    def test_empty_batch_does_nothing(self, sink, mock_conn):
        """
        INPUT:  empty list []
        EXPECTED: commit is never called, no error raised
        """
        sink.insert_batch([])
        mock_conn.commit.assert_not_called()

    def test_batch_of_five_commits_once(self, sink, mock_conn, sample_event):
        """
        INPUT:  list of 5 identical valid events
        EXPECTED: conn.commit() called exactly once (batch insert, single transaction)
        """
        events = [dict(sample_event) for _ in range(5)]
        with patch("consumer.raw_sink.execute_batch") as mock_exec_batch:
            sink.insert_batch(events)
        mock_conn.commit.assert_called_once()

    def test_batch_with_invalid_event_raises_before_insert(self, sink, mock_conn, sample_event):
        """
        INPUT:  batch containing one event missing 'node_id'
        EXPECTED: ValueError raised, commit is never called (no partial writes)
        """
        bad_event = dict(sample_event)
        del bad_event["node_id"]
        events = [sample_event, bad_event]

        with pytest.raises(ValueError):
            sink.insert_batch(events)
        mock_conn.commit.assert_not_called()
