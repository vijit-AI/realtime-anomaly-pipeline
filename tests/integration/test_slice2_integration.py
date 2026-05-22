"""
Integration tests for Slice 2 — requires Docker Compose + Flink running.

Automatically skipped if Flink (port 8081) or PostgreSQL (port 5433) are unreachable.

Run:
    pytest tests/integration/test_slice2_integration.py -v -m integration
"""

import time

import psycopg2
import pytest
import requests

pytestmark = pytest.mark.integration

FLINK_URL = "http://localhost:8081"
DB_DSN = dict(
    host="localhost", port=5433,
    dbname="anomaly_pipeline", user="pipeline", password="pipeline_secret"
)

EXPECTED_NODES = {"node-01", "node-02", "node-03", "node-04", "node-05"}
EXPECTED_METRICS = {
    "cpu_percent", "cpu_load_avg_1m", "cpu_load_avg_5m",
    "mem_percent", "swap_percent",
    "disk_read_bytes_per_sec", "disk_write_bytes_per_sec",
}


@pytest.fixture(scope="module")
def pg():
    conn = psycopg2.connect(**DB_DSN)
    yield conn
    conn.close()


# ── Flink cluster health ───────────────────────────────────────────────────────

class TestFlinkCluster:

    def test_flink_web_ui_is_reachable(self):
        """
        INPUT:  GET http://localhost:8081/overview
        EXPECTED: HTTP 200 — Flink JobManager is up
        """
        resp = requests.get(f"{FLINK_URL}/overview", timeout=5)
        assert resp.status_code == 200

    def test_flink_has_running_job(self):
        """
        INPUT:  GET http://localhost:8081/jobs/overview
        EXPECTED: at least one job in RUNNING state
        """
        resp = requests.get(f"{FLINK_URL}/jobs/overview", timeout=5)
        assert resp.status_code == 200
        jobs = resp.json().get("jobs", [])
        running = [j for j in jobs if j["state"] == "RUNNING"]
        assert len(running) >= 1, f"No running Flink jobs found. Jobs: {jobs}"

    def test_flink_job_has_five_task_slots(self):
        """
        INPUT:  GET http://localhost:8081/taskmanagers
        EXPECTED: total task slots >= 5 (one per node partition)
        """
        resp = requests.get(f"{FLINK_URL}/taskmanagers", timeout=5)
        assert resp.status_code == 200
        tms = resp.json().get("taskmanagers", [])
        total_slots = sum(tm.get("slotsNumber", 0) for tm in tms)
        assert total_slots >= 5, f"Expected >= 5 task slots, got {total_slots}"

    def test_flink_checkpoint_is_configured(self):
        """
        INPUT:  Flink job configuration via REST API
        EXPECTED: checkpointing is enabled with EXACTLY_ONCE mode
        """
        # Get the running job ID
        resp = requests.get(f"{FLINK_URL}/jobs/overview", timeout=5)
        jobs = [j for j in resp.json().get("jobs", []) if j["state"] == "RUNNING"]
        assert jobs, "No running job found"
        job_id = jobs[0]["jid"]

        config_resp = requests.get(f"{FLINK_URL}/jobs/{job_id}/checkpoints/config", timeout=5)
        assert config_resp.status_code == 200
        cfg = config_resp.json()
        assert cfg.get("mode") == "EXACTLY_ONCE", f"Expected EXACTLY_ONCE, got: {cfg.get('mode')}"
        assert cfg.get("interval") == 10000, f"Expected 10000ms interval, got: {cfg.get('interval')}"


# ── Feature vector population ─────────────────────────────────────────────────

class TestFeatureVectors:

    def test_feature_vectors_table_populates(self, pg):
        """
        INPUT:  Flink job running against 5 producers
        EXPECTED: within 90 seconds, feature_vectors table has rows
                  (first window needs 60s of data + 5s watermark lag)
        """
        deadline = time.time() + 90
        with pg.cursor() as cur:
            while time.time() < deadline:
                cur.execute("SELECT COUNT(*) FROM feature_vectors")
                pg.commit()
                count = cur.fetchone()[0]
                if count > 0:
                    return
                time.sleep(5)
        pytest.fail("feature_vectors table is empty after 90 seconds")

    def test_all_five_nodes_have_feature_vectors(self, pg):
        """
        INPUT:  Flink running against all 5 node producers
        EXPECTED: all 5 node_ids appear in feature_vectors within 120 seconds
        """
        deadline = time.time() + 120
        with pg.cursor() as cur:
            while time.time() < deadline:
                cur.execute("SELECT DISTINCT node_id FROM feature_vectors")
                pg.commit()
                found = {row[0] for row in cur.fetchall()}
                if EXPECTED_NODES.issubset(found):
                    return
                time.sleep(5)
        pytest.fail(f"Missing nodes in feature_vectors: {EXPECTED_NODES - found}")

    def test_core_metrics_are_present(self, pg):
        """
        INPUT:  feature_vectors rows for node-01
        EXPECTED: cpu_percent, mem_percent, disk_* metrics all appear
        """
        with pg.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT metric FROM feature_vectors WHERE node_id = 'node-01'"
            )
            pg.commit()
            found = {row[0] for row in cur.fetchall()}
        missing = EXPECTED_METRICS - found
        assert not missing, f"Missing metrics for node-01: {missing}"

    def test_stats_fields_are_non_null(self, pg):
        """
        INPUT:  a sample of feature_vectors rows
        EXPECTED: mean, max, min, std_dev are all non-null; sample_count > 0
        """
        with pg.cursor() as cur:
            cur.execute("""
                SELECT mean, max, min, std_dev, sample_count
                FROM feature_vectors
                WHERE metric = 'cpu_percent' AND node_id = 'node-01'
                ORDER BY window_start DESC
                LIMIT 5
            """)
            pg.commit()
            rows = cur.fetchall()
        assert rows, "No cpu_percent rows found for node-01"
        for mean, max_, min_, std_dev, sample_count in rows:
            assert mean is not None
            assert max_ is not None
            assert min_ is not None
            assert std_dev is not None
            assert sample_count is not None and sample_count > 0

    def test_max_gte_mean_gte_min(self, pg):
        """
        INPUT:  feature_vectors rows
        EXPECTED: max >= mean >= min for all rows (basic sanity on window stats)
        """
        with pg.cursor() as cur:
            cur.execute("""
                SELECT node_id, metric, window_start, mean, max, min
                FROM feature_vectors
                WHERE mean IS NOT NULL
                LIMIT 100
            """)
            pg.commit()
            rows = cur.fetchall()
        assert rows, "No feature_vectors rows found"
        for node_id, metric, ws, mean, max_, min_ in rows:
            assert max_ >= mean, f"{node_id}/{metric}/{ws}: max={max_} < mean={mean}"
            assert mean >= min_, f"{node_id}/{metric}/{ws}: mean={mean} < min={min_}"

    def test_rate_of_change_non_null_after_second_window(self, pg):
        """
        INPUT:  at least two consecutive windows for the same (node, metric)
        EXPECTED: rate_of_change is non-null from the second window onward
        """
        with pg.cursor() as cur:
            cur.execute("""
                SELECT rate_of_change
                FROM feature_vectors
                WHERE metric = 'cpu_percent' AND node_id = 'node-01'
                ORDER BY window_start ASC
                OFFSET 1  -- skip the first window where rate is NULL
                LIMIT 10
            """)
            pg.commit()
            rows = cur.fetchall()
        assert rows, "Not enough windows to test rate_of_change"
        non_null = [r[0] for r in rows if r[0] is not None]
        assert len(non_null) > 0, "rate_of_change is still NULL after second window"

    def test_window_slide_produces_overlapping_windows(self, pg):
        """
        INPUT:  feature_vectors for node-01/cpu_percent
        EXPECTED: consecutive window_start values differ by ~5 seconds (SLIDE_SIZE_SEC)
        """
        with pg.cursor() as cur:
            cur.execute("""
                SELECT EXTRACT(EPOCH FROM window_start)::BIGINT
                FROM feature_vectors
                WHERE metric = 'cpu_percent' AND node_id = 'node-01'
                ORDER BY window_start ASC
                LIMIT 5
            """)
            pg.commit()
            starts = [row[0] for row in cur.fetchall()]
        assert len(starts) >= 2, "Need at least 2 windows to check slide interval"
        diffs = [starts[i + 1] - starts[i] for i in range(len(starts) - 1)]
        for diff in diffs:
            assert 4 <= diff <= 6, f"Window slide interval should be ~5s, got {diff}s"

    def test_idempotent_inserts_on_duplicate_write(self, pg):
        """
        INPUT:  manually insert a duplicate row into feature_vectors
        EXPECTED: ON CONFLICT DO NOTHING — no error, row count unchanged
        """
        with pg.cursor() as cur:
            # Fetch an existing row to duplicate
            cur.execute("""
                SELECT node_id, window_start, window_end, metric,
                       mean, max, min, std_dev, rate_of_change, sample_count
                FROM feature_vectors LIMIT 1
            """)
            pg.commit()
            row = cur.fetchone()
        if row is None:
            pytest.skip("No rows in feature_vectors yet")

        node_id, ws, we, metric, mean, max_, min_, std, roc, cnt = row

        with pg.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM feature_vectors")
            before = cur.fetchone()[0]
            # Try to insert the exact same row
            cur.execute("""
                INSERT INTO feature_vectors
                    (node_id, window_start, window_end, metric,
                     mean, max, min, std_dev, rate_of_change, sample_count)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (node_id, window_start, window_end, metric) DO NOTHING
            """, (node_id, ws, we, metric, mean, max_, min_, std, roc, cnt))
            pg.commit()
            cur.execute("SELECT COUNT(*) FROM feature_vectors")
            after = cur.fetchone()[0]
        assert after == before, "Duplicate insert changed row count — idempotency broken"
