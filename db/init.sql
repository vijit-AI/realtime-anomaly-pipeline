CREATE TABLE IF NOT EXISTS raw_metrics (
    id                          BIGSERIAL PRIMARY KEY,
    node_id                     TEXT NOT NULL,
    timestamp                   TIMESTAMPTZ NOT NULL,

    -- CPU
    cpu_percent                 DOUBLE PRECISION,
    cpu_load_avg_1m             DOUBLE PRECISION,
    cpu_load_avg_5m             DOUBLE PRECISION,
    cpu_ctx_switches_per_sec    DOUBLE PRECISION,

    -- Memory
    mem_percent                 DOUBLE PRECISION,
    mem_available_bytes         BIGINT,
    swap_percent                DOUBLE PRECISION,

    -- Disk I/O
    disk_read_bytes_per_sec     DOUBLE PRECISION,
    disk_write_bytes_per_sec    DOUBLE PRECISION,
    disk_io_busy_percent        DOUBLE PRECISION,

    -- Network
    net_bytes_sent_per_sec      DOUBLE PRECISION,
    net_bytes_recv_per_sec      DOUBLE PRECISION,
    net_drop_in                 BIGINT,
    net_drop_out                BIGINT,
    net_err_in                  BIGINT,
    net_err_out                 BIGINT,

    -- System
    open_file_descriptors       INTEGER,
    tcp_connections_established INTEGER,
    process_count               INTEGER,

    -- GPU (nullable — not all nodes have GPUs)
    gpu_utilization_percent     DOUBLE PRECISION,
    gpu_memory_used_bytes       BIGINT,
    gpu_memory_free_bytes       BIGINT,
    gpu_memory_percent          DOUBLE PRECISION,
    gpu_temperature_celsius     DOUBLE PRECISION,
    gpu_power_draw_watts        DOUBLE PRECISION
);

-- Index for Grafana time-range queries
CREATE INDEX IF NOT EXISTS idx_raw_metrics_node_timestamp
    ON raw_metrics (node_id, timestamp DESC);

-- Index for time-range scans
CREATE INDEX IF NOT EXISTS idx_raw_metrics_timestamp
    ON raw_metrics (timestamp DESC);

-- ── Feature Vectors (Slice 2) ────────────────────────────────────────────────
-- One row per (node, metric, window). Populated by the PyFlink job.
-- Unique constraint enables idempotent inserts (ON CONFLICT DO NOTHING),
-- which gives exactly-once semantics when combined with Flink checkpointing.

CREATE TABLE IF NOT EXISTS feature_vectors (
    id              BIGSERIAL PRIMARY KEY,
    node_id         TEXT        NOT NULL,
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    metric          TEXT        NOT NULL,
    mean            DOUBLE PRECISION,
    max             DOUBLE PRECISION,
    min             DOUBLE PRECISION,
    std_dev         DOUBLE PRECISION,
    rate_of_change  DOUBLE PRECISION,  -- (mean - prev_window_mean) / |prev_window_mean|; NULL for first window
    sample_count    INTEGER,

    CONSTRAINT uq_feature_vectors UNIQUE (node_id, window_start, window_end, metric)
);

CREATE INDEX IF NOT EXISTS idx_fv_node_window
    ON feature_vectors (node_id, window_start DESC);

CREATE INDEX IF NOT EXISTS idx_fv_window
    ON feature_vectors (window_start DESC);
