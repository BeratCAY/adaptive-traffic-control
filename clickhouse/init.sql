CREATE DATABASE IF NOT EXISTS traffic_db;

CREATE TABLE IF NOT EXISTS traffic_db.window_metrics (
    window_start DateTime,
    window_end DateTime,
    scenario String,
    algorithm String,
    tls_id String,
    avg_queue Float64,
    avg_wait_time Float64,
    avg_speed Float64,
    avg_occupancy Float64,
    selected_plan String,
    latency_ms Float64,
    record_count UInt32
) ENGINE = MergeTree()
ORDER BY (scenario, algorithm, tls_id, window_start);

CREATE TABLE IF NOT EXISTS traffic_db.signal_changes (
    event_time DateTime64(3),
    sim_step UInt32,
    scenario String,
    algorithm String,
    tls_id String,
    old_phase Int32,
    new_phase Int32,
    plan_label String
) ENGINE = MergeTree()
ORDER BY (scenario, algorithm, tls_id, event_time);
