CREATE DATABASE IF NOT EXISTS traffic_db;

-- 1. Spark tarafından hesaplanan pencere bazlı kavşak metrikleri
CREATE TABLE IF NOT EXISTS traffic_db.intersection_metrics (
    event_time DateTime64(3),
    window_start DateTime64(3),
    window_end DateTime64(3),
    scenario LowCardinality(String),
    control_mode LowCardinality(String),
    seed UInt32,
    intersection_id LowCardinality(String),
    queue_length Float32,
    avg_wait_time Float32,
    avg_speed Float32,
    occupancy Float32,
    throughput UInt32,
    stop_count UInt32
) ENGINE = MergeTree()
ORDER BY (scenario, control_mode, seed, intersection_id, window_end);

-- 2. Karar servisinin ürettiği sinyal planı değişiklikleri
CREATE TABLE IF NOT EXISTS traffic_db.signal_plan_changes (
    event_time DateTime64(3),
    sim_time Float32,
    scenario LowCardinality(String),
    control_mode LowCardinality(String),
    seed UInt32,
    intersection_id LowCardinality(String),
    density_level LowCardinality(String),
    previous_plan LowCardinality(String),
    new_plan LowCardinality(String),
    reason String
) ENGINE = MergeTree()
ORDER BY (scenario, control_mode, seed, intersection_id, event_time);

-- 3. Sistem performansı ve uçtan uca (E2E) gecikme kayıtları
CREATE TABLE IF NOT EXISTS traffic_db.system_latency_logs (
    event_time DateTime64(3),
    scenario LowCardinality(String),
    control_mode LowCardinality(String),
    seed UInt32,
    intersection_id LowCardinality(String),
    e2e_latency_ms Float32,
    records_per_sec Float32
) ENGINE = MergeTree()
ORDER BY (scenario, control_mode, seed, event_time);
-- Önceki koşular boş kimlik taşır. Mevcut veri birimlerini silmeden güncelle.
ALTER TABLE traffic_db.intersection_metrics
    ADD COLUMN IF NOT EXISTS run_id String DEFAULT '',
    ADD COLUMN IF NOT EXISTS active_plan String DEFAULT '',
    ADD COLUMN IF NOT EXISTS sim_time Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS sample_count UInt32 DEFAULT 0;

ALTER TABLE traffic_db.signal_plan_changes ADD COLUMN IF NOT EXISTS run_id String DEFAULT '';

ALTER TABLE traffic_db.system_latency_logs
    ADD COLUMN IF NOT EXISTS run_id String DEFAULT '',
    ADD COLUMN IF NOT EXISTS sim_time Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS previous_plan String DEFAULT '',
    ADD COLUMN IF NOT EXISTS new_plan String DEFAULT '',
    ADD COLUMN IF NOT EXISTS reason String DEFAULT '';
