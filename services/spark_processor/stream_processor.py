from pathlib import Path
import json
import os
import time
from datetime import datetime, timezone

import clickhouse_connect
import yaml
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, col, coalesce, lit, trim, least, collect_set, count, from_json, max as spark_max, max_by,
    min as spark_min, size, sum as spark_sum, to_timestamp, window,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


def load_yaml(path):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def ensure_kafka_topics(bootstrap_servers, topics, retries=20):
    for attempt in range(1, retries + 1):
        admin = None
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
            existing = set(admin.list_topics())
            to_create = [
                NewTopic(name=t, num_partitions=1, replication_factor=1)
                for t in topics
                if t not in existing
            ]
            if to_create:
                try:
                    admin.create_topics(new_topics=to_create, validate_only=False)
                except TopicAlreadyExistsError:
                    pass
            print(f"[OK] Kafka topic'leri hazir: {topics}", flush=True)
            return
        except Exception as exc:
            print(f"[WAIT] Kafka topic hazirlaniyor ({attempt}/{retries}): {exc}", flush=True)
            time.sleep(2)
        finally:
            if admin is not None:
                try:
                    admin.close()
                except Exception:
                    pass
    raise RuntimeError("Kafka topic'leri olusturulamadi.")


def connect_kafka_producer(bootstrap_servers, retries=20):
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
            )
            print(f"[OK] Spark Kafka Producer baglandi: {bootstrap_servers}", flush=True)
            return producer
        except Exception as exc:
            print(f"[WAIT] Kafka bekleniyor ({attempt}/{retries}): {exc}", flush=True)
            time.sleep(2)
    raise RuntimeError("Spark servisi Kafka'ya baglanamadi.")


def connect_clickhouse(host, port, database, retries=20):
    for attempt in range(1, retries + 1):
        try:
            client = clickhouse_connect.get_client(host=host, port=port, database=database)
            client.command("SELECT 1")
            print(f"[OK] Spark ClickHouse baglandi: {host}:{port}/{database}", flush=True)
            return client
        except Exception as exc:
            print(f"[WAIT] ClickHouse bekleniyor ({attempt}/{retries}): {exc}", flush=True)
            time.sleep(2)
    raise RuntimeError("Spark servisi ClickHouse'a baglanamadi.")


def main():
    ready = Path("/tmp/stream-ready")
    ready.unlink(missing_ok=True)
    config_path = os.getenv("CONFIG_PATH", "/app/config/config.yaml")
    cfg = load_yaml(config_path)

    kafka_cfg = cfg["kafka"]
    spark_cfg = cfg["spark"]
    ch_tables = cfg.get("clickhouse", {}).get("tables", {})

    kafka_broker = os.getenv("KAFKA_BROKER", kafka_cfg["bootstrap_servers"])
    ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    ch_db = os.getenv("CLICKHOUSE_DB", cfg.get("clickhouse", {}).get("database", "traffic_db"))
    metrics_table = ch_tables.get("intersection_metrics", "intersection_metrics")

    raw_topic = kafka_cfg["topics"]["raw_telemetry"]
    windowed_topic = kafka_cfg["topics"]["windowed_metrics"]
    cmd_topic = kafka_cfg["topics"]["signal_commands"]
    dlq_topic = kafka_cfg["topics"].get("dead_letter_queue", "traffic.dlq")

    app_name = spark_cfg.get("app_name", "AdaptiveTrafficWindowProcessor")
    spark_master = spark_cfg.get("master", "local[2]")
    shuffle_partitions = str(spark_cfg.get("shuffle_partitions", 3))
    sim = cfg["simulation"]
    span = int(spark_cfg["simulation_window_sec"])
    step_length = float(sim["step_length_sec"])
    if span <= 0 or step_length <= 0 or span % step_length or sim["duration_sec"] % span:
        raise ValueError("Pencere tam adımlardan ve koşu tam pencerelerden oluşmalı.")
    samples_per_window = int(span / step_length)
    window_duration = f"{span} seconds"
    # Simülasyon zamanını kullanan ardışık koşuların sanal saatleri örtüşebilir.
    # Watermark yalnızca eski durumu temizler, çıktı için bekleme süresi değildir.
    watermark_delay = f"{int(sim['duration_sec']) + span} seconds"
    trigger_interval = spark_cfg.get("trigger_interval", "3 seconds")
    checkpoint_location = spark_cfg.get("checkpoint_location", "/tmp/spark_checkpoints/traffic_metrics")

    ensure_kafka_topics(kafka_broker, [raw_topic, windowed_topic, cmd_topic, dlq_topic])
    producer = connect_kafka_producer(kafka_broker)
    ch_client = connect_clickhouse(ch_host, ch_port, ch_db)

    jars_dir = "/opt/spark-jars"
    jar_files = ",".join(
        os.path.join(jars_dir, f) for f in os.listdir(jars_dir) if f.endswith(".jar")
    )

    spark = (
        SparkSession.builder.appName(app_name)
        .master(spark_master)
        .config("spark.jars", jar_files)
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Çok alanlı doğrulama koşulunun pencere gruplama anahtarlarına
        # kombinasyonlar halinde yayılması ilk mikro yığını kilitleyebilir.
        .config("spark.sql.constraintPropagation.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    telemetry_schema = StructType([
        StructField("sim_event_time", StringType(), True),
        StructField("run_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("emitted_at_ms", DoubleType(), True),
        StructField("sim_time", DoubleType(), True),
        StructField("scenario", StringType(), True),
        StructField("control_mode", StringType(), True),
        StructField("seed", IntegerType(), True),
        StructField("intersection_id", StringType(), True),
        StructField("tls_id", StringType(), True),
        StructField("active_plan", StringType(), True),
        StructField("queue_length", DoubleType(), True),
        StructField("avg_wait_time", DoubleType(), True),
        StructField("avg_speed", DoubleType(), True),
        StructField("occupancy", DoubleType(), True),
        StructField("throughput", IntegerType(), True),
        StructField("stop_count", IntegerType(), True),
    ])

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_broker)
        .option("subscribe", raw_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "true")
        .load()
    )

    raw_with_parsed = (
        raw_stream.select(
            col("value").cast("string").alias("raw_value"),
            from_json(col("value").cast("string"), telemetry_schema).alias("data"),
        )
        .select("raw_value", "data.*")
        .withColumn("event_ts", to_timestamp(col("event_time")))
        .withColumn("sim_ts", to_timestamp(col("sim_event_time")))
    )

    # SQL NULL değerlerinin iki filtreden de düşmesini engelle.
    speed = col("avg_speed")
    checks = [
        col("event_ts").isNotNull(), col("sim_ts").isNotNull(),
        col("intersection_id").isin(sim["intersections"]),
        trim(col("run_id")) != "", trim(col("active_plan")) != "",
        col("scenario").isin(list(cfg["scenarios"])),
        col("control_mode").isin("fixed", "adaptive"), col("seed") >= 0,
        col("sim_time").between(step_length, sim["duration_sec"]),
        col("occupancy").between(0.0, 1.0),
        col("throughput") >= 0, col("stop_count") >= 0,
        speed.isNull() | ((speed >= 0) & (speed < float("inf"))),
    ]
    for field in ("emitted_at_ms", "queue_length", "avg_wait_time"):
        checks.append((col(field) >= 0) & (col(field) < float("inf")))
    valid_filter = least(*(coalesce(check, lit(False)) for check in checks))

    parsed_df = raw_with_parsed.filter(valid_filter).drop("raw_value")
    dlq_df = raw_with_parsed.filter(~valid_filter).select("raw_value")

    windowed_df = (
        parsed_df.withWatermark("sim_ts", watermark_delay)
        .groupBy(
            window(col("sim_ts"), window_duration),
            col("run_id"),
            col("scenario"),
            col("control_mode"),
            col("seed"),
            col("intersection_id"),
        )
        .agg(
            count("*").alias("sample_count"),
            size(collect_set("sim_time")).alias("unique_steps"),
            spark_min("event_ts").alias("first_utc"),
            spark_max("event_ts").alias("last_utc"),
            max_by("active_plan", "sim_time").alias("active_plan"),
            avg("queue_length").alias("queue_length"),
            avg("avg_wait_time").alias("avg_wait_time"),
            avg("avg_speed").alias("avg_speed"),
            avg("occupancy").alias("occupancy"),
            spark_sum("throughput").alias("throughput"),
            spark_sum("stop_count").alias("stop_count"),
            spark_max("sim_time").alias("sim_time"),
            spark_max("emitted_at_ms").alias("source_emitted_at_ms"),
        )
        .select(
            col("first_utc").alias("window_start"),
            col("last_utc").alias("window_end"),
            col("unique_steps"),
            col("run_id"),
            col("scenario"),
            col("control_mode"),
            col("seed"),
            col("intersection_id"),
            col("sample_count"),
            col("active_plan"),
            col("queue_length"),
            col("avg_wait_time"),
            col("avg_speed"),
            col("occupancy"),
            col("throughput"),
            col("stop_count"),
            col("sim_time"),
            col("source_emitted_at_ms"),
        )
    )

    total_written_rows = 0
    total_dlq_rows = 0

    def write_dlq_batch(batch_df, batch_id):
        nonlocal total_dlq_rows
        invalid_rows = batch_df.collect()
        if not invalid_rows:
            return
        now_iso = datetime.now(timezone.utc).isoformat()
        deliveries = []
        for row in invalid_rows:
            raw_text = row["raw_value"] if row["raw_value"] is not None else ""
            dlq_msg = {
                "source": "spark-processor",
                "reason": "Gecersiz veya eksik alanli telemetri mesaji",
                "raw_payload": raw_text[:2000],
                "event_time": now_iso,
            }
            deliveries.append(producer.send(dlq_topic, value=dlq_msg))
        for delivery in deliveries:
            delivery.get(timeout=5)
        total_dlq_rows += len(invalid_rows)
        print(
            f"[DLQ] Spark Batch={batch_id} | DLQ={len(invalid_rows)} | ToplamDLQ={total_dlq_rows}",
            flush=True,
        )

    def write_batch_outputs(batch_df, batch_id):
        nonlocal total_written_rows
        # update aynı pencereyi birkaç mikro yığında döndürebilir.
        # Tamamlanan pencereyi bir kez yayınla. Eksik pencereye yanıt verilmez.
        rows = []
        for row in batch_df.collect():
            if row["sample_count"] != row["unique_steps"] or row["sample_count"] > samples_per_window:
                raise RuntimeError(f"Yinelenen adım: {row['run_id']} {row['intersection_id']}")
            if row["sample_count"] == samples_per_window:
                rows.append(row)
        rows.sort(key=lambda r: (r["sim_time"], r["intersection_id"]))
        if not rows:
            return

        now_utc = datetime.now(timezone.utc)
        ch_rows = []
        deliveries = []

        for r in rows:
            w_start = r["window_start"].replace(tzinfo=timezone.utc)
            w_end = r["window_end"].replace(tzinfo=timezone.utc)
            speed_val = round(float(r["avg_speed"]), 3) if r["avg_speed"] is not None else 0.0

            metric_msg = {
                "run_id": r["run_id"],
                "active_plan": r["active_plan"],
                "event_time": now_utc.isoformat(),
                "window_start": w_start.isoformat(),
                "window_end": w_end.isoformat(),
                "scenario": r["scenario"],
                "control_mode": r["control_mode"],
                "seed": int(r["seed"]),
                "intersection_id": r["intersection_id"],
                "queue_length": round(float(r["queue_length"] or 0.0), 3),
                "avg_wait_time": round(float(r["avg_wait_time"] or 0.0), 3),
                "avg_speed": speed_val,
                "occupancy": round(float(r["occupancy"] or 0.0), 4),
                "throughput": int(r["throughput"] or 0),
                "stop_count": int(r["stop_count"] or 0),
                "sim_time": float(r["sim_time"] or 0.0),
                "source_emitted_at_ms": float(r["source_emitted_at_ms"] or (time.time() * 1000.0)),
            }

            deliveries.append(producer.send(windowed_topic, value=metric_msg))

            ch_rows.append([
                r["run_id"], r["active_plan"], r["sim_time"], r["sample_count"],
                now_utc,
                w_start,
                w_end,
                metric_msg["scenario"],
                metric_msg["control_mode"],
                metric_msg["seed"],
                metric_msg["intersection_id"],
                metric_msg["queue_length"],
                metric_msg["avg_wait_time"],
                metric_msg["avg_speed"],
                metric_msg["occupancy"],
                metric_msg["throughput"],
                metric_msg["stop_count"],
            ])

        for delivery in deliveries:
            delivery.get(timeout=15)
        ch_client.insert(
            metrics_table,
            ch_rows,
            column_names=[
                "run_id", "active_plan", "sim_time", "sample_count",
                "event_time",
                "window_start",
                "window_end",
                "scenario",
                "control_mode",
                "seed",
                "intersection_id",
                "queue_length",
                "avg_wait_time",
                "avg_speed",
                "occupancy",
                "throughput",
                "stop_count",
            ],
        )
        total_written_rows += len(ch_rows)
        if batch_id % 20 == 0:
            print(
                f"[SPARK] Batch={batch_id} | BuBatch={len(ch_rows)} | ToplamCHSatiri={total_written_rows} | DLQ={total_dlq_rows}",
                flush=True,
            )

    query = (
        windowed_df.writeStream.outputMode("update")
        .foreachBatch(write_batch_outputs)
        .option("checkpointLocation", checkpoint_location)
        .trigger(processingTime=trigger_interval)
        .start()
    )

    dlq_query = (
        dlq_df.writeStream.outputMode("append")
        .foreachBatch(write_dlq_batch)
        .option("checkpointLocation", f"{checkpoint_location}_dlq")
        .trigger(processingTime=trigger_interval)
        .start()
    )

    # start() asenkron çalışır. İlk Kafka ofseti alınmadan üreticiyi başlatma.
    while query.isActive and dlq_query.isActive and (query.lastProgress is None or dlq_query.lastProgress is None):
        time.sleep(0.25)
    if not query.isActive or not dlq_query.isActive:
        spark.streams.awaitAnyTermination()
        raise RuntimeError("Spark ilk pencere öncesinde durdu.")
    ready.touch()
    print(
        f"[OK] Spark Structured Streaming pencere analizi baslatildi (update mode, "
        f"window={window_duration}, watermark={watermark_delay}, trigger={trigger_interval}, dlq={dlq_topic}).",
        flush=True,
    )
    try:
        spark.streams.awaitAnyTermination()
    finally:
        ready.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
