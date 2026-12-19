import json
import os
import time
from datetime import datetime, timezone

import clickhouse_connect
import yaml
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, max as spark_max, sum as spark_sum, to_timestamp, window
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


def load_yaml(path):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def connect_kafka_producer(bootstrap_servers, retries=20):
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
            )
            print(f"[OK] Spark Kafka Producer baglandi: {bootstrap_servers}")
            return producer
        except Exception as exc:
            print(f"[WAIT] Kafka bekleniyor ({attempt}/{retries}): {exc}")
            time.sleep(2)
    raise RuntimeError("Spark servisi Kafka'ya baglanamadi.")


def connect_clickhouse(host, port, database, retries=20):
    for attempt in range(1, retries + 1):
        try:
            client = clickhouse_connect.get_client(host=host, port=port, database=database)
            client.command("SELECT 1")
            print(f"[OK] Spark ClickHouse baglandi: {host}:{port}/{database}")
            return client
        except Exception as exc:
            print(f"[WAIT] ClickHouse bekleniyor ({attempt}/{retries}): {exc}")
            time.sleep(2)
    raise RuntimeError("Spark servisi ClickHouse'a baglanamadi.")


def main():
    cfg = load_yaml("/app/config/config.yaml")

    kafka_broker = os.getenv("KAFKA_BROKER", cfg["kafka"]["bootstrap_servers"])
    ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    ch_db = os.getenv("CLICKHOUSE_DB", "traffic_db")

    raw_topic = cfg["kafka"]["topics"]["raw_telemetry"]
    windowed_topic = cfg["kafka"]["topics"]["windowed_metrics"]
    window_duration = cfg["spark"]["window_duration"]
    slide_duration = cfg["spark"]["slide_duration"]
    watermark_delay = cfg["spark"]["watermark_delay"]

    producer = connect_kafka_producer(kafka_broker)
    ch_client = connect_clickhouse(ch_host, ch_port, ch_db)

    jars_dir = "/opt/spark-jars"
    jar_files = ",".join(
        os.path.join(jars_dir, f) for f in os.listdir(jars_dir) if f.endswith(".jar")
    )

    spark = (
        SparkSession.builder.appName("AdaptiveTrafficWindowProcessor")
        .master("local[2]")
        .config("spark.jars", jar_files)
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    telemetry_schema = StructType([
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
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        raw_stream.select(from_json(col("value").cast("string"), telemetry_schema).alias("data"))
        .select("data.*")
        .withColumn("event_ts", to_timestamp(col("event_time")))
        .filter(col("event_ts").isNotNull())
    )

    windowed_df = (
        parsed_df.withWatermark("event_ts", watermark_delay)
        .groupBy(
            window(col("event_ts"), window_duration, slide_duration),
            col("scenario"),
            col("control_mode"),
            col("seed"),
            col("intersection_id"),
        )
        .agg(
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
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("scenario"),
            col("control_mode"),
            col("seed"),
            col("intersection_id"),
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

    def write_batch_outputs(batch_df, batch_id):
        rows = batch_df.collect()
        if not rows:
            return

        now_utc = datetime.now(timezone.utc)
        ch_rows = []

        for r in rows:
            w_start = r["window_start"].replace(tzinfo=timezone.utc)
            w_end = r["window_end"].replace(tzinfo=timezone.utc)

            metric_msg = {
                "event_time": now_utc.isoformat(),
                "window_start": w_start.isoformat(),
                "window_end": w_end.isoformat(),
                "scenario": r["scenario"],
                "control_mode": r["control_mode"],
                "seed": int(r["seed"]),
                "intersection_id": r["intersection_id"],
                "queue_length": round(float(r["queue_length"] or 0.0), 3),
                "avg_wait_time": round(float(r["avg_wait_time"] or 0.0), 3),
                "avg_speed": round(float(r["avg_speed"] or 0.0), 3),
                "occupancy": round(float(r["occupancy"] or 0.0), 4),
                "throughput": int(r["throughput"] or 0),
                "stop_count": int(r["stop_count"] or 0),
                "sim_time": float(r["sim_time"] or 0.0),
                "source_emitted_at_ms": float(r["source_emitted_at_ms"] or (time.time() * 1000.0)),
            }

            # 1. Karar servisi icin Kafka metrik topic'ine yayinla
            producer.send(windowed_topic, value=metric_msg)

            # 2. ClickHouse analitik tablosu icin satir hazirla
            ch_rows.append([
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

        producer.flush()
        ch_client.insert(
            "intersection_metrics",
            ch_rows,
            column_names=[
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

    query = (
        windowed_df.writeStream.outputMode("update")
        .foreachBatch(write_batch_outputs)
        .option("checkpointLocation", "/tmp/spark_checkpoints/traffic_metrics")
        .trigger(processingTime="2 seconds")
        .start()
    )

    print("[OK] Spark Structured Streaming pencere analizi baslatildi.")
    query.awaitTermination()


if __name__ == "__main__":
    main()