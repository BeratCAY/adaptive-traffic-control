import json
import os
import urllib.request
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    date_format,
    from_json,
    min as spark_min,
    struct,
    to_json,
    to_timestamp,
    window,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "traffic-raw")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "traffic-metrics")
CH_URL = os.getenv("CLICKHOUSE_URL", "http://clickhouse:8123")
WINDOW_DUR = os.getenv("WINDOW_DURATION", "5 seconds")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "10 seconds")
TRIGGER_INT = os.getenv("TRIGGER_INTERVAL", "1 second")

INSERT_URL = f"{CH_URL}/?query=INSERT%20INTO%20traffic_db.window_metrics%20FORMAT%20JSONEachRow"

schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("sim_step", IntegerType(), True),
    StructField("scenario", StringType(), True),
    StructField("algorithm", StringType(), True),
    StructField("tls_id", StringType(), True),
    StructField("queue_length", DoubleType(), True),
    StructField("wait_time", DoubleType(), True),
    StructField("mean_speed", DoubleType(), True),
    StructField("occupancy", DoubleType(), True),
    StructField("sent_epoch_ms", DoubleType(), True),
])


def write_to_clickhouse(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return

    lines = []
    for r in rows:
        q_val = float(r["avg_queue"] or 0.0)
        if q_val < 3.0:
            plan_lbl = "Plan_A (Dusuk)"
        elif q_val < 8.0:
            plan_lbl = "Plan_B (Orta)"
        else:
            plan_lbl = "Plan_C (Yuksek)"

        record = {
            "window_start": r["window_start"],
            "window_end": r["window_end"],
            "scenario": r["scenario"],
            "algorithm": r["algorithm"],
            "tls_id": r["tls_id"],
            "avg_queue": round(q_val, 2),
            "avg_wait_time": round(float(r["avg_wait_time"] or 0.0), 2),
            "avg_speed": round(float(r["avg_speed"] or 0.0), 2),
            "avg_occupancy": round(float(r["avg_occupancy"] or 0.0), 2),
            "selected_plan": plan_lbl,
            "latency_ms": 0.0,
            "record_count": int(r["record_count"] or 0),
        }
        lines.append(json.dumps(record))

    payload = ("\n".join(lines) + "\n").encode("utf-8")
    req = urllib.request.Request(INSERT_URL, data=payload, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
    except Exception as exc:
        print(f"[Batch {batch_id}] ClickHouse yazma hatası: {exc}")


if __name__ == "__main__":
    spark = (
        SparkSession.builder.appName("AdaptiveTrafficStreaming")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", RAW_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_df = (
        raw_df.select(from_json(col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_ts", to_timestamp(col("event_time")))
    )

    agg_df = (
        parsed_df.withWatermark("event_ts", WATERMARK_DELAY)
        .groupBy(
            window(col("event_ts"), WINDOW_DUR),
            col("scenario"),
            col("algorithm"),
            col("tls_id"),
        )
        .agg(
            avg("queue_length").alias("avg_queue"),
            avg("wait_time").alias("avg_wait_time"),
            avg("mean_speed").alias("avg_speed"),
            avg("occupancy").alias("avg_occupancy"),
            spark_min("sent_epoch_ms").alias("oldest_sent_ms"),
            count("*").alias("record_count"),
        )
        .select(
            date_format(col("window.start"), "yyyy-MM-dd HH:mm:ss").alias("window_start"),
            date_format(col("window.end"), "yyyy-MM-dd HH:mm:ss").alias("window_end"),
            col("scenario"),
            col("algorithm"),
            col("tls_id"),
            col("avg_queue"),
            col("avg_wait_time"),
            col("avg_speed"),
            col("avg_occupancy"),
            col("oldest_sent_ms"),
            col("record_count"),
        )
    )

    ch_query = (
        agg_df.writeStream.outputMode("update")
        .trigger(processingTime=TRIGGER_INT)
        .foreachBatch(write_to_clickhouse)
        .start()
    )

    kafka_query = (
        agg_df.select(col("tls_id").alias("key"), to_json(struct("*")).alias("value"))
        .writeStream.format("kafka")
        .outputMode("update")
        .trigger(processingTime=TRIGGER_INT)
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", METRICS_TOPIC)
        .option("checkpointLocation", "/tmp/spark_checkpoints/traffic_metrics_v2")
        .start()
    )

    spark.streams.awaitAnyTermination()
