import json
import urllib.request
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    date_format,
    from_json,
    struct,
    to_json,
    to_timestamp,
    window,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = "kafka:29092"
CLICKHOUSE_URL = "http://clickhouse:8123/?query=INSERT%20INTO%20traffic_db.window_metrics%20FORMAT%20JSONEachRow"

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
    StructField("selected_plan", StringType(), True),
    StructField("sent_epoch_ms", DoubleType(), True),
])


def process_batch(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return

    lines = []
    for r in rows:
        record = {
            "window_start": r["window_start"],
            "window_end": r["window_end"],
            "scenario": r["scenario"],
            "algorithm": r["algorithm"],
            "tls_id": r["tls_id"],
            "avg_queue": round(float(r["avg_queue"] or 0.0), 2),
            "avg_wait_time": round(float(r["avg_wait_time"] or 0.0), 2),
            "avg_speed": round(float(r["avg_speed"] or 0.0), 2),
            "avg_occupancy": round(float(r["avg_occupancy"] or 0.0), 2),
            "selected_plan": r["selected_plan"] or "Plan_A",
            "latency_ms": round(float(r["latency_ms"] or 0.0), 2),
            "record_count": int(r["record_count"] or 0),
        }
        lines.append(json.dumps(record))

    payload = ("\n".join(lines) + "\n").encode("utf-8")
    req = urllib.request.Request(CLICKHOUSE_URL, data=payload, method="POST")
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
        .option("subscribe", "traffic-raw")
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_df = (
        raw_df.select(from_json(col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_ts", to_timestamp(col("event_time")))
    )

    agg_df = (
        parsed_df.withWatermark("event_ts", "10 seconds")
        .groupBy(
            window(col("event_ts"), "5 seconds"),
            col("scenario"),
            col("algorithm"),
            col("tls_id"),
            col("selected_plan"),
        )
        .agg(
            avg("queue_length").alias("avg_queue"),
            avg("wait_time").alias("avg_wait_time"),
            avg("mean_speed").alias("avg_speed"),
            avg("occupancy").alias("avg_occupancy"),
            avg("latency_ms").alias("latency_ms") if "latency_ms" in parsed_df.columns else count("*").cast("double").alias("latency_ms"),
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
            col("selected_plan"),
            col("latency_ms"),
            col("record_count"),
        )
    )

    # 1. Çıktı: ClickHouse analitik veritabanına yaz
    ch_query = (
        agg_df.writeStream.outputMode("update")
        .trigger(processingTime="2 seconds")
        .foreachBatch(process_batch)
        .start()
    )

    # 2. Çıktı: Karar servisinin dinlediği Kafka topic'ine yaz
    kafka_query = (
        agg_df.select(col("tls_id").alias("key"), to_json(struct("*")).alias("value"))
        .writeStream.format("kafka")
        .outputMode("update")
        .trigger(processingTime="2 seconds")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", "traffic-metrics")
        .option("checkpointLocation", "/tmp/spark_checkpoints/traffic_metrics")
        .start()
    )

    spark.streams.awaitAnyTermination()
