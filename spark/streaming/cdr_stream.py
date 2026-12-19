import logging

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

from streaming_config import (
    KAFKA_BOOTSTRAP_SERVERS, INPUT_TOPIC, ALERT_TOPIC,
    CELL_CALLS_PER_MINUTE_THRESHOLD, FAILED_RATE_THRESHOLD,
    DATA_MB_PER_HOUR_THRESHOLD, LATENCY_THRESHOLD_MS,
    CELL_WINDOW, CELL_SLIDE, FAILURE_WINDOW, FAILURE_SLIDE,
    DATA_WINDOW, DATA_SLIDE, WATERMARK_DELAY,
    PROCESSING_TRIGGER, CHECKPOINT_ROOT
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("telecom-streaming")


CDR_SCHEMA = StructType([
    StructField("call_id", StringType(), True),
    StructField("caller_msisdn", StringType(), True),
    StructField("callee_msisdn", StringType(), True),
    StructField("call_start", StringType(), True),
    StructField("duration_sec", IntegerType(), True),
    StructField("cell_id", StringType(), True),
    StructField("zone", StringType(), True),
    StructField("call_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("data_mb", DoubleType(), True),
    StructField("latency_ms", IntegerType(), True),
])


def read_cdr_stream(spark):
    """Lit cdr-events, décode le JSON et prépare le temps événementiel."""
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        kafka_df
        .select(F.from_json(F.col("value").cast("string"), CDR_SCHEMA).alias("cdr"))
        .select("cdr.*")
        .withColumn("event_time", F.to_timestamp("call_start"))
        .withColumn("zone", F.coalesce(F.col("zone"), F.lit("INCONNUE")))
        .withColumn("data_mb", F.coalesce(F.col("data_mb"), F.lit(0.0)))
        .withColumn("latency_ms", F.coalesce(F.col("latency_ms"), F.lit(0)))
        .filter(F.col("call_id").isNotNull())
        .filter(F.col("event_time").isNotNull())
        .withWatermark("event_time", WATERMARK_DELAY)
    )
    return parsed


def publish_to_kafka(batch_df, batch_id, alert_type):
    """Publie un micro-lot d'alertes JSON dans network-alerts."""
    if batch_df.rdd.isEmpty():
        return

    output = (
        batch_df
        .withColumn("alert_type", F.lit(alert_type))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("published_at", F.current_timestamp())
        .select(F.to_json(F.struct("*")).alias("value"))
    )

    (
        output.write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", ALERT_TOPIC)
        .save()
    )
    logger.info("Batch %s publié : %s", batch_id, alert_type)


def start_cell_overload_query(cdr):
    """Plus de 500 appels par cellule dans une fenêtre d'une minute."""
    metrics = (
        cdr.groupBy(
            F.window("event_time", CELL_WINDOW, CELL_SLIDE),
            F.col("cell_id")
        )
        .agg(F.count("*").alias("call_count"))
        .filter(F.col("call_count") > CELL_CALLS_PER_MINUTE_THRESHOLD)
        .select(
            F.col("cell_id"),
            F.col("window.start").cast("string").alias("window_start"),
            F.col("window.end").cast("string").alias("window_end"),
            F.col("call_count").alias("observed_value"),
            F.lit(CELL_CALLS_PER_MINUTE_THRESHOLD).alias("threshold"),
            F.lit("Surcharge de cellule : nombre d'appels supérieur au seuil.")
             .alias("message")
        )
    )

    return (
        metrics.writeStream
        .outputMode("update")
        .foreachBatch(
            lambda df, bid: publish_to_kafka(df, bid, "CELL_OVERLOAD")
        )
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/cell_overload")
        .trigger(processingTime=PROCESSING_TRIGGER)
        .start()
    )


def start_failure_rate_query(cdr):
    """Taux d'appels FAILED supérieur à 15 % sur cinq minutes."""
    metrics = (
        cdr.groupBy(
            F.window("event_time", FAILURE_WINDOW, FAILURE_SLIDE),
            F.col("cell_id")
        )
        .agg(
            F.count("*").alias("total_calls"),
            F.sum(
                F.when(F.upper(F.col("status")) == "FAILED", 1).otherwise(0)
            ).alias("failed_calls")
        )
        .withColumn(
            "failure_rate",
            F.col("failed_calls") / F.col("total_calls")
        )
        .filter(F.col("failure_rate") > FAILED_RATE_THRESHOLD)
        .select(
            "cell_id",
            F.col("window.start").cast("string").alias("window_start"),
            F.col("window.end").cast("string").alias("window_end"),
            F.col("total_calls"),
            F.col("failed_calls"),
            F.col("failure_rate").alias("observed_value"),
            F.lit(FAILED_RATE_THRESHOLD).alias("threshold"),
            F.lit("Taux d'échec supérieur à 15 % sur cinq minutes.")
             .alias("message")
        )
    )

    return (
        metrics.writeStream
        .outputMode("update")
        .foreachBatch(
            lambda df, bid: publish_to_kafka(df, bid, "HIGH_FAILURE_RATE")
        )
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/failure_rate")
        .trigger(processingTime=PROCESSING_TRIGGER)
        .start()
    )


def start_data_spike_query(cdr):
    """Plus de 1 TB de données dans une zone sur une heure."""
    data_events = cdr.filter(F.upper(F.col("call_type")) == "DATA")

    metrics = (
        data_events.groupBy(
            F.window("event_time", DATA_WINDOW, DATA_SLIDE),
            F.col("zone")
        )
        .agg(F.sum("data_mb").alias("total_data_mb"))
        .filter(F.col("total_data_mb") > DATA_MB_PER_HOUR_THRESHOLD)
        .select(
            "zone",
            F.col("window.start").cast("string").alias("window_start"),
            F.col("window.end").cast("string").alias("window_end"),
            F.col("total_data_mb").alias("observed_value"),
            F.lit(DATA_MB_PER_HOUR_THRESHOLD).alias("threshold"),
            F.lit("Pic de consommation DATA supérieur à 1 TB/heure.")
             .alias("message")
        )
    )

    return (
        metrics.writeStream
        .outputMode("update")
        .foreachBatch(
            lambda df, bid: publish_to_kafka(df, bid, "DATA_SPIKE")
        )
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/data_spike")
        .trigger(processingTime=PROCESSING_TRIGGER)
        .start()
    )


def start_latency_query(cdr):
    """Alerte immédiate pour TIMEOUT ou latence supérieure au seuil."""
    alerts = (
        cdr.filter(
            (F.upper(F.col("status")) == "TIMEOUT")
            | (F.col("latency_ms") > LATENCY_THRESHOLD_MS)
        )
        .select(
            "call_id", "cell_id", "zone", "status", "latency_ms",
            F.lit(LATENCY_THRESHOLD_MS).alias("threshold"),
            F.lit("Timeout ou latence réseau élevée.").alias("message")
        )
    )

    return (
        alerts.writeStream
        .outputMode("append")
        .foreachBatch(
            lambda df, bid: publish_to_kafka(df, bid, "LATENCY_OR_TIMEOUT")
        )
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/latency")
        .trigger(processingTime=PROCESSING_TRIGGER)
        .start()
    )


def main():
    spark = (
        SparkSession.builder
        .appName("TelecomBDA-RealTime-Network-Anomaly-Detection")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    cdr = read_cdr_stream(spark)

    queries = [
        start_cell_overload_query(cdr),
        start_failure_rate_query(cdr),
        start_data_spike_query(cdr),
        start_latency_query(cdr),
    ]

    logger.info("Pipeline streaming démarré : %s requêtes actives.", len(queries))
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
