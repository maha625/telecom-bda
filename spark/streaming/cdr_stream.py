
import logging
import os

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    LongType,
)

from streaming_config import (
    INPUT_TOPIC,
    ALERT_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    LATENCY_THRESHOLD_MS,
    CHECKPOINT_ROOT,
    PROCESSING_TRIGGER,
    WATERMARK_DELAY,
)

# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

# ============================================================
# SCHEMA CDR
# ============================================================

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
    StructField("sent_at_ms", LongType(), True),
])


# ============================================================
# SPARK SESSION
# ============================================================


def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("Telecom-CDR-Streaming")

        # Connecteur Kafka compatible avec Spark 4.3.0
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
        )

        .config(
            "spark.sql.streaming.schemaInference",
            "false"
        )
        .config(
            "spark.sql.shuffle.partitions",
            "4"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    logger.info("Spark session créée.")

    return spark

# ============================================================
# LECTURE DU STREAM KAFKA
# ============================================================

def read_cdr_stream(spark):

    logger.info("Connexion au topic Kafka : %s", INPUT_TOPIC)

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    cdr_stream = (
        raw_stream
        .select(
            F.from_json(
                F.col("value").cast("string"),
                CDR_SCHEMA
            ).alias("cdr")
        )
        .select("cdr.*")
        .withColumn(
            "event_time",
            F.to_timestamp("call_start")
        )
        .withColumn(
            "zone",
            F.coalesce(F.col("zone"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "data_mb",
            F.coalesce(F.col("data_mb"), F.lit(0.0))
        )
        .withColumn(
            "latency_ms",
            F.coalesce(F.col("latency_ms"), F.lit(0))
        )
        .filter(
            F.col("call_id").isNotNull()
            & F.col("event_time").isNotNull()
        )
        .withWatermark(
            "event_time",
            WATERMARK_DELAY
        )
    )

    logger.info("Lecture du stream CDR configurée.")

    return cdr_stream


# ============================================================
# PUBLICATION DES ALERTES DANS KAFKA
# ============================================================

def publish_to_kafka(
    batch_df: DataFrame,
    batch_id: int,
    alert_type: str
):

    if batch_df.isEmpty():
        logger.info(
            "Batch %s vide pour %s.",
            batch_id,
            alert_type
        )
        return

    logger.info(
        "Publication du batch %s : %s",
        batch_id,
        alert_type
    )

    enriched_df = (
        batch_df
        .withColumn(
            "alert_type",
            F.lit(alert_type)
        )
        .withColumn(
            "batch_id",
            F.lit(batch_id)
        )
        .withColumn(
            "published_at",
            F.current_timestamp()
        )
        .withColumn(
            "published_at_ms",
            (
                F.unix_millis(F.col("published_at"))
            ).cast("long")
        )
    )
    if alert_type == "LATENCY_OR_TIMEOUT":

        logger.info(
            "Fichier Spark exécuté : %s",
            os.path.abspath(__file__)
        )

        logger.info(
            "Schéma des alertes de latence : %s",
            enriched_df.schema.simpleString()
        )

        enriched_df.select(
            "call_id",
            "sent_at_ms"
        ).show(5, truncate=False)
    kafka_df = enriched_df.select(
        F.col("call_id").cast("string").alias("key"),
        F.to_json(
            F.struct(*[
                F.col(c)
                for c in enriched_df.columns
            ])
        ).alias("value")
    )

    (
        kafka_df.write
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("topic", ALERT_TOPIC)
        .save()
    )

    logger.info(
        "Batch %s publié avec succès.",
        batch_id
    )


# ============================================================
# FONCTION GENERIQUE FOREACH BATCH
# ============================================================

def create_batch_writer(alert_type):

    def writer(batch_df, batch_id):

        publish_to_kafka(
            batch_df,
            batch_id,
            alert_type
        )

    return writer


# ============================================================
# 1. DETECTION SURCHARGE DES CELLULES
# ============================================================

def start_cell_overload_query(cdr):

    logger.info("Démarrage détection surcharge cellules.")

    overload_df = (
        cdr
        .groupBy(
            F.window("event_time", "1 minute"),
            F.col("cell_id")
        )
        .agg(
            F.count("*").alias("total_calls")
        )
        .filter(
            F.col("total_calls") > 100
        )
        .select(
            F.lit(None).cast("string").alias("call_id"),
            F.col("cell_id"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("total_calls"),
            F.lit("Surcharge de cellule détectée").alias("message")
        )
    )

    return (
        overload_df.writeStream
        .outputMode("update")
        .foreachBatch(
            create_batch_writer("CELL_OVERLOAD")
        )
        .option(
            "checkpointLocation",
            os.path.join(CHECKPOINT_ROOT, "overload")
        )
        .trigger(
            processingTime=PROCESSING_TRIGGER
        )
        .start()
    )


# ============================================================
# 2. DETECTION TAUX D'ECHEC
# ============================================================

def start_failure_rate_query(cdr):

    logger.info("Démarrage détection taux d'échec.")

    failure_df = (
        cdr
        .groupBy(
            F.window("event_time", "1 minute"),
            F.col("cell_id")
        )
        .agg(
            F.count("*").alias("total_calls"),
            F.sum(
                F.when(
                    F.upper(F.col("status")).isin(
                        "FAILED",
                        "FAILURE",
                        "DROPPED"
                    ),
                    1
                ).otherwise(0)
            ).alias("failed_calls")
        )
        .withColumn(
            "failure_rate",
            F.when(
                F.col("total_calls") > 0,
                F.col("failed_calls") / F.col("total_calls")
            ).otherwise(0.0)
        )
        .filter(
            F.col("failure_rate") > 0.10
        )
        .select(
            F.lit(None).cast("string").alias("call_id"),
            F.col("cell_id"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("total_calls"),
            F.col("failed_calls"),
            F.col("failure_rate").alias("observed_value"),
            F.lit(0.10).alias("threshold"),
            F.lit("Taux d'échec élevé détecté").alias("message")
        )
    )

    return (
        failure_df.writeStream
        .outputMode("update")
        .foreachBatch(
            create_batch_writer("HIGH_FAILURE_RATE")
        )
        .option(
            "checkpointLocation",
            os.path.join(CHECKPOINT_ROOT, "failure")
        )
        .trigger(
            processingTime=PROCESSING_TRIGGER
        )
        .start()
    )


# ============================================================
# 3. DETECTION PIC DE CONSOMMATION DATA
# ============================================================

def start_data_spike_query(cdr):

    logger.info("Démarrage détection pic de données.")

    data_df = (
        cdr
        .groupBy(
            F.window("event_time", "1 minute"),
            F.col("cell_id")
        )
        .agg(
            F.sum("data_mb").alias("total_data_mb")
        )
        .filter(
            F.col("total_data_mb") > 1000
        )
        .select(
            F.lit(None).cast("string").alias("call_id"),
            F.col("cell_id"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("total_data_mb").alias("observed_value"),
            F.lit(1000.0).alias("threshold"),
            F.lit("Pic de consommation de données").alias("message")
        )
    )

    return (
        data_df.writeStream
        .outputMode("update")
        .foreachBatch(
            create_batch_writer("DATA_SPIKE")
        )
        .option(
            "checkpointLocation",
            os.path.join(CHECKPOINT_ROOT, "data_spike")
        )
        .trigger(
            processingTime=PROCESSING_TRIGGER
        )
        .start()
    )


# ============================================================
# 4. DETECTION LATENCE ELEVEE ET TIMEOUT
# ============================================================

def start_latency_query(cdr):

    logger.info("Démarrage détection latence et timeout.")

    latency_df = (
        cdr
        .filter(
            (
                F.upper(F.col("status")) == "TIMEOUT"
            )
            |
            (
                F.col("latency_ms") > LATENCY_THRESHOLD_MS
            )
        )
        .select(
            "call_id",
            "cell_id",
            "zone",
            "status",
            "latency_ms",
            "sent_at_ms",
            F.lit(
                LATENCY_THRESHOLD_MS
            ).alias("threshold"),
            F.lit(
                "Latence élevée ou timeout détecté"
            ).alias("message")
        )
        .filter(
            F.col("sent_at_ms").isNotNull()
        )
    )

    return (
        latency_df.writeStream
        .outputMode("append")
        .foreachBatch(
            create_batch_writer("LATENCY_OR_TIMEOUT")
        )
        .option(
            "checkpointLocation",
            os.path.join(CHECKPOINT_ROOT, "latency")
        )
        .trigger(
            processingTime=PROCESSING_TRIGGER
        )
        .start()
    )


# ============================================================
# MAIN
# ============================================================

def main():

    logger.info("======================================")
    logger.info("DEMARRAGE PIPELINE TELECOM STREAMING")
    logger.info("======================================")

    spark = create_spark_session()

    cdr = read_cdr_stream(spark)

    queries = [
        start_cell_overload_query(cdr),
        start_failure_rate_query(cdr),
        start_data_spike_query(cdr),
        start_latency_query(cdr)
    ]

    logger.info(
        "%s requêtes de streaming démarrées.",
        len(queries)
    )

    try:
        spark.streams.awaitAnyTermination()

    except KeyboardInterrupt:
        logger.info("Arrêt demandé par l'utilisateur.")

    finally:
        for query in queries:
            if query.isActive:
                query.stop()

        spark.stop()

        logger.info("Pipeline arrêté.")


if __name__ == "__main__":
    main()
