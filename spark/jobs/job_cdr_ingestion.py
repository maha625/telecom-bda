"""Job streaming : nettoyage des CDR Kafka et écriture Parquet dans HDFS."""
from typing import Optional

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)


CDR_SCHEMA = StructType([
    StructField("call_id", StringType()),
    StructField("caller_msisdn", StringType()),
    StructField("callee_msisdn", StringType()),
    StructField("call_start", StringType()),
    StructField("duration_sec", IntegerType()),
    StructField("cell_id", StringType()),
    StructField("call_type", StringType()),
    StructField("status", StringType()),
    StructField("data_mb", DoubleType()),
])


def transform_cdr(kafka_records: DataFrame) -> DataFrame:
    """Parse, valide et partitionne les enregistrements Kafka."""
    return (kafka_records
        .select(F.from_json(F.col("value").cast("string"), CDR_SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("call_start", F.to_timestamp("call_start"))
        .filter(F.col("caller_msisdn").rlike(r"^0[67][0-9]{8}$"))
        .filter(F.col("duration_sec").between(0, 14400))
        .filter(F.col("data_mb").between(0, 10000))
        .dropna(subset=["caller_msisdn", "call_start"])
        .dropDuplicates(["call_id"])
        .withColumn("year", F.year("call_start"))
        .withColumn("month", F.format_string("%02d", F.month("call_start")))
        .withColumn("day", F.format_string("%02d", F.dayofmonth("call_start"))))


def main(spark: Optional[SparkSession] = None):
    spark = spark or SparkSession.builder.appName("job_cdr_ingestion").getOrCreate()
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", "cdr-events")
           .option("startingOffsets", "earliest")
           .load())

    df = transform_cdr(raw)
    query = (df.writeStream.format("parquet")
             .option("path", "hdfs://namenode:9000/data/raw/cdr")
             .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/cdr_ingestion")
             .partitionBy("year", "month", "day")
             .trigger(availableNow=True)
             .start())
    query.awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()
