"""Job batch 2 : KPI quotidiens du réseau.

Entrée  : /data/raw/cdr (Parquet partitionné year/month/day)
Sortie  : /data/processed/cdr_daily_kpi (table Hive cdr_daily_kpi)
"""
from pyspark.sql import DataFrame, functions as F

from common import (PROCESSED, base_parser, get_spark, read_cdr, timed,
                    add_date_partitions, revenue_expr, write_parquet)


def _count_if(cond):
    return F.sum(F.when(cond, 1).otherwise(0))


def compute_daily_kpi(cdr: DataFrame) -> DataFrame:
    """Une ligne par jour : volumes, taux d'échec, data, revenu, clients actifs."""
    df = (cdr.withColumn("kpi_date", F.to_date("call_start"))
             .withColumn("revenue", revenue_expr()))

    # Une seule agrégation (un seul shuffle) pour tous les indicateurs.
    kpi = df.groupBy("kpi_date").agg(
        F.count("*").alias("total_calls"),
        _count_if(F.col("call_type") == "VOICE").alias("voice_calls"),
        _count_if(F.col("call_type") == "SMS").alias("sms_count"),
        _count_if(F.col("call_type") == "DATA").alias("data_sessions"),
        _count_if(F.col("status") == "FAILED").alias("failed_calls"),
        _count_if(F.col("status") == "DROPPED").alias("dropped_calls"),
        F.sum("duration_sec").alias("total_duration_sec"),
        F.round(F.avg(F.when(F.col("call_type") == "VOICE", F.col("duration_sec"))), 2)
         .alias("avg_voice_duration_sec"),
        F.round(F.sum("data_mb"), 2).alias("total_data_mb"),
        F.round(F.sum("revenue"), 2).alias("revenue_mad"),
        # approx_count_distinct (HyperLogLog) : bien moins coûteux qu'un distinct exact
        F.approx_count_distinct("caller_msisdn").alias("active_clients"),
    )
    kpi = (kpi
           .withColumn("failure_rate", F.round(F.col("failed_calls") / F.col("total_calls"), 4))
           .withColumn("drop_rate", F.round(F.col("dropped_calls") / F.col("total_calls"), 4)))
    return add_date_partitions(kpi, "kpi_date")


def main(argv=None):
    args = base_parser("KPI quotidiens").parse_args(argv)
    spark = get_spark("job_daily_kpi", args.master)
    with timed("job_daily_kpi"):
        cdr = read_cdr(spark, args.input, args.date,
                       ["call_start", "caller_msisdn", "duration_sec",
                        "call_type", "status", "data_mb"])
        out = compute_daily_kpi(cdr)
        write_parquet(out, args.output or f"{PROCESSED}/cdr_daily_kpi",
                      ["year", "month", "day"], num_files=1)
    spark.stop()


if __name__ == "__main__":
    main()
