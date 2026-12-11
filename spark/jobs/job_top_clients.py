"""Job batch 3 : top clients (par revenu).

Entrée  : /data/raw/cdr
Sortie  : /data/processed/top_clients (table Hive top_clients), partitionné par period_end
"""
from pyspark.sql import DataFrame, Window, functions as F

from common import (PROCESSED, base_parser, get_spark, read_cdr, timed,
                    revenue_expr, write_parquet)


def compute_top_clients(cdr: DataFrame, top_n: int = 100) -> DataFrame:
    """Classement des top_n clients émetteurs par revenu généré."""
    df = cdr.withColumn("revenue", revenue_expr())

    per_client = df.groupBy("caller_msisdn").agg(
        F.count("*").alias("nb_calls"),
        F.sum(F.when(F.col("call_type") == "SMS", 1).otherwise(0)).alias("nb_sms"),
        F.sum("duration_sec").alias("total_duration_sec"),
        F.round(F.sum("data_mb"), 2).alias("total_data_mb"),
        F.sum(F.when(F.col("status") != "SUCCESS", 1).otherwise(0)).alias("nb_failed"),
        F.round(F.sum("revenue"), 2).alias("revenue_mad"),
    )

    # orderBy + limit : Spark utilise un TakeOrderedAndProject (top-N partiel par
    # partition puis fusion), sans trier les millions de clients.
    top = per_client.orderBy(F.desc("revenue_mad"), "caller_msisdn").limit(top_n)

    # Le classement ne porte plus que sur top_n lignes : fenêtre globale sans risque.
    ranked = top.withColumn("rank", F.row_number().over(
        Window.orderBy(F.desc("revenue_mad"), "caller_msisdn")))

    period = cdr.agg(F.min(F.to_date("call_start")).alias("period_start"),
                     F.max(F.to_date("call_start")).alias("period_end"))
    return (ranked.crossJoin(F.broadcast(period))   # 1 seule ligne : broadcast
                  .withColumn("period_end", F.date_format("period_end", "yyyy-MM-dd"))
                  .withColumn("period_start", F.date_format("period_start", "yyyy-MM-dd"))
                  .select("rank", F.col("caller_msisdn").alias("msisdn"), "nb_calls",
                          "nb_sms", "total_duration_sec", "total_data_mb", "nb_failed",
                          "revenue_mad", "period_start", "period_end"))


def main(argv=None):
    p = base_parser("Top clients")
    p.add_argument("--top-n", type=int, default=100)
    args = p.parse_args(argv)
    spark = get_spark("job_top_clients", args.master)
    with timed("job_top_clients"):
        cdr = read_cdr(spark, args.input, args.date,
                       ["call_start", "caller_msisdn", "duration_sec",
                        "call_type", "status", "data_mb"])
        out = compute_top_clients(cdr, args.top_n)
        write_parquet(out, args.output or f"{PROCESSED}/top_clients",
                      ["period_end"], num_files=1)
    spark.stop()


if __name__ == "__main__":
    main()
