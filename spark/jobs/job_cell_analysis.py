"""Job batch 4 : performance par cellule radio et par jour.

Entrée  : /data/raw/cdr
Sortie  : /data/processed/cell_performance (table Hive cell_performance)
"""
from pyspark.sql import DataFrame, SparkSession, functions as F

from common import (PROCESSED, SEUIL_SURCHARGE_APPELS_MIN, SEUIL_TAUX_ECHEC,
                    base_parser, get_spark, read_cdr, timed, add_date_partitions,
                    write_parquet)

ZONES = {"MEK": "Meknès"}   # préfixe de cell_id -> zone


def build_cell_dim(spark: SparkSession, cdr: DataFrame) -> DataFrame:
    """Petite table de référence des cellules (cell_id, zone). Quelques centaines de lignes."""
    mapping = spark.createDataFrame(list(ZONES.items()), ["zone_code", "zone_name"])
    cells = (cdr.select("cell_id").distinct()
                .withColumn("zone_code", F.split("cell_id", "_").getItem(1)))
    return cells.join(F.broadcast(mapping), "zone_code", "left") \
                .fillna({"zone_name": "Inconnue"}) \
                .select("cell_id", "zone_code", "zone_name")


def compute_cell_performance(cdr: DataFrame, cell_dim: DataFrame) -> DataFrame:
    """Une ligne par (cellule, jour) : charge max/minute, taux d'échec, data, statut."""
    ok = F.col("status") == "SUCCESS"

    # Étape 1 : agrégation par minute. C'est la SEULE passe sur les CDR bruts ;
    # les totaux journaliers sont déduits de ces sous-totaux (pas de 2e shuffle).
    per_minute = (cdr.withColumn("minute", F.date_trunc("minute", "call_start"))
        .groupBy("cell_id", "minute").agg(
            F.count("*").alias("calls"),
            F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed"),
            F.sum(F.when(F.col("status") == "DROPPED", 1).otherwise(0)).alias("dropped"),
            F.sum("duration_sec").alias("duration"),
            F.sum("data_mb").alias("data_mb"),
        )
        .withColumn("cell_date", F.to_date("minute")))

    # Étape 2 : roll-up par jour (données déjà très réduites).
    daily = per_minute.groupBy("cell_id", "cell_date").agg(
        F.sum("calls").alias("total_calls"),
        F.sum("failed").alias("failed_calls"),
        F.sum("dropped").alias("dropped_calls"),
        F.max("calls").alias("peak_calls_per_min"),
        F.round(F.sum("duration") / F.sum("calls"), 2).alias("avg_duration_sec"),
        F.round(F.sum("data_mb"), 2).alias("total_data_mb"),
    )
    daily = (daily
        .withColumn("failure_rate", F.round(F.col("failed_calls") / F.col("total_calls"), 4))
        .withColumn("drop_rate", F.round(F.col("dropped_calls") / F.col("total_calls"), 4)))

    # Jointure broadcast avec la table de référence des cellules.
    out = daily.join(F.broadcast(cell_dim), "cell_id", "left")
    out = out.withColumn("status", F.when(F.col("peak_calls_per_min") > SEUIL_SURCHARGE_APPELS_MIN, "OVERLOADED")
                                    .when(F.col("failure_rate") > SEUIL_TAUX_ECHEC, "DEGRADED")
                                    .otherwise("OK"))
    out = add_date_partitions(out, "cell_date")
    return out.select("cell_id", "zone_code", "zone_name", "cell_date", "total_calls",
                      "failed_calls", "dropped_calls", "failure_rate", "drop_rate",
                      "peak_calls_per_min", "avg_duration_sec", "total_data_mb",
                      "status", "year", "month", "day")


def main(argv=None):
    args = base_parser("Analyse par cellule").parse_args(argv)
    spark = get_spark("job_cell_analysis", args.master)
    with timed("job_cell_analysis"):
        cdr = read_cdr(spark, args.input, args.date,
                       ["call_start", "cell_id", "duration_sec", "status", "data_mb"])
        out = compute_cell_performance(cdr, build_cell_dim(spark, cdr))
        write_parquet(out, args.output or f"{PROCESSED}/cell_performance",
                      ["year", "month", "day"], num_files=1)
    spark.stop()


if __name__ == "__main__":
    main()
