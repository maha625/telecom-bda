"""Job batch 5 : profil client et scoring de churn (baseline à base de règles).

Entrée  : /data/raw/cdr
Sorties : /data/processed/client_profile      (table Hive client_profile)
          /data/processed/churn_predictions  (table Hive churn_predictions)

Ce scoring par règles est la référence (baseline) du Sprint 2. Le modèle
Spark MLlib du Sprint 3 viendra alimenter la même table churn_predictions.
"""
from pyspark import StorageLevel
from pyspark.sql import DataFrame, functions as F

from common import (PROCESSED, base_parser, get_spark, read_cdr, timed,
                    revenue_expr, write_parquet)

MODEL_VERSION = "rules_v1"
# Pondérations du score (somme = 1)
W_INACTIVITE, W_ECHECS, W_BAISSE, W_FAIBLE_USAGE = 0.40, 0.25, 0.20, 0.15


def build_client_profile(cdr: DataFrame, ref_date) -> DataFrame:
    """Profil par client émetteur. ref_date : date de référence (str 'YYYY-MM-DD')."""
    ref = F.to_date(F.lit(ref_date))
    df = (cdr.withColumn("call_date", F.to_date("call_start"))
             .withColumn("revenue", revenue_expr()))

    last_7 = F.col("call_date") > F.date_sub(ref, 7)
    prev_7 = (F.col("call_date") <= F.date_sub(ref, 7)) & (F.col("call_date") > F.date_sub(ref, 14))

    p = df.groupBy("caller_msisdn").agg(
        F.count("*").alias("nb_calls"),
        F.sum(F.when(F.col("call_type") == "VOICE", 1).otherwise(0)).alias("nb_voice"),
        F.sum(F.when(F.col("call_type") == "SMS", 1).otherwise(0)).alias("nb_sms"),
        F.sum(F.when(F.col("call_type") == "DATA", 1).otherwise(0)).alias("nb_data"),
        F.sum("duration_sec").alias("total_duration_sec"),
        F.round(F.sum("data_mb"), 2).alias("total_data_mb"),
        F.sum(F.when(F.col("status") != "SUCCESS", 1).otherwise(0)).alias("nb_failed"),
        F.countDistinct("call_date").alias("active_days"),
        F.min("call_date").alias("first_seen"),
        F.max("call_date").alias("last_seen"),
        F.sum(F.when(last_7, 1).otherwise(0)).alias("calls_last_7d"),
        F.sum(F.when(prev_7, 1).otherwise(0)).alias("calls_prev_7d"),
        F.round(F.sum("revenue"), 2).alias("revenue_mad"),
    )
    return (p.withColumnRenamed("caller_msisdn", "msisdn")
             .withColumn("failure_rate", F.round(F.col("nb_failed") / F.col("nb_calls"), 4))
             .withColumn("days_since_last_activity", F.datediff(ref, F.col("last_seen")))
             .withColumn("tenure_days", F.datediff(ref, F.col("first_seen"))))


def score_churn(profile: DataFrame, ref_date) -> DataFrame:
    """Score de churn dans [0, 1] et niveau de risque (LOW / MEDIUM / HIGH)."""
    inactivite = F.least(F.col("days_since_last_activity") / 30.0, F.lit(1.0))
    echecs = F.least(F.col("failure_rate") / 0.30, F.lit(1.0))
    baisse = F.when(F.col("calls_prev_7d") > 0,
                    F.greatest((F.col("calls_prev_7d") - F.col("calls_last_7d")) / F.col("calls_prev_7d"),
                               F.lit(0.0))).otherwise(F.lit(0.0))
    faible_usage = F.lit(1.0) - F.least(F.col("nb_calls") / 10.0, F.lit(1.0))

    score = (W_INACTIVITE * inactivite + W_ECHECS * echecs
             + W_BAISSE * baisse + W_FAIBLE_USAGE * faible_usage)

    return (profile.withColumn("churn_score", F.round(score, 4))
        .withColumn("risk_level", F.when(F.col("churn_score") >= 0.7, "HIGH")
                                   .when(F.col("churn_score") >= 0.4, "MEDIUM")
                                   .otherwise("LOW"))
        .withColumn("churn_flag", (F.col("churn_score") >= 0.5).cast("int"))
        .withColumn("model_version", F.lit(MODEL_VERSION))
        .withColumn("scored_date", F.lit(str(ref_date)))
        .select("msisdn", "churn_score", "risk_level", "churn_flag",
                "model_version", "scored_date"))


def main(argv=None):
    p = base_parser("Profil client et scoring churn")
    p.add_argument("--output-scores", help="Sortie des scores (défaut : /data/processed/churn_predictions)")
    args = p.parse_args(argv)
    spark = get_spark("job_churn_scoring", args.master)
    with timed("job_churn_scoring"):
        cdr = read_cdr(spark, args.input, args.date,
                       ["call_start", "caller_msisdn", "duration_sec",
                        "call_type", "status", "data_mb"])
        # La date de référence est la dernière date présente dans les données.
        ref_date = cdr.agg(F.max(F.to_date("call_start"))).first()[0]
        if ref_date is None:
            print("Aucun CDR à traiter.")
            spark.stop()
            return
        ref_date = ref_date.strftime("%Y-%m-%d")

        profile = build_client_profile(cdr, ref_date)
        # Le profil sert aux DEUX sorties (profil + scores) : on le met en cache
        # pour ne pas relire ni ré-agréger les CDR une seconde fois.
        profile.persist(StorageLevel.MEMORY_AND_DISK)

        write_parquet(profile, args.output or f"{PROCESSED}/client_profile", num_files=8)
        write_parquet(score_churn(profile, ref_date),
                      args.output_scores or f"{PROCESSED}/churn_predictions",
                      ["scored_date"], num_files=8)
        profile.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
