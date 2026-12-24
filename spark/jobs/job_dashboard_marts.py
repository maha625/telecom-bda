"""Sprint 4 - Personne 2 : tables d'agrégats (marts) pour les dashboards Commercial et ML.

Superset interroge de petites tables déjà agrégées au lieu de lancer des requêtes
lourdes sur les CDR bruts depuis Hive.

Entrées : /data/raw/cdr, /data/ml/churn_dataset, /data/processed/churn_predictions_ml,
          /data/ml/churn_model_metrics
Sorties : /data/marts/<nom> (tables Hive telecom.mart_*)
"""
import argparse

from pyspark.sql import DataFrame, functions as F

from common import HDFS, RAW_CDR, PROCESSED, get_spark, read_cdr, revenue_expr, timed
from job_cell_analysis import ZONES

MARTS = f"{HDFS}/data/marts"
METRICS = ["cv_auc_roc", "test_auc_roc", "test_precision", "test_recall", "test_f1"]


def revenue_by_zone(cdr: DataFrame) -> DataFrame:
    """Revenu par zone, jour et type de service (la zone vient du préfixe de cell_id)."""
    code = F.split("cell_id", "_").getItem(1)
    zone = F.lit("Inconnue")
    for key, name in ZONES.items():
        zone = F.when(code == key, name).otherwise(zone)
    return (cdr.withColumn("zone_name", zone)
               .withColumn("call_date", F.date_format("call_start", "yyyy-MM-dd"))
               .withColumn("revenue", revenue_expr())
               .groupBy("zone_name", "call_date", "call_type")
               .agg(F.count("*").alias("nb_events"),
                    F.countDistinct("caller_msisdn").alias("nb_clients"),
                    F.round(F.sum("revenue"), 2).alias("revenue_mad")))


def subscriptions(customers: DataFrame) -> DataFrame:
    """Répartition des abonnements (type de contrat) et usage moyen."""
    return (customers
            .groupBy(F.coalesce("contract_type", F.lit("UNKNOWN")).alias("contract_type"))
            .agg(F.count("*").alias("nb_clients"),
                 F.round(F.avg("churn"), 4).alias("churn_rate"),
                 F.round(F.avg("monthly_calls"), 1).alias("avg_monthly_calls"),
                 F.round(F.avg("monthly_data_mb"), 1).alias("avg_monthly_data_mb"),
                 F.round(F.avg("nb_complaints"), 2).alias("avg_complaints")))


def latest_scores(scores: DataFrame) -> DataFrame:
    """Ne conserve que la dernière date de scoring."""
    last = scores.agg(F.max(F.col("scored_date").cast("string")).alias("last_date"))
    return (scores.crossJoin(F.broadcast(last))
                  .filter(F.col("scored_date").cast("string") == F.col("last_date"))
                  .drop("last_date"))


def churn_distribution(scores: DataFrame) -> DataFrame:
    """Histogramme des scores par tranches de 0,1 (un score de 1 va dans la dernière)."""
    idx = F.least(F.floor(F.col("churn_score") * 10), F.lit(9)).cast("int")
    return (scores.withColumn("i", idx)
                  .groupBy("i", "risk_level").agg(F.count("*").alias("nb_clients"))
                  .withColumn("score_bucket",
                              F.format_string("%.1f-%.1f", F.col("i") / 10.0, (F.col("i") + 1) / 10.0))
                  .select("score_bucket", "risk_level", "nb_clients"))


def clients_at_risk(scores: DataFrame, customers: DataFrame, top_n: int = 100) -> DataFrame:
    top = (scores.filter(F.col("risk_level") == "HIGH")
                 .orderBy(F.desc("churn_score"), "msisdn").limit(top_n))
    return (top.join(customers, "msisdn", "left")
               .select("msisdn", "churn_score", "risk_level", "contract_type",
                       "tenure_months", "monthly_calls", "nb_complaints"))


def latest_run(metrics: DataFrame) -> DataFrame:
    last = metrics.agg(F.max("run_id").alias("run_id"))   # run_id commence par la date
    return metrics.join(F.broadcast(last), "run_id")


def model_metrics_long(metrics: DataFrame) -> DataFrame:
    """Une ligne par (modèle, métrique) : format attendu par un histogramme groupé."""
    pairs = ", ".join(f"'{m}', {m}" for m in METRICS)
    return latest_run(metrics).selectExpr(
        "model_name", "is_best", f"stack({len(METRICS)}, {pairs}) as (metric, value)")


def confusion(metrics: DataFrame) -> DataFrame:
    """Matrice de confusion du modèle retenu."""
    return (latest_run(metrics).filter("is_best")
            .selectExpr("stack(4, 'parti', 'parti', tp, 'conserve', 'parti', fp, "
                        "'parti', 'conserve', fn, 'conserve', 'conserve', tn) "
                        "as (reel, predit, nb_clients)"))


def main(argv=None):
    p = argparse.ArgumentParser(description="Marts des dashboards")
    p.add_argument("--input", default=RAW_CDR)
    p.add_argument("--customers", default=f"{HDFS}/data/ml/churn_dataset")
    p.add_argument("--scores", default=f"{PROCESSED}/churn_predictions_ml")
    p.add_argument("--metrics", default=f"{HDFS}/data/ml/churn_model_metrics")
    p.add_argument("--output", default=MARTS)
    p.add_argument("--master")
    args = p.parse_args(argv)
    spark = get_spark("job_dashboard_marts", args.master)
    with timed("job_dashboard_marts"):
        cdr = read_cdr(spark, args.input, columns=[
            "call_start", "caller_msisdn", "duration_sec", "cell_id",
            "call_type", "status", "data_mb"])
        customers = spark.read.parquet(args.customers)
        scores = latest_scores(spark.read.parquet(args.scores))
        metrics = spark.read.parquet(args.metrics)
        marts = {
            "revenue_by_zone": revenue_by_zone(cdr),
            "subscriptions": subscriptions(customers),
            "churn_distribution": churn_distribution(scores),
            "clients_at_risk": clients_at_risk(scores, customers),
            "model_metrics": model_metrics_long(metrics),
            "confusion": confusion(metrics),
        }
        for name, df in marts.items():
            df.coalesce(1).write.mode("overwrite").parquet(f"{args.output}/{name}")
            print(f"[MART] {name} écrit")
    spark.stop()


if __name__ == "__main__":
    main()
