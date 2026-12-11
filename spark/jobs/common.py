"""Utilitaires communs aux jobs batch PySpark de TelecomBDA (Sprint 2).

Centralise : la session Spark, les chemins HDFS, le tarif TelecomMa,
la lecture des CDR (avec élagage de partitions) et l'écriture Parquet.
"""
import argparse
import time
from contextlib import contextmanager
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame, functions as F

HDFS = "hdfs://namenode:9000"
RAW_CDR = f"{HDFS}/data/raw/cdr"
PROCESSED = f"{HDFS}/data/processed"

# Tarif fictif TelecomMa (MAD), appliqué aux seuls CDR SUCCESS
TARIF_VOIX_MIN = 0.60
TARIF_SMS = 0.25
TARIF_DATA_MB = 0.05

# Seuils métier (cahier des charges)
SEUIL_SURCHARGE_APPELS_MIN = 500   # appels/minute/cellule
SEUIL_TAUX_ECHEC = 0.15            # 15 %

CDR_COLUMNS = ["call_id", "caller_msisdn", "callee_msisdn", "call_start",
               "duration_sec", "cell_id", "call_type", "status", "data_mb"]


def get_spark(app_name: str, master: str = None) -> SparkSession:
    """Session Spark optimisée pour un petit cluster (1 worker, 2 coeurs).

    - shuffle.partitions = 8 : la valeur par défaut (200) crée trop de petites tâches ;
    - AQE : Spark ajuste lui-même les partitions et choisit les jointures ;
    - partitionOverwriteMode=dynamic : une relance n'écrase que les partitions touchées
      (jobs idempotents, indispensable pour Airflow) ;
    - dfs.replication=2 : on n'a que 2 DataNodes.
    """
    builder = (SparkSession.builder.appName(app_name)
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.sql.adaptive.enabled", "true")
               .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
               .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
               .config("spark.hadoop.dfs.replication", "2"))
    if master:
        builder = builder.master(master)
    return builder.getOrCreate()


def base_parser(description: str) -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--date", help="Jour à traiter (YYYY-MM-DD). Par défaut : toutes les données.")
    p.add_argument("--input", default=RAW_CDR, help="Dossier Parquet des CDR bruts.")
    p.add_argument("--output", help="Dossier de sortie (par défaut : /data/processed/<table>).")
    p.add_argument("--master", help="Master Spark (utile pour les tests en local).")
    return p


def read_cdr(spark: SparkSession, path: str = RAW_CDR, date: str = None,
             columns=None) -> DataFrame:
    """Lit les CDR Parquet.

    Optimisations : sélection de colonnes (Parquet est colonnaire, on ne lit que
    ce qui sert) et filtre sur les colonnes de partition year/month/day, ce qui
    évite de lire les autres jours (partition pruning).
    """
    df = spark.read.parquet(path)
    if date:
        d = datetime.strptime(date, "%Y-%m-%d")
        df = df.filter((F.col("year").cast("int") == d.year)
                       & (F.col("month").cast("int") == d.month)
                       & (F.col("day").cast("int") == d.day))
    return df.select(*(columns or CDR_COLUMNS))


def add_date_partitions(df: DataFrame, date_col: str) -> DataFrame:
    """Ajoute year / month / day (même format que /data/raw/cdr)."""
    return (df.withColumn("year", F.year(date_col))
              .withColumn("month", F.format_string("%02d", F.month(date_col)))
              .withColumn("day", F.format_string("%02d", F.dayofmonth(date_col))))


def revenue_expr():
    """Revenu en MAD d'un CDR : seuls les CDR SUCCESS sont facturés."""
    return (F.when(F.col("status") != "SUCCESS", F.lit(0.0))
             .when(F.col("call_type") == "VOICE", F.col("duration_sec") / 60.0 * TARIF_VOIX_MIN)
             .when(F.col("call_type") == "SMS", F.lit(TARIF_SMS))
             .when(F.col("call_type") == "DATA", F.col("data_mb") * TARIF_DATA_MB)
             .otherwise(F.lit(0.0)))


def write_parquet(df: DataFrame, path: str, partition_by=None, num_files: int = None):
    """Écrit en Parquet (mode overwrite dynamique).

    num_files : coalesce avant écriture pour éviter des centaines de petits
    fichiers dans HDFS (les sorties agrégées sont petites).
    """
    if num_files:
        df = df.coalesce(num_files)
    writer = df.write.mode("overwrite").format("parquet")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


@contextmanager
def timed(name: str):
    """Affiche la durée d'un bloc (suivi de l'objectif 1 M CDR < 5 min)."""
    start = time.time()
    yield
    print(f"[TIMER] {name} : {time.time() - start:.1f} s")
