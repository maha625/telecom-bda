"""Scoring batch des clients avec le modèle MLlib sauvegardé dans HDFS."""
from pyspark import SparkContext
from pyspark.sql import Column, DataFrame, functions as F
from pyspark.sql.column import _to_java_column

import churn_config as cfg

_SHORT = {"LogisticRegressionModel": "lr", "DecisionTreeClassificationModel": "dt",
          "RandomForestClassificationModel": "rf", "GBTClassificationModel": "gbt"}


def churn_probability(vector_col: str = "probability") -> Column:
    """Probabilité de la classe 1 (churn) extraite de la colonne vecteur `probability`.

    Appelle directement la fonction JVM `vector_to_array` de MLlib : le module Python
    `pyspark.ml.functions` importe pandas, absent de l'image `apache/spark`.
    """
    sc = SparkContext._active_spark_context
    jcol = sc._jvm.org.apache.spark.ml.functions.vector_to_array(
        _to_java_column(vector_col), "float64")
    return Column(jcol)[1]


def model_version(model) -> str:
    """Identifiant de version, ex. 'mllib_rf_v1' (type du classifieur final du pipeline)."""
    kind = _SHORT.get(type(model.stages[-1]).__name__, "model")
    return f"mllib_{kind}_v1"


def risk_level_expr(score_col: str = "churn_score"):
    """LOW / MEDIUM / HIGH, mêmes seuils que le scoring par règles du Sprint 2."""
    s = F.col(score_col)
    return (F.when(s >= cfg.RISK_HIGH, "HIGH")
             .when(s >= cfg.RISK_MEDIUM, "MEDIUM")
             .otherwise("LOW"))


def score_customers(model, customers: DataFrame, scored_date: str, version: str,
                    threshold: float = cfg.CHURN_THRESHOLD) -> DataFrame:
    """Retourne (msisdn, churn_score, risk_level, churn_flag, model_version, scored_date).

    churn_score = probabilité de la classe « churn » prédite par le modèle.
    Le schéma est identique à celui de la table churn_predictions du Sprint 2.
    """
    pred = model.transform(customers)
    return (pred.select("msisdn",
                        F.round(churn_probability("probability"), 4).alias("churn_score"))
                .withColumn("risk_level", risk_level_expr())
                .withColumn("churn_flag", (F.col("churn_score") >= threshold).cast("int"))
                .withColumn("model_version", F.lit(version))
                .withColumn("scored_date", F.lit(str(scored_date))))