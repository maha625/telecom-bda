"""Feature engineering et pipeline Spark MLlib pour la prédiction du churn.

Toutes les étapes de préparation (typage, imputation, variables dérivées, encodage,
normalisation) sont des stages du Pipeline : elles sont ajustées sur le jeu
d'entraînement uniquement (pas de fuite de données) et sauvegardées avec le modèle,
si bien que le scoring applique exactement les mêmes transformations.

Pipeline :
  SQLTransformer (typage + contrat manquant -> UNKNOWN)
  -> Imputer (médiane)            [valeurs numériques manquantes]
  -> SQLTransformer (variables dérivées)
  -> StringIndexer -> OneHotEncoder   [type de contrat]
  -> VectorAssembler -> StandardScaler
  -> classifieur (LogisticRegression / DecisionTree / RandomForest / GBT)
"""
from pyspark.ml import Pipeline
from pyspark.ml.feature import (Imputer, OneHotEncoder, SQLTransformer,
                                StandardScaler, StringIndexer, VectorAssembler)

import churn_config as cfg

# Colonnes numériques castées en double, puis imputées
TYPED_COLS = [f"{c}_n" for c in cfg.NUMERIC_COLS]
IMPUTED_COLS = [f"{c}_i" for c in cfg.NUMERIC_COLS]

# Variables dérivées (créées après imputation, donc jamais nulles)
DERIVED_COLS = ["complaints_per_year", "data_mb_per_call", "log_monthly_data_mb"]

# Variables numériques passées au VectorAssembler (hors encodage du contrat)
NUMERIC_FEATURES = IMPUTED_COLS + DERIVED_COLS

PREP_SQL = """
SELECT *,
       CAST(monthly_calls   AS DOUBLE) AS monthly_calls_n,
       CAST(monthly_data_mb AS DOUBLE) AS monthly_data_mb_n,
       CAST(nb_complaints   AS DOUBLE) AS nb_complaints_n,
       CAST(tenure_months   AS DOUBLE) AS tenure_months_n,
       COALESCE(contract_type, 'UNKNOWN') AS contract_type_f
FROM __THIS__
"""

DERIVE_SQL = """
SELECT *,
       nb_complaints_i * 12.0 / GREATEST(tenure_months_i, 1.0) AS complaints_per_year,
       monthly_data_mb_i / GREATEST(monthly_calls_i, 1.0)      AS data_mb_per_call,
       LN(1.0 + monthly_data_mb_i)                             AS log_monthly_data_mb
FROM __THIS__
"""


def build_preprocessing_stages():
    """Étapes de préparation, du CRM brut jusqu'au vecteur `features` normalisé."""
    return [
        SQLTransformer(statement=PREP_SQL),
        Imputer(strategy="median", inputCols=TYPED_COLS, outputCols=IMPUTED_COLS),
        SQLTransformer(statement=DERIVE_SQL),
        StringIndexer(inputCol="contract_type_f", outputCol="contract_idx",
                      handleInvalid="keep"),
        # StringIndexer(keep) réserve déjà une modalité « __unknown » pour les contrats
        # jamais vus à l'entraînement ; l'encodeur n'a donc pas besoin de « keep ».
        OneHotEncoder(inputCols=["contract_idx"], outputCols=["contract_ohe"],
                      handleInvalid="error", dropLast=False),
        VectorAssembler(inputCols=NUMERIC_FEATURES + ["contract_ohe"],
                        outputCol="features_raw", handleInvalid="keep"),
        StandardScaler(inputCol="features_raw", outputCol="features",
                       withMean=False, withStd=True),
    ]


def build_pipeline(classifier) -> Pipeline:
    """Pipeline complet : préparation + classifieur (labelCol=label, featuresCol=features)."""
    return Pipeline(stages=build_preprocessing_stages() + [classifier])


def feature_names(transformed_df, column: str = "features_raw"):
    """Noms des variables du vecteur, lus dans les métadonnées de la colonne."""
    attrs = transformed_df.schema[column].metadata["ml_attr"]["attrs"]
    flat = [a for group in attrs.values() for a in group]
    return [a["name"] for a in sorted(flat, key=lambda a: a["idx"])]
