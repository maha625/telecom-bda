"""Configuration centralisée du module Machine Learning (Sprint 3 - Personne 2).

Prédiction du churn des clients TelecomMa avec Spark MLlib.
"""
import os
import sys

# Les jobs ML réutilisent les utilitaires communs du Sprint 2 (get_spark, timed...).
# En local : spark/ml/../jobs ; dans le conteneur : /opt/ml/../jobs = /opt/jobs.
_JOBS_DIR = os.path.normpath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
if _JOBS_DIR not in sys.path:
    sys.path.append(_JOBS_DIR)

HDFS = "hdfs://namenode:9000"

# --- Chemins HDFS --------------------------------------------------------
DATASET_PATH = f"{HDFS}/data/ml/churn_dataset"            # table Hive churn_dataset
MODEL_PATH = f"{HDFS}/data/models/churn_model_v1"         # exigence du cahier des charges
METRICS_PATH = f"{HDFS}/data/ml/churn_model_metrics"      # table Hive churn_model_metrics
PREDICTIONS_PATH = f"{HDFS}/data/processed/churn_predictions_ml"  # table Hive churn_ml_predictions

# Dossier des rapports vu depuis le conteneur spark-master (monté sur ./docs/ml)
DEFAULT_REPORT_DIR = "/opt/reports"

# --- Schéma du dataset client -------------------------------------------
LABEL_COL = "churn"                       # 1 = client parti, 0 = client conservé
CONTRACT_TYPES = ["PREPAID", "POSTPAID", "BUSINESS"]
NUMERIC_COLS = ["monthly_calls", "monthly_data_mb", "nb_complaints", "tenure_months"]
CATEGORICAL_COLS = ["contract_type"]

# --- Entraînement --------------------------------------------------------
SEED = 42
NUM_FOLDS = 5          # validation croisée stratifiée 5-fold
TEST_FRACTION = 0.2
FOLD_COL = "fold"
DEFAULT_ROWS = 50_000

# Critères de performance du cahier des charges
MIN_AUC_ROC = 0.80
MIN_PRECISION = 0.75
MIN_RECALL = 0.70

# --- Scoring -------------------------------------------------------------
CHURN_THRESHOLD = 0.5      # score >= seuil  -> churn_flag = 1
RISK_HIGH = 0.7            # mêmes seuils que le scoring par règles du Sprint 2
RISK_MEDIUM = 0.4
