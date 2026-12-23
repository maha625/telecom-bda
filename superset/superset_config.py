
import os

# Clé secrète Superset
SECRET_KEY = os.environ.get(
    "SUPERSET_SECRET_KEY",
    "telecom_bda_superset_secret_key_2026"
)

# Base de données PostgreSQL dédiée à Superset
SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://airflow:airflow@postgres:5432/superset"
)

# Paramètres de sécurité
WTF_CSRF_ENABLED = True

# Configuration des limites de requêtes
RATELIMIT_STORAGE_URI = "memory://"
