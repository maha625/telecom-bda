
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

# Optimisation du pool de connexions SQLAlchemy
SQLALCHEMY_ENGINE_OPTIONS = {
    "pool_size": 15,
    "max_overflow": 25,
    "pool_timeout": 60,
    "pool_recycle": 1800,
    "pool_pre_ping": True,
}
