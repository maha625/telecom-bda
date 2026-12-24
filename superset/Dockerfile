FROM apache/superset:4.1.1
USER root
# Pilotes : Hive (données) et PostgreSQL (métadonnées Superset)
RUN pip install --no-cache-dir "pyhive[hive_pure_sasl]==0.7.0" psycopg2-binary==2.9.9
USER superset
