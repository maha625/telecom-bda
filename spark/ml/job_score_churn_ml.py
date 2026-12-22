"""Job ML 3 : scoring des clients avec le modèle MLlib (table Hive churn_ml_predictions).

Entrées : /data/ml/churn_dataset  +  /data/models/churn_model_v1
Sortie  : /data/processed/churn_predictions_ml (partition scored_date)

Le job est idempotent : relancer le scoring d'une même date n'écrase que cette partition.
"""
import argparse
from datetime import date

from pyspark.ml import PipelineModel

import churn_config as cfg
from churn_scoring import model_version, score_customers
from common import get_spark, timed, write_parquet


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Score les clients avec le modèle de churn")
    p.add_argument("--input", default=cfg.DATASET_PATH, help="Clients à scorer (Parquet).")
    p.add_argument("--model-path", default=cfg.MODEL_PATH, help="Modèle MLlib sauvegardé.")
    p.add_argument("--output", default=cfg.PREDICTIONS_PATH, help="Dossier de sortie.")
    p.add_argument("--date", default=date.today().isoformat(),
                   help="Date de scoring YYYY-MM-DD (défaut : aujourd'hui).")
    p.add_argument("--threshold", type=float, default=cfg.CHURN_THRESHOLD,
                   help="Seuil du score pour churn_flag.")
    p.add_argument("--master", help="Master Spark (tests locaux).")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    spark = get_spark("job_score_churn_ml", args.master)
    with timed("job_score_churn_ml"):
        model = PipelineModel.load(args.model_path)
        customers = spark.read.parquet(args.input)
        scores = score_customers(model, customers, args.date, model_version(model),
                                 args.threshold)
        write_parquet(scores, args.output, ["scored_date"], num_files=8)
        print(f"[ML] Scores écrits dans {args.output} (scored_date={args.date})")
    spark.stop()


if __name__ == "__main__":
    main()
