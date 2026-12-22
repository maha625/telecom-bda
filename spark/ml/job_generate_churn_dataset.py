"""Job ML 1 : génération du dataset client étiqueté (table Hive churn_dataset).

Sortie : /data/ml/churn_dataset (Parquet)
Usage  : spark-submit job_generate_churn_dataset.py [--rows 50000] [--seed 42]
"""
import argparse

import churn_config as cfg
from churn_dataset import generate_churn_dataset
from common import get_spark, timed, write_parquet


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Génère le dataset client pour le churn")
    p.add_argument("--rows", type=int, default=cfg.DEFAULT_ROWS, help="Nombre de clients.")
    p.add_argument("--seed", type=int, default=cfg.SEED, help="Graine (reproductibilité).")
    p.add_argument("--noise", type=float, default=0.5,
                   help="Bruit du score de risque (0,5 : facile ; 1,0 : difficile).")
    p.add_argument("--churn-rate", type=float, default=0.22, help="Taux de churn cible.")
    p.add_argument("--missing-rate", type=float, default=0.03,
                   help="Proportion de valeurs manquantes par colonne.")
    p.add_argument("--output", default=cfg.DATASET_PATH, help="Dossier Parquet de sortie.")
    p.add_argument("--master", help="Master Spark (tests locaux).")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    spark = get_spark("job_generate_churn_dataset", args.master)
    with timed("job_generate_churn_dataset"):
        df = generate_churn_dataset(spark, args.rows, args.seed, args.noise,
                                    args.churn_rate, args.missing_rate)
        write_parquet(df, args.output, num_files=4)
        print(f"[ML] {args.rows} clients écrits dans {args.output}")
    spark.stop()


if __name__ == "__main__":
    main()
