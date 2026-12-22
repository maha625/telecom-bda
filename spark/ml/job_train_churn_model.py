"""Job ML 2 : entraînement, comparaison (CV 5-fold stratifiée) et sauvegarde du modèle.

Entrée  : /data/ml/churn_dataset
Sorties : /data/models/churn_model_v1        (PipelineModel du meilleur modèle)
          /data/ml/churn_model_metrics       (table Hive churn_model_metrics, mode append)
          <report-dir>/metrics_report.{json,md}   (rapport de métriques)
Usage   : spark-submit job_train_churn_model.py [--quick]
"""
import argparse
import uuid
from datetime import datetime

import churn_config as cfg
from churn_training import (METRICS_SCHEMA, build_report, metrics_rows,
                            train_churn_models, write_report_files)
from common import get_spark, timed


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Entraîne et compare les modèles de churn")
    p.add_argument("--input", default=cfg.DATASET_PATH, help="Dataset client (Parquet).")
    p.add_argument("--model-path", default=cfg.MODEL_PATH, help="Destination du meilleur modèle.")
    p.add_argument("--metrics-path", default=cfg.METRICS_PATH, help="Table des métriques.")
    p.add_argument("--report-dir", default=cfg.DEFAULT_REPORT_DIR,
                   help="Dossier du rapport de métriques (écrit s'il est accessible).")
    p.add_argument("--folds", type=int, default=cfg.NUM_FOLDS, help="Nombre de folds.")
    p.add_argument("--test-fraction", type=float, default=cfg.TEST_FRACTION)
    p.add_argument("--seed", type=int, default=cfg.SEED)
    p.add_argument("--parallelism", type=int, default=2,
                   help="Modèles de la grille entraînés en parallèle.")
    p.add_argument("--quick", action="store_true", help="Grilles réduites (démonstration).")
    p.add_argument("--master", help="Master Spark (tests locaux).")
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    spark = get_spark("job_train_churn_model", args.master)
    with timed("job_train_churn_model"):
        df = spark.read.parquet(args.input)
        outcome = train_churn_models(df, args.folds, args.test_fraction, args.seed,
                                     args.quick, args.parallelism)
        run_id = datetime.now().strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6]
        trained_at = datetime.now().replace(microsecond=0)

        outcome["best_model"].write().overwrite().save(args.model_path)
        (spark.createDataFrame(metrics_rows(outcome, run_id, trained_at), METRICS_SCHEMA)
              .coalesce(1).write.mode("append").parquet(args.metrics_path))

        report = build_report(outcome, run_id, trained_at, args.model_path, args.input,
                              args.folds, args.quick)
        write_report_files(report, args.report_dir)

        best = outcome["best"]
        t = best["test"]
        print(f"[ML] Meilleur modèle : {best['model_name']} (AUC CV {best['cv_auc_roc']:.4f})")
        print(f"[ML] Test : AUC={t['auc_roc']:.4f} précision={t['precision']:.4f} "
              f"rappel={t['recall']:.4f} -> critères {'OK' if best['criteria']['all'] else 'NON ATTEINTS'}")
        print(f"[ML] Modèle sauvegardé dans {args.model_path}")
    spark.stop()


if __name__ == "__main__":
    main()
