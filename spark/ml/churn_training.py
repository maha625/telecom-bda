"""Entraînement, comparaison et évaluation des modèles de churn (Spark MLlib).

- découpage train/test stratifié exact ;
- validation croisée 5-fold STRATIFIÉE : MLlib ne propose pas de CV stratifiée native,
  on affecte donc à chaque ligne un numéro de fold calculé classe par classe
  (colonne `fold`, utilisée via `CrossValidator(foldCol=...)`) ;
- comparaison de 4 classifieurs sur l'AUC-ROC moyen de validation croisée ;
- évaluation du meilleur modèle sur le jeu de test (jamais utilisé pour choisir).
"""
import json
import os
import time
from collections import OrderedDict
from datetime import datetime

from pyspark.ml.classification import (DecisionTreeClassifier, GBTClassifier,
                                       LogisticRegression, RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import (BooleanType, DoubleType, LongType, StringType,
                               StructField, StructType, TimestampType)

import churn_config as cfg
from churn_features import build_pipeline, feature_names

SHORT_NAMES = {"LogisticRegression": "lr", "DecisionTree": "dt",
               "RandomForest": "rf", "GBT": "gbt"}


# ---------------------------------------------------------------- préparation
def prepare_labeled(df: DataFrame) -> DataFrame:
    """Ajoute la colonne `label` (double) attendue par MLlib ; écarte les lignes sans étiquette."""
    return (df.filter(F.col(cfg.LABEL_COL).isNotNull())
              .withColumn("label", F.col(cfg.LABEL_COL).cast("double")))


def stratified_split(df: DataFrame, test_fraction: float = cfg.TEST_FRACTION,
                     seed: int = cfg.SEED):
    """Découpage train/test exact par classe (même proportion de churn dans les deux)."""
    if not 0.0 < test_fraction < 1.0:
        raise ValueError("test_fraction doit être dans ]0, 1[")
    w = Window.partitionBy("label").orderBy(F.rand(seed))
    ranked = df.withColumn("_pr", F.percent_rank().over(w)).cache()
    test = ranked.filter(F.col("_pr") < test_fraction).drop("_pr")
    train = ranked.filter(F.col("_pr") >= test_fraction).drop("_pr")
    return train, test


def add_stratified_folds(df: DataFrame, num_folds: int = cfg.NUM_FOLDS,
                         seed: int = cfg.SEED, fold_col: str = cfg.FOLD_COL) -> DataFrame:
    """Affecte un fold (0..k-1) à chaque ligne, classe par classe, en tourniquet.

    Chaque fold contient ainsi (à une ligne près) la même proportion de chaque classe.
    """
    if num_folds < 2:
        raise ValueError("num_folds doit être >= 2")
    w = Window.partitionBy("label").orderBy(F.rand(seed))
    return df.withColumn(fold_col, ((F.row_number().over(w) - 1) % num_folds).cast("int"))


# ------------------------------------------------------------------ candidats
def candidate_models(quick: bool = False, seed: int = cfg.SEED) -> "OrderedDict":
    """Classifieurs à comparer : nom -> (pipeline complet, grille d'hyperparamètres).

    quick=True réduit chaque grille à un seul point (tests, démonstration rapide).
    """
    out = OrderedDict()

    lr = LogisticRegression(maxIter=50)
    grid = ParamGridBuilder()
    grid = (grid.addGrid(lr.regParam, [0.01]) if quick else
            grid.addGrid(lr.regParam, [0.001, 0.01, 0.1]).addGrid(lr.elasticNetParam, [0.0, 0.5]))
    out["LogisticRegression"] = (build_pipeline(lr), grid.build())

    dt = DecisionTreeClassifier(seed=seed)
    grid = ParamGridBuilder().addGrid(dt.maxDepth, [5] if quick else [4, 6, 8])
    out["DecisionTree"] = (build_pipeline(dt), grid.build())

    rf = RandomForestClassifier(seed=seed)
    grid = ParamGridBuilder()
    grid = (grid.addGrid(rf.numTrees, [20]).addGrid(rf.maxDepth, [5]) if quick else
            grid.addGrid(rf.numTrees, [30, 60]).addGrid(rf.maxDepth, [6, 8]))
    out["RandomForest"] = (build_pipeline(rf), grid.build())

    gbt = GBTClassifier(seed=seed)
    grid = ParamGridBuilder()
    grid = (grid.addGrid(gbt.maxIter, [15]).addGrid(gbt.maxDepth, [3]) if quick else
            grid.addGrid(gbt.maxIter, [30]).addGrid(gbt.maxDepth, [3, 5]))
    out["GBT"] = (build_pipeline(gbt), grid.build())
    return out


# ------------------------------------------------------------------- métriques
def auc_evaluator() -> BinaryClassificationEvaluator:
    """AUC-ROC calculée sur la colonne `probability`.

    Piège MLlib : pour DecisionTree, `rawPrediction` contient les effectifs bruts de la
    feuille (non normalisés), ce qui fausse le classement des scores (AUC < 0,5 observée).
    La probabilité est monotone avec le score brut pour LR/GBT et correcte pour les arbres.
    """
    return BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="probability",
                                         metricName="areaUnderROC")


def confusion_metrics(tp: int, fp: int, fn: int, tn: int, auc: float) -> dict:
    """Métriques de la classe positive (churn = 1) à partir de la matrice de confusion."""
    total = tp + fp + fn + tn
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
    return {"auc_roc": float(auc),
            "accuracy": (tp + tn) / total if total else 0.0,
            "precision": precision, "recall": recall, "f1": f1,
            "tp": int(tp), "fp": int(fp), "fn": int(fn), "tn": int(tn)}


def evaluate_predictions(pred: DataFrame) -> dict:
    """Calcule AUC-ROC, précision, rappel, F1 et accuracy d'un DataFrame de prédictions."""
    auc = auc_evaluator().evaluate(pred)
    counts = {(r["label"], r["prediction"]): r["count"]
              for r in pred.groupBy("label", "prediction").count().collect()}
    return confusion_metrics(tp=counts.get((1.0, 1.0), 0), fp=counts.get((0.0, 1.0), 0),
                             fn=counts.get((1.0, 0.0), 0), tn=counts.get((0.0, 0.0), 0),
                             auc=auc)


def check_criteria(metrics: dict) -> dict:
    """Compare les métriques de test aux critères du cahier des charges."""
    checks = {"auc_roc": metrics["auc_roc"] >= cfg.MIN_AUC_ROC,
              "precision": metrics["precision"] >= cfg.MIN_PRECISION,
              "recall": metrics["recall"] >= cfg.MIN_RECALL}
    checks["all"] = all(checks.values())
    return checks


def select_best(results: list) -> dict:
    """Meilleur modèle = plus fort AUC-ROC moyen en validation croisée (jamais sur le test)."""
    if not results:
        raise ValueError("aucun modèle à comparer")
    return max(results, key=lambda r: r["cv_auc_roc"])


# ----------------------------------------------------------------- entraînement
def _best_params(cv_model) -> dict:
    scores = cv_model.avgMetrics
    idx = max(range(len(scores)), key=scores.__getitem__)
    return {p.name: v for p, v in cv_model.getEstimatorParamMaps()[idx].items()}


def extract_feature_importance(model, names: list, top: int = 10) -> list:
    """Importance (arbres) ou coefficients (régression logistique), triés par poids absolu."""
    last = model.stages[-1]
    if hasattr(last, "featureImportances"):
        values = [float(v) for v in last.featureImportances.toArray()]
        kind = "importance"
    else:
        values = [float(v) for v in last.coefficients.toArray()]
        kind = "coefficient"
    pairs = sorted(zip(names, values), key=lambda p: abs(p[1]), reverse=True)[:top]
    return [{"feature": n, "value": round(v, 4), "type": kind} for n, v in pairs]


def train_churn_models(df: DataFrame, num_folds: int = cfg.NUM_FOLDS,
                       test_fraction: float = cfg.TEST_FRACTION, seed: int = cfg.SEED,
                       quick: bool = False, parallelism: int = 2) -> dict:
    """Compare les 4 classifieurs et retourne un dictionnaire de résultats.

    Clés : results (liste, un dict par modèle), best (dict), best_model (PipelineModel),
    feature_importance, train_rows, test_rows, churn_rate_train, models (nom -> PipelineModel).
    """
    labeled = prepare_labeled(df)
    train, test = stratified_split(labeled, test_fraction, seed)
    train = add_stratified_folds(train, num_folds, seed).cache()
    test = test.cache()

    train_rows, test_rows = train.count(), test.count()
    n_pos = train.filter("label = 1.0").count()
    if n_pos == 0 or n_pos == train_rows:
        raise ValueError("Le jeu d'entraînement ne contient qu'une seule classe.")
    if min(n_pos, train_rows - n_pos) < num_folds:
        raise ValueError("Pas assez d'exemples d'une classe pour la validation croisée.")

    cv_evaluator = auc_evaluator()

    results, models = [], {}
    for name, (pipeline, grid) in candidate_models(quick, seed).items():
        start = time.time()
        cv = CrossValidator(estimator=pipeline, estimatorParamMaps=grid,
                            evaluator=cv_evaluator, numFolds=num_folds,
                            foldCol=cfg.FOLD_COL, parallelism=parallelism, seed=seed)
        cv_model = cv.fit(train)
        best_model = cv_model.bestModel
        metrics = evaluate_predictions(best_model.transform(test))
        results.append({"model_name": name,
                        "cv_auc_roc": float(max(cv_model.avgMetrics)),
                        "best_params": _best_params(cv_model),
                        "grid_size": len(grid),
                        "train_seconds": round(time.time() - start, 1),
                        "test": metrics,
                        "criteria": check_criteria(metrics)})
        models[name] = best_model

    best = select_best(results)
    best_model = models[best["model_name"]]
    names = feature_names(best_model.transform(test.limit(10)))
    train.unpersist()
    test.unpersist()
    return {"results": results, "best": best, "best_model": best_model, "models": models,
            "feature_importance": extract_feature_importance(best_model, names),
            "train_rows": train_rows, "test_rows": test_rows,
            "churn_rate_train": n_pos / train_rows}


# ----------------------------------------------------------- table des métriques
METRICS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("trained_at", TimestampType(), False),
    StructField("model_name", StringType(), False),
    StructField("is_best", BooleanType(), False),
    StructField("cv_auc_roc", DoubleType(), True),
    StructField("test_auc_roc", DoubleType(), True),
    StructField("test_accuracy", DoubleType(), True),
    StructField("test_precision", DoubleType(), True),
    StructField("test_recall", DoubleType(), True),
    StructField("test_f1", DoubleType(), True),
    StructField("tp", LongType(), True),
    StructField("fp", LongType(), True),
    StructField("fn", LongType(), True),
    StructField("tn", LongType(), True),
    StructField("meets_criteria", BooleanType(), False),
    StructField("best_params", StringType(), True),
    StructField("train_rows", LongType(), True),
    StructField("test_rows", LongType(), True),
    StructField("train_seconds", DoubleType(), True),
])


def metrics_rows(outcome: dict, run_id: str, trained_at: datetime) -> list:
    """Une ligne par modèle comparé (table Hive churn_model_metrics)."""
    rows = []
    for r in outcome["results"]:
        t = r["test"]
        rows.append((run_id, trained_at, r["model_name"],
                     r["model_name"] == outcome["best"]["model_name"],
                     r["cv_auc_roc"], t["auc_roc"], t["accuracy"], t["precision"],
                     t["recall"], t["f1"], t["tp"], t["fp"], t["fn"], t["tn"],
                     r["criteria"]["all"],
                     json.dumps(r["best_params"], sort_keys=True, default=str),
                     outcome["train_rows"], outcome["test_rows"], r["train_seconds"]))
    return rows


# ------------------------------------------------------------------- rapports
def build_report(outcome: dict, run_id: str, trained_at: datetime, model_path: str,
                 dataset_path: str, num_folds: int, quick: bool) -> dict:
    best = outcome["best"]
    return {
        "run_id": run_id,
        "trained_at": trained_at.strftime("%Y-%m-%d %H:%M:%S"),
        "dataset_path": dataset_path,
        "model_path": model_path,
        "num_folds": num_folds,
        "quick_mode": quick,
        "train_rows": outcome["train_rows"],
        "test_rows": outcome["test_rows"],
        "churn_rate_train": round(outcome["churn_rate_train"], 4),
        "thresholds": {"auc_roc": cfg.MIN_AUC_ROC, "precision": cfg.MIN_PRECISION,
                       "recall": cfg.MIN_RECALL},
        "best_model": best["model_name"],
        "best_meets_criteria": best["criteria"]["all"],
        "models": outcome["results"],
        "feature_importance": outcome["feature_importance"],
    }


def render_markdown(report: dict) -> str:
    """Rapport de métriques lisible (français), généré à chaque entraînement."""
    th = report["thresholds"]
    ok = lambda b: "OK" if b else "NON"
    lines = [
        "# Rapport de métriques — modèle de churn",
        "",
        f"- Exécution : `{report['run_id']}` ({report['trained_at']})",
        f"- Données : `{report['dataset_path']}` — {report['train_rows']} lignes d'entraînement, "
        f"{report['test_rows']} lignes de test, taux de churn {report['churn_rate_train']:.1%}",
        f"- Validation croisée stratifiée {report['num_folds']}-fold"
        + (" (mode rapide : grilles réduites)" if report["quick_mode"] else ""),
        f"- Modèle retenu : **{report['best_model']}** (meilleur AUC-ROC en validation croisée), "
        f"sauvegardé dans `{report['model_path']}`",
        "",
        "## Comparaison des modèles",
        "",
        "| Modèle | AUC CV | AUC test | Précision | Rappel | F1 | Accuracy | Critères | Hyperparamètres |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for m in report["models"]:
        t = m["test"]
        flag = " ⭐" if m["model_name"] == report["best_model"] else ""
        params = ", ".join(f"{k}={v}" for k, v in sorted(m["best_params"].items()))
        lines.append(f"| {m['model_name']}{flag} | {m['cv_auc_roc']:.4f} | {t['auc_roc']:.4f} | "
                     f"{t['precision']:.4f} | {t['recall']:.4f} | {t['f1']:.4f} | "
                     f"{t['accuracy']:.4f} | {ok(m['criteria']['all'])} | {params} |")
    best = next(m for m in report["models"] if m["model_name"] == report["best_model"])
    t, c = best["test"], best["criteria"]
    lines += [
        "",
        "## Critères du cahier des charges (modèle retenu, jeu de test)",
        "",
        "| Critère | Seuil | Mesuré | Résultat |",
        "|---|---|---|---|",
        f"| AUC-ROC | ≥ {th['auc_roc']:.2f} | {t['auc_roc']:.4f} | {ok(c['auc_roc'])} |",
        f"| Précision | ≥ {th['precision']:.0%} | {t['precision']:.2%} | {ok(c['precision'])} |",
        f"| Rappel | ≥ {th['recall']:.0%} | {t['recall']:.2%} | {ok(c['recall'])} |",
        "",
        "## Matrice de confusion (jeu de test, seuil 0,5)",
        "",
        "| | Prédit conservé | Prédit parti |",
        "|---|---|---|",
        f"| Réel conservé | {t['tn']} | {t['fp']} |",
        f"| Réel parti | {t['fn']} | {t['tp']} |",
        "",
        "## Variables les plus influentes",
        "",
        "| Variable | Poids | Nature |",
        "|---|---|---|",
    ]
    for f in report["feature_importance"]:
        lines.append(f"| {f['feature']} | {f['value']} | {f['type']} |")
    lines += [
        "",
        "> Les données d'entraînement sont synthétiques (voir `docs/sprint-3-ml.md`) : "
        "ces métriques valident la chaîne MLlib, pas la performance sur des clients réels.",
        "",
    ]
    return "\n".join(lines)


def write_report_files(report: dict, directory: str) -> list:
    """Écrit metrics_report.json et metrics_report.md. Ne lève jamais d'exception :
    le dossier peut être absent ou en lecture seule dans le conteneur Spark."""
    written = []
    try:
        os.makedirs(directory, exist_ok=True)
        json_path = os.path.join(directory, "metrics_report.json")
        md_path = os.path.join(directory, "metrics_report.md")
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False, default=str)
        with open(md_path, "w", encoding="utf-8") as f:
            f.write(render_markdown(report))
        written = [json_path, md_path]
    except OSError as exc:
        print(f"[WARN] Rapport non écrit dans {directory} : {exc}")
    return written
