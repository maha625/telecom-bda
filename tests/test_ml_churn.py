"""Tests du module ML de prédiction du churn (Sprint 3 - Spark MLlib)."""
import json
import sys
from collections import OrderedDict
from datetime import datetime
from pathlib import Path
from types import ModuleType
from unittest.mock import Mock

import pytest
from pyspark.ml import PipelineModel
from pyspark.ml.classification import DecisionTreeClassifier, LogisticRegression
from pyspark.ml.tuning import ParamGridBuilder
from pyspark.sql import functions as F

import churn_config as cfg
import churn_features
import churn_scoring
import churn_training
import job_generate_churn_dataset
import job_score_churn_ml
import job_train_churn_model
from churn_dataset import generate_churn_dataset

ROOT = Path(__file__).resolve().parents[1]


class _SessionProxy:
    """Partage la session Spark des tests : les jobs appellent spark.stop() à la fin."""

    def __init__(self, session):
        self._session = session
        self.stopped = False

    def __getattr__(self, name):
        return getattr(self._session, name)

    def stop(self):
        self.stopped = True


@pytest.fixture(scope="module", autouse=True)
def small_shuffles(spark):
    """Peu de partitions de shuffle : les jeux de test sont minuscules."""
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    yield
    spark.conf.set("spark.sql.shuffle.partitions", "8")


@pytest.fixture(scope="module")
def dataset(spark):
    return generate_churn_dataset(spark, rows=1200, seed=7).cache()


# ------------------------------------------------------------ métriques (Python pur)
def test_confusion_metrics_computes_positive_class_scores():
    m = churn_training.confusion_metrics(tp=30, fp=10, fn=20, tn=140, auc=0.9)
    assert m["precision"] == pytest.approx(0.75)
    assert m["recall"] == pytest.approx(0.6)
    assert m["f1"] == pytest.approx(2 * 0.75 * 0.6 / (0.75 + 0.6))
    assert m["accuracy"] == pytest.approx(170 / 200)
    assert m["auc_roc"] == 0.9


def test_confusion_metrics_handles_empty_predictions():
    m = churn_training.confusion_metrics(0, 0, 0, 10, auc=0.5)
    assert (m["precision"], m["recall"], m["f1"]) == (0.0, 0.0, 0.0)
    assert churn_training.confusion_metrics(0, 0, 0, 0, 0.5)["accuracy"] == 0.0


def test_check_criteria_applies_cahier_des_charges_thresholds():
    ok = {"auc_roc": 0.80, "precision": 0.75, "recall": 0.70}
    assert churn_training.check_criteria(ok)["all"]
    low_recall = dict(ok, recall=0.69)
    checks = churn_training.check_criteria(low_recall)
    assert checks == {"auc_roc": True, "precision": True, "recall": False, "all": False}


def test_select_best_uses_cv_auc_not_test_metrics():
    results = [{"model_name": "A", "cv_auc_roc": 0.90, "test": {"auc_roc": 0.99}},
               {"model_name": "B", "cv_auc_roc": 0.93, "test": {"auc_roc": 0.50}}]
    assert churn_training.select_best(results)["model_name"] == "B"
    with pytest.raises(ValueError):
        churn_training.select_best([])


# --------------------------------------------------------------------- dataset
def test_dataset_schema_size_and_unique_msisdn(dataset):
    assert dataset.columns == ["msisdn", "contract_type", "tenure_months", "monthly_calls",
                               "monthly_data_mb", "nb_complaints", "churn"]
    assert dataset.count() == 1200
    assert dataset.select("msisdn").distinct().count() == 1200
    assert dataset.filter(~F.col("msisdn").rlike(r"^0[67]\d{8}$")).count() == 0


def test_dataset_hits_target_churn_rate_and_injects_missing_values(dataset):
    rate = dataset.agg(F.avg("churn")).first()[0]
    assert rate == pytest.approx(0.22, abs=0.02)
    assert dataset.filter(F.col("monthly_calls").isNull()).count() > 0
    assert dataset.filter(F.col("contract_type").isNull()).count() > 0
    assert dataset.filter(F.col("churn").isNull()).count() == 0


def test_dataset_is_reproducible_with_same_seed(spark, dataset):
    again = generate_churn_dataset(spark, rows=1200, seed=7)
    key = lambda d: d.agg(F.sum(F.hash("msisdn", "monthly_calls", "nb_complaints", "churn"))).first()[0]
    assert key(dataset) == key(again)


def test_dataset_without_missing_values_when_rate_is_zero(spark):
    df = generate_churn_dataset(spark, rows=300, missing_rate=0.0)
    assert df.filter(F.col("monthly_data_mb").isNull() | F.col("contract_type").isNull()).count() == 0


@pytest.mark.parametrize("kwargs", [{"rows": 0}, {"churn_rate": 0.0},
                                    {"churn_rate": 1.0}, {"missing_rate": 1.0}])
def test_dataset_rejects_invalid_parameters(spark, kwargs):
    with pytest.raises(ValueError):
        generate_churn_dataset(spark, **kwargs)


# --------------------------------------------------------------------- features
def test_pipeline_imputes_missing_values_and_encodes_contract(spark):
    rows = [("a", "PREPAID", 12, 50, 800.0, 1, 0), ("b", "POSTPAID", 40, 90, 2000.0, 0, 0),
            ("c", None, None, None, None, None, 1), ("d", "BUSINESS", 60, 200, 9000.0, 0, 1)]
    df = spark.createDataFrame(
        rows, "msisdn string, contract_type string, tenure_months int, monthly_calls int,"
              " monthly_data_mb double, nb_complaints int, churn int")
    model = churn_features.build_pipeline(LogisticRegression()).fit(
        churn_training.prepare_labeled(df))
    out = model.transform(churn_training.prepare_labeled(df))
    row = out.filter("msisdn = 'c'").first()
    assert row["contract_type_f"] == "UNKNOWN"
    assert row["monthly_calls_i"] is not None          # imputée par la médiane
    # 3 contrats + UNKNOWN + la modalité « __unknown » réservée par le StringIndexer
    assert row["features"].size == len(churn_features.NUMERIC_FEATURES) + 5
    names = churn_features.feature_names(out)
    assert len(names) == row["features"].size
    assert "contract_ohe_PREPAID" in names and "complaints_per_year" in names

    unseen = spark.createDataFrame(
        [("z", "FAMILY", 10, 40, 500.0, 0, 0)], df.schema)    # contrat absent de l'entraînement
    assert model.transform(churn_training.prepare_labeled(unseen)).count() == 1


def test_derived_features_are_computed_from_imputed_columns(spark, dataset):
    model = churn_features.build_pipeline(LogisticRegression()).fit(
        churn_training.prepare_labeled(dataset))
    out = model.transform(dataset.limit(50)).collect()
    for r in out:
        assert r["complaints_per_year"] == pytest.approx(
            r["nb_complaints_i"] * 12 / max(r["tenure_months_i"], 1.0))
        assert r["log_monthly_data_mb"] >= 0


# ------------------------------------------------------- découpage et validation
def test_stratified_split_keeps_class_balance(dataset):
    train, test = churn_training.stratified_split(churn_training.prepare_labeled(dataset), 0.25, 1)
    assert train.count() + test.count() == 1200
    assert test.count() == pytest.approx(300, abs=3)
    rate = lambda d: d.agg(F.avg("label")).first()[0]
    assert rate(train) == pytest.approx(rate(test), abs=0.01)
    with pytest.raises(ValueError):
        churn_training.stratified_split(dataset, 1.5)


def test_stratified_folds_have_same_class_proportion(dataset):
    folds = churn_training.add_stratified_folds(churn_training.prepare_labeled(dataset), 5, 3)
    stats = {r["fold"]: (r["n"], r["pos"]) for r in
             folds.groupBy("fold").agg(F.count("*").alias("n"), F.sum("label").alias("pos")).collect()}
    assert sorted(stats) == [0, 1, 2, 3, 4]
    sizes = [n for n, _ in stats.values()]
    positives = [pos for _, pos in stats.values()]
    assert max(sizes) - min(sizes) <= 2
    assert max(positives) - min(positives) <= 1
    with pytest.raises(ValueError):
        churn_training.add_stratified_folds(dataset, 1)


def test_candidate_models_cover_the_four_required_classifiers():
    full, quick = churn_training.candidate_models(), churn_training.candidate_models(quick=True)
    assert list(full) == ["LogisticRegression", "DecisionTree", "RandomForest", "GBT"]
    assert all(len(grid) == 1 for _, grid in quick.values())
    assert all(len(grid) > 1 for _, grid in full.values())


# --------------------------------------------- entraînement, sauvegarde et scoring
def _two_model_candidates(quick=False, seed=cfg.SEED):
    """LR + arbre seulement : garde les tests rapides sur un petit cluster local."""
    lr, dt = LogisticRegression(maxIter=20), DecisionTreeClassifier(seed=seed)
    return OrderedDict([
        ("LogisticRegression", (churn_features.build_pipeline(lr),
                                ParamGridBuilder().addGrid(lr.regParam, [0.01]).build())),
        ("DecisionTree", (churn_features.build_pipeline(dt),
                          ParamGridBuilder().addGrid(dt.maxDepth, [4]).build()))])


@pytest.fixture(scope="module")
def pipeline_run(spark, tmp_path_factory):
    """Exécute le chaînage réel dataset -> entraînement -> scoring via les `main` des jobs."""
    base = tmp_path_factory.mktemp("ml")
    paths = {k: str(base / k) for k in ("dataset", "model", "metrics", "report", "scores")}
    mp = pytest.MonkeyPatch()
    proxies = []

    def fake_session(name, master=None):
        proxies.append(_SessionProxy(spark))
        return proxies[-1]

    for job in (job_generate_churn_dataset, job_train_churn_model, job_score_churn_ml):
        mp.setattr(job, "get_spark", fake_session)
    mp.setattr(churn_training, "candidate_models", _two_model_candidates)

    job_generate_churn_dataset.main(["--rows", "1500", "--output", paths["dataset"]])
    job_train_churn_model.main(["--input", paths["dataset"], "--model-path", paths["model"],
                                "--metrics-path", paths["metrics"], "--report-dir", paths["report"],
                                "--folds", "3", "--parallelism", "1", "--quick"])
    job_score_churn_ml.main(["--input", paths["dataset"], "--model-path", paths["model"],
                             "--output", paths["scores"], "--date", "2026-12-19"])
    mp.undo()
    yield paths, proxies


def test_jobs_stop_their_spark_session(pipeline_run):
    _, proxies = pipeline_run
    assert len(proxies) == 3 and all(p.stopped for p in proxies)


def test_training_saves_reloadable_pipeline_model(spark, pipeline_run):
    paths, _ = pipeline_run
    model = PipelineModel.load(paths["model"])
    assert len(model.stages) == len(churn_features.build_preprocessing_stages()) + 1
    assert churn_scoring.model_version(model) in ("mllib_lr_v1", "mllib_dt_v1")


def test_training_writes_one_metrics_row_per_model(spark, pipeline_run):
    paths, _ = pipeline_run
    metrics = spark.read.parquet(paths["metrics"])
    assert dict(metrics.dtypes) == {f.name: f.dataType.simpleString()
                                    for f in churn_training.METRICS_SCHEMA.fields}
    rows = metrics.collect()
    assert {r["model_name"] for r in rows} == {"LogisticRegression", "DecisionTree"}
    assert sum(r["is_best"] for r in rows) == 1
    assert len({r["run_id"] for r in rows}) == 1 and len({r["trained_at"] for r in rows}) == 1
    for r in rows:
        assert 0.5 < r["test_auc_roc"] <= 1.0           # garde-fou contre le piège rawPrediction
        assert r["tp"] + r["fp"] + r["fn"] + r["tn"] == r["test_rows"]


def test_training_writes_json_and_markdown_reports(pipeline_run):
    paths, _ = pipeline_run
    report = json.loads((Path(paths["report"]) / "metrics_report.json").read_text(encoding="utf-8"))
    assert report["best_model"] in ("LogisticRegression", "DecisionTree")
    assert report["num_folds"] == 3 and report["train_rows"] + report["test_rows"] == pytest.approx(1500, abs=3)
    assert len(report["feature_importance"]) > 0
    md = (Path(paths["report"]) / "metrics_report.md").read_text(encoding="utf-8")
    assert "Matrice de confusion" in md and report["best_model"] in md


def test_scoring_outputs_valid_probabilities_for_all_customers(spark, pipeline_run):
    paths, _ = pipeline_run
    scores = spark.read.parquet(paths["scores"])
    assert scores.count() == 1500
    assert scores.filter((F.col("churn_score") < 0) | (F.col("churn_score") > 1)).count() == 0
    levels = {r[0] for r in scores.select("risk_level").distinct().collect()}
    assert levels <= {"LOW", "MEDIUM", "HIGH"} and len(levels) >= 2
    assert [p.name for p in Path(paths["scores"]).iterdir() if p.is_dir()] == ["scored_date=2026-12-19"]


def test_scored_probabilities_rank_churners_above_stayers(spark, pipeline_run):
    paths, _ = pipeline_run
    joined = spark.read.parquet(paths["scores"]).join(spark.read.parquet(paths["dataset"]), "msisdn")
    avg = {r["churn"]: r["a"] for r in joined.groupBy("churn").agg(F.avg("churn_score").alias("a")).collect()}
    assert avg[1] > avg[0] + 0.2


def test_risk_levels_and_flag_follow_thresholds(spark):
    df = spark.createDataFrame([(0.10,), (0.40,), (0.69,), (0.70,), (0.95,)], ["churn_score"])
    out = df.withColumn("lvl", churn_scoring.risk_level_expr()).collect()
    assert [r["lvl"] for r in out] == ["LOW", "MEDIUM", "MEDIUM", "HIGH", "HIGH"]


def test_train_rejects_single_class_and_tiny_datasets(spark):
    one_class = generate_churn_dataset(spark, rows=200).withColumn("churn", F.lit(0))
    with pytest.raises(ValueError, match="une seule classe"):
        churn_training.train_churn_models(one_class, quick=True)
    few_positive = generate_churn_dataset(spark, rows=200).withColumn(
        "churn", F.when(F.col("msisdn").endswith("1"), 1).otherwise(0))
    few_positive = few_positive.withColumn(
        "churn", F.when(F.monotonically_increasing_id() < 2, 1).otherwise(0))
    with pytest.raises(ValueError, match="Pas assez"):
        churn_training.train_churn_models(few_positive, num_folds=5, quick=True)


# ----------------------------------------------------------- rapport et câblage
def _fake_outcome():
    def model(name, cv, p, r):
        t = churn_training.confusion_metrics(tp=int(r * 100), fp=int(r * 100 / p - r * 100),
                                             fn=100 - int(r * 100), tn=800, auc=cv - 0.01)
        return {"model_name": name, "cv_auc_roc": cv, "best_params": {"maxDepth": 4},
                "grid_size": 1, "train_seconds": 1.0, "test": t,
                "criteria": churn_training.check_criteria(t)}
    results = [model("LogisticRegression", 0.90, 0.80, 0.75), model("GBT", 0.93, 0.60, 0.50)]
    return {"results": results, "best": results[1], "train_rows": 800, "test_rows": 200,
            "churn_rate_train": 0.2,
            "feature_importance": [{"feature": "nb_complaints_i", "value": 0.4, "type": "importance"}]}


def test_report_flags_best_model_and_failed_criteria():
    report = churn_training.build_report(_fake_outcome(), "run1", datetime(2026, 12, 19, 10, 0),
                                         "/m", "/d", 5, quick=True)
    assert report["best_model"] == "GBT" and report["best_meets_criteria"] is False
    md = churn_training.render_markdown(report)
    assert "GBT ⭐" in md and "mode rapide" in md and "NON" in md
    rows = churn_training.metrics_rows(_fake_outcome(), "run1", datetime(2026, 12, 19, 10, 0))
    assert [r[3] for r in rows] == [False, True] and len(rows[0]) == len(churn_training.METRICS_SCHEMA)


def test_report_writing_never_raises_when_directory_is_unusable(tmp_path, capsys):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    report = churn_training.build_report(_fake_outcome(), "r", datetime(2026, 1, 1), "/m", "/d", 5, False)
    assert churn_training.write_report_files(report, str(blocker / "sub")) == []
    assert "[WARN]" in capsys.readouterr().out


def test_job_argument_defaults_match_hdfs_layout():
    assert job_train_churn_model.parse_args([]).model_path == "hdfs://namenode:9000/data/models/churn_model_v1"
    assert job_generate_churn_dataset.parse_args([]).output.endswith("/data/ml/churn_dataset")
    assert job_score_churn_ml.parse_args([]).output.endswith("/data/processed/churn_predictions_ml")
    assert job_train_churn_model.parse_args([]).folds == 5


def test_airflow_dag_wires_dataset_training_scoring_and_hive_repair(monkeypatch):
    """Exécute le fichier DAG avec un faux module `airflow` pour vérifier le câblage."""
    created = {}

    class FakeTask:
        def __init__(self, task_id, bash_command, **_):
            self.task_id, self.bash_command, self.downstream = task_id, bash_command, []
            created[task_id] = self

        def __rshift__(self, other):
            self.downstream.append(other.task_id)
            return other

    class FakeDag:
        def __init__(self, **kwargs):
            created["dag"] = kwargs

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    airflow, dag_mod, bash_mod = ModuleType("airflow"), ModuleType("airflow.operators"), ModuleType("airflow.operators.bash")
    airflow.DAG, bash_mod.BashOperator = FakeDag, FakeTask
    for name, mod in (("airflow", airflow), ("airflow.operators", dag_mod), ("airflow.operators.bash", bash_mod)):
        monkeypatch.setitem(sys.modules, name, mod)
    source = (ROOT / "airflow" / "dags" / "monthly_churn_ml.py").read_text(encoding="utf-8")
    exec(compile(source, "monthly_churn_ml.py", "exec"), {"__name__": "dag"})

    assert created["dag"]["dag_id"] == "monthly_churn_ml"
    assert created["dag"]["schedule_interval"] == "0 3 1 * *"
    assert "/opt/ml/job_generate_churn_dataset.py" in created["generate_dataset"].bash_command
    assert "/opt/ml/job_train_churn_model.py" in created["train_model"].bash_command
    assert "/opt/ml/job_score_churn_ml.py --date {{ ds }}" in created["score_clients"].bash_command
    assert "MSCK REPAIR TABLE telecom.churn_ml_predictions" in created["repair_hive_partitions"].bash_command
    assert created["generate_dataset"].downstream == ["train_model"]
    assert created["train_model"].downstream == ["score_clients"]
    assert created["score_clients"].downstream == ["repair_hive_partitions"]
