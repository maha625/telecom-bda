"""Tests des agrégats des dashboards (Sprint 4 - Personne 2)."""
from datetime import datetime

import job_dashboard_marts as m


def test_revenue_by_zone(spark):
    cdr = spark.createDataFrame([
        ("0600000001", datetime(2026, 12, 5, 1), 120, "CELL_MEK_001", "VOICE", "SUCCESS", 0.0),
        ("0600000001", datetime(2026, 12, 5, 2), 60, "CELL_MEK_002", "VOICE", "FAILED", 0.0),
    ], "caller_msisdn string, call_start timestamp, duration_sec int, cell_id string, "
       "call_type string, status string, data_mb double")
    row = m.revenue_by_zone(cdr).collect()[0]
    assert (row.zone_name, row.nb_events, row.nb_clients, row.revenue_mad) == ("Meknès", 2, 1, 1.2)


def test_scores_marts(spark):
    scores = spark.createDataFrame(
        [("a", 1.0, "HIGH", "2026-12-02"), ("b", 0.05, "LOW", "2026-12-02"),
         ("c", 0.9, "HIGH", "2026-12-01")],
        "msisdn string, churn_score double, risk_level string, scored_date string")
    customers = spark.createDataFrame(
        [("a", "PREPAID", 2, 10, 3, 1)],
        "msisdn string, contract_type string, tenure_months int, monthly_calls int, "
        "nb_complaints int, churn int")
    last = m.latest_scores(scores)
    assert last.count() == 2
    buckets = {r.score_bucket: r.nb_clients for r in m.churn_distribution(last).collect()}
    assert buckets == {"0.9-1.0": 1, "0.0-0.1": 1}
    assert [r.msisdn for r in m.clients_at_risk(last, customers).collect()] == ["a"]


def test_model_marts(spark):
    metrics = spark.createDataFrame(
        [("2026-01", "old", True, .1, .1, .1, .1, .1, 1, 1, 1, 1),
         ("2026-02", "GBT", True, .9, .9, .8, .7, .75, 6, 2, 3, 9)],
        "run_id string, model_name string, is_best boolean, cv_auc_roc double, test_auc_roc double, "
        "test_precision double, test_recall double, test_f1 double, tp int, fp int, fn int, tn int")
    assert m.model_metrics_long(metrics).count() == 5
    assert sum(r.nb_clients for r in m.confusion(metrics).collect()) == 20
