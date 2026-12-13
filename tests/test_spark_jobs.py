
from contextlib import contextmanager
from datetime import date, datetime
from unittest.mock import Mock

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

import common
import job_cdr_ingestion
import job_cell_analysis
import job_churn_scoring
import job_daily_kpi
import job_top_clients


CDR_SCHEMA = StructType([
    StructField("call_id", StringType(), False),
    StructField("caller_msisdn", StringType(), False),
    StructField("callee_msisdn", StringType(), False),
    StructField("call_start", TimestampType(), False),
    StructField("duration_sec", IntegerType(), False),
    StructField("cell_id", StringType(), False),
    StructField("call_type", StringType(), False),
    StructField("status", StringType(), False),
    StructField("data_mb", DoubleType(), False),
])


def _cdr(call_id, caller, when, duration, cell, kind, status, data_mb=0.0):
    return (call_id, caller, "0612345678", datetime.fromisoformat(when),
            duration, cell, kind, status, data_mb)


@pytest.fixture
def cdr(spark):
    rows = [
        _cdr("a1", "0611111111", "2026-12-11 10:00:10", 120,
             "CELL_MEK_001", "VOICE", "SUCCESS"),
        _cdr("a2", "0611111111", "2026-12-11 10:00:20", 0,
             "CELL_MEK_001", "SMS", "SUCCESS"),
        _cdr("a3", "0611111111", "2026-12-11 10:01:00", 0,
             "CELL_MEK_002", "DATA", "FAILED", 100.0),
        _cdr("a4", "0611111111", "2026-12-03 09:00:00", 60,
             "CELL_MEK_002", "VOICE", "SUCCESS"),
        _cdr("b1", "0622222222", "2026-12-11 10:01:15", 60,
             "CELL_OTHER_001", "VOICE", "DROPPED"),
    ]
    return spark.createDataFrame(rows, CDR_SCHEMA)


def test_common_revenue_and_date_partitions(spark):
    rows = [
        ("VOICE", "SUCCESS", 120, 0.0),
        ("SMS", "SUCCESS", 0, 0.0),
        ("DATA", "SUCCESS", 0, 100.0),
        ("VOICE", "FAILED", 120, 0.0),
    ]
    source = spark.createDataFrame(rows, ["call_type", "status", "duration_sec", "data_mb"])
    revenues = [row.revenue for row in source.select(common.revenue_expr().alias("revenue")).collect()]
    assert revenues == [1.2, 0.25, 5.0, 0.0]

    partitioned = common.add_date_partitions(
        spark.createDataFrame([(date(2026, 2, 3),)], ["event_date"]), "event_date"
    ).first()
    assert (partitioned.year, partitioned.month, partitioned.day) == (2026, "02", "03")


def test_read_cdr_filters_date_and_validates_date(spark, cdr):
    source = common.add_date_partitions(cdr, "call_start")
    spark_reader = Mock()
    spark_reader.read.parquet.return_value = source

    selected = common.read_cdr(spark_reader, "/input", "2026-12-11", ["call_id"])
    assert {row.call_id for row in selected.collect()} == {"a1", "a2", "a3", "b1"}
    spark_reader.read.parquet.assert_called_once_with("/input")
    with pytest.raises(ValueError):
        common.read_cdr(spark_reader, "/input", "not-a-date", ["call_id"])


def test_write_parquet_partitions_output():
    source, coalesced = Mock(), Mock()
    source.coalesce.return_value = coalesced
    writer = coalesced.write

    common.write_parquet(
        source,
        "/output",
        ["year", "month", "day"],
        num_files=1,
    )

    source.coalesce.assert_called_once_with(1)
    writer.mode.assert_called_once_with("overwrite")
    writer.mode.return_value.format.assert_called_once_with("parquet")
    parquet_writer = writer.mode.return_value.format.return_value
    parquet_writer.partitionBy.assert_called_once_with("year", "month", "day")
    parquet_writer.partitionBy.return_value.save.assert_called_once_with("/output")


def test_timed_context_reports_duration(capsys):
    with common.timed("sample"):
        pass
    assert "[TIMER] sample :" in capsys.readouterr().out


def test_daily_kpi_aggregates_counts_rates_and_revenue(cdr):
    result = job_daily_kpi.compute_daily_kpi(cdr).filter(
        F.col("kpi_date") == F.lit("2026-12-11").cast("date")
    ).first()
    assert result.total_calls == 4
    assert (result.voice_calls, result.sms_count, result.data_sessions) == (2, 1, 1)
    assert (result.failed_calls, result.dropped_calls) == (1, 1)
    assert result.total_duration_sec == 180
    assert result.avg_voice_duration_sec == 90.0
    assert result.total_data_mb == 100.0
    assert result.revenue_mad == 1.45
    assert result.active_clients == 2
    assert (result.failure_rate, result.drop_rate) == (0.25, 0.25)
    assert (result.year, result.month, result.day) == (2026, "12", "11")


def test_top_clients_ranks_by_revenue_and_respects_top_n(cdr):
    result = job_top_clients.compute_top_clients(cdr, top_n=1).first()
    assert (result.rank, result.msisdn) == (1, "0611111111")
    assert (result.nb_calls, result.nb_sms, result.nb_failed) == (4, 1, 1)
    assert result.revenue_mad == 2.05
    assert (result.period_start, result.period_end) == ("2026-12-03", "2026-12-11")


def test_cell_dimension_and_daily_statuses(spark, cdr):
    dimension = job_cell_analysis.build_cell_dim(spark, cdr)
    zones = {row.cell_id: row.zone_name for row in dimension.collect()}
    assert zones["CELL_MEK_001"] == "Meknès"
    assert zones["CELL_OTHER_001"] == "Inconnue"

    rows = {
        (row.cell_id, row.cell_date.isoformat()): row
        for row in job_cell_analysis.compute_cell_performance(cdr, dimension).collect()
    }
    mek = rows[("CELL_MEK_001", "2026-12-11")]
    assert (mek.total_calls, mek.peak_calls_per_min, mek.avg_duration_sec) == (2, 2, 60.0)
    assert mek.status == "OK"
    degraded = rows[("CELL_MEK_002", "2026-12-11")]
    assert (degraded.failure_rate, degraded.status) == (1.0, "DEGRADED")
    assert rows[("CELL_OTHER_001", "2026-12-11")].status == "OK"


def test_cell_status_marks_overloaded_minute(spark):
    timestamp = datetime.fromisoformat("2026-12-11 10:00:00")
    rows = [
        (str(index), "0611111111", "0612345678", timestamp, 60,
         "CELL_MEK_999", "VOICE", "SUCCESS", 0.0)
        for index in range(501)
    ]
    cdr = spark.createDataFrame(rows, CDR_SCHEMA)
    dimension = job_cell_analysis.build_cell_dim(spark, cdr)
    result = job_cell_analysis.compute_cell_performance(cdr, dimension).first()
    assert result.peak_calls_per_min == 501
    assert result.status == "OVERLOADED"


def test_client_profile_builds_activity_and_revenue_features(cdr):
    profile = job_churn_scoring.build_client_profile(cdr, "2026-12-11")
    client = profile.filter(F.col("msisdn") == "0611111111").first()
    assert client.nb_calls == 4
    assert (client.nb_voice, client.nb_sms, client.nb_data) == (2, 1, 1)
    assert (client.active_days, client.calls_last_7d, client.calls_prev_7d) == (2, 3, 1)
    assert client.revenue_mad == 2.05
    assert client.failure_rate == 0.25
    assert (client.days_since_last_activity, client.tenure_days) == (0, 8)


def test_churn_score_maps_low_medium_and_high_risks(spark):
    profile = spark.createDataFrame(
        [
            ("low", 0, 0.0, 0, 0, 10),
            ("medium", 30, 0.06, 0, 0, 10),
            ("high", 30, 0.3, 10, 0, 0),
        ],
        ["msisdn", "days_since_last_activity", "failure_rate",
         "calls_prev_7d", "calls_last_7d", "nb_calls"],
    )
    scores = {
        row.msisdn: row
        for row in job_churn_scoring.score_churn(profile, "2026-12-11").collect()
    }
    assert (scores["low"].churn_score, scores["low"].risk_level, scores["low"].churn_flag) == (0.0, "LOW", 0)
    assert (scores["medium"].churn_score, scores["medium"].risk_level, scores["medium"].churn_flag) == (0.45, "MEDIUM", 0)
    assert (scores["high"].churn_score, scores["high"].risk_level, scores["high"].churn_flag) == (1.0, "HIGH", 1)
    assert scores["high"].model_version == job_churn_scoring.MODEL_VERSION
    assert scores["high"].scored_date == "2026-12-11"


def test_ingestion_filters_invalid_and_duplicate_records(spark):
    import json

    valid = {
        "call_id": "valid-1", "caller_msisdn": "0611111111",
        "callee_msisdn": "0622222222", "call_start": "2026-12-11 10:00:00",
        "duration_sec": 60, "cell_id": "CELL_MEK_001", "call_type": "VOICE",
        "status": "SUCCESS", "data_mb": 0.0,
    }
    invalid_msisdn = dict(valid, call_id="invalid-msisdn", caller_msisdn="0511111111")
    invalid_duration = dict(valid, call_id="invalid-duration", duration_sec=14401)
    records = spark.createDataFrame(
        [(json.dumps(item),) for item in
         [valid, dict(valid), invalid_msisdn, invalid_duration]],
        ["value"],
    )
    result = job_cdr_ingestion.transform_cdr(records).collect()
    assert len(result) == 1
    assert result[0].call_id == "valid-1"
    assert (result[0].year, result[0].month, result[0].day) == (2026, "12", "11")


@contextmanager
def _fake_timed(_name):
    yield


@pytest.mark.parametrize(
    ("module", "argv", "output_path"),
    [
        (job_daily_kpi, ["--input", "/input", "--output", "/output"], "/output"),
        (job_top_clients, ["--input", "/input", "--output", "/output", "--top-n", "5"], "/output"),
    ],
)
def test_batch_job_mains_wire_input_and_output(monkeypatch, module, argv, output_path):
    spark, source, output = Mock(), Mock(), Mock()
    monkeypatch.setattr(module, "get_spark", lambda *_args: spark)
    monkeypatch.setattr(module, "read_cdr", Mock(return_value=source))
    compute = "compute_daily_kpi" if module is job_daily_kpi else "compute_top_clients"
    monkeypatch.setattr(module, compute, Mock(return_value=output))
    writer = Mock()
    monkeypatch.setattr(module, "write_parquet", writer)
    monkeypatch.setattr(module, "timed", _fake_timed)

    module.main(argv)

    writer.assert_called_once()
    assert writer.call_args.args[1] == output_path
    spark.stop.assert_called_once_with()


def test_cell_job_main_wires_cell_dimension(monkeypatch):
    spark, source, dimension, output = Mock(), Mock(), Mock(), Mock()
    monkeypatch.setattr(job_cell_analysis, "get_spark", lambda *_args: spark)
    monkeypatch.setattr(job_cell_analysis, "read_cdr", Mock(return_value=source))
    monkeypatch.setattr(job_cell_analysis, "build_cell_dim", Mock(return_value=dimension))
    monkeypatch.setattr(job_cell_analysis, "compute_cell_performance", Mock(return_value=output))
    writer = Mock()
    monkeypatch.setattr(job_cell_analysis, "write_parquet", writer)
    monkeypatch.setattr(job_cell_analysis, "timed", _fake_timed)

    job_cell_analysis.main(["--output", "/cells"])

    job_cell_analysis.compute_cell_performance.assert_called_once_with(source, dimension)
    writer.assert_called_once()
    spark.stop.assert_called_once_with()


def test_churn_job_main_writes_profile_and_scores(monkeypatch):
    spark, source, profile, scores = Mock(), Mock(), Mock(), Mock()
    source.agg.return_value.first.return_value = (date(2026, 12, 11),)
    monkeypatch.setattr(job_churn_scoring.F, "to_date", lambda _column: "call-date")
    monkeypatch.setattr(job_churn_scoring.F, "max", lambda _column: "max-call-date")
    monkeypatch.setattr(job_churn_scoring, "get_spark", lambda *_args: spark)
    monkeypatch.setattr(job_churn_scoring, "read_cdr", Mock(return_value=source))
    monkeypatch.setattr(job_churn_scoring, "build_client_profile", Mock(return_value=profile))
    monkeypatch.setattr(job_churn_scoring, "score_churn", Mock(return_value=scores))
    writer = Mock()
    monkeypatch.setattr(job_churn_scoring, "write_parquet", writer)
    monkeypatch.setattr(job_churn_scoring, "timed", _fake_timed)

    job_churn_scoring.main(["--output", "/profiles", "--output-scores", "/scores"])

    assert writer.call_count == 2
    assert [call.args[1] for call in writer.call_args_list] == ["/profiles", "/scores"]
    profile.persist.assert_called_once()
    profile.unpersist.assert_called_once()
    spark.stop.assert_called_once_with()


def test_churn_job_main_stops_cleanly_when_input_is_empty(monkeypatch, capsys):
    spark, source = Mock(), Mock()
    source.agg.return_value.first.return_value = (None,)
    monkeypatch.setattr(job_churn_scoring.F, "to_date", lambda _column: "call-date")
    monkeypatch.setattr(job_churn_scoring.F, "max", lambda _column: "max-call-date")
    monkeypatch.setattr(job_churn_scoring, "get_spark", lambda *_args: spark)
    monkeypatch.setattr(job_churn_scoring, "read_cdr", Mock(return_value=source))
    writer = Mock()
    monkeypatch.setattr(job_churn_scoring, "write_parquet", writer)
    monkeypatch.setattr(job_churn_scoring, "timed", _fake_timed)

    job_churn_scoring.main([])

    assert "Aucun CDR à traiter." in capsys.readouterr().out
    writer.assert_not_called()
    spark.stop.assert_called_once_with()


def test_ingestion_main_configures_stream_and_stops_spark(monkeypatch):
    spark, raw, transformed, query = Mock(), Mock(), Mock(), Mock()
    spark.readStream.format.return_value.option.return_value.option.return_value.option.return_value.load.return_value = raw
    monkeypatch.setattr(job_cdr_ingestion, "transform_cdr", Mock(return_value=transformed))
    transformed.writeStream.format.return_value.option.return_value.option.return_value.partitionBy.return_value.trigger.return_value.start.return_value = query

    job_cdr_ingestion.main(spark)

    query.awaitTermination.assert_called_once_with()
    spark.stop.assert_called_once_with()
