"""Règles métier indépendantes de Spark, faciles à tester."""


def is_cell_overloaded(call_count, threshold=500):
    return call_count > threshold


def is_failure_rate_high(total_calls, failed_calls, threshold=0.15):
    if total_calls <= 0:
        return False
    return (failed_calls / total_calls) > threshold


def is_data_spike(total_data_mb, threshold_mb=1_000_000):
    return total_data_mb > threshold_mb


def is_latency_anomaly(status, latency_ms, threshold_ms=2_000):
    return str(status).upper() == "TIMEOUT" or (
        latency_ms is not None and latency_ms > threshold_ms
    )
