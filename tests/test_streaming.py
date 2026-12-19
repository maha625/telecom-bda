import os
import sys

STREAMING_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "spark", "streaming")
)
sys.path.insert(0, STREAMING_DIR)

from anomaly_detector import (
    is_cell_overloaded,
    is_failure_rate_high,
    is_data_spike,
    is_latency_anomaly,
)


def test_cell_overload_threshold():
    assert is_cell_overloaded(501)
    assert not is_cell_overloaded(500)


def test_failure_rate_threshold():
    assert is_failure_rate_high(100, 16)
    assert not is_failure_rate_high(100, 15)
    assert not is_failure_rate_high(0, 0)


def test_data_spike_threshold():
    assert is_data_spike(1_000_001)
    assert not is_data_spike(1_000_000)


def test_latency_and_timeout():
    assert is_latency_anomaly("TIMEOUT", 100)
    assert is_latency_anomaly("SUCCESS", 2500)
    assert not is_latency_anomaly("SUCCESS", 100)
