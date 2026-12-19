
from spark.streaming.anomaly_detector import (
    is_cell_overloaded,
    is_failure_rate_high,
    is_data_spike,
    is_latency_anomaly,
)

from spark.streaming import streaming_config


# ==========================================
# TEST 1 : SURCHARGE CELLULAIRE
# ==========================================

def test_cell_overload_threshold():
    assert is_cell_overloaded(501)
    assert not is_cell_overloaded(500)


# ==========================================
# TEST 2 : TAUX D'ECHEC
# ==========================================

def test_failure_rate_threshold():
    assert is_failure_rate_high(100, 16)
    assert not is_failure_rate_high(100, 15)
    assert not is_failure_rate_high(0, 0)


# ==========================================
# TEST 3 : PIC DE CONSOMMATION DATA
# ==========================================

def test_data_spike_threshold():
    assert is_data_spike(1_000_001)
    assert not is_data_spike(1_000_000)


# ==========================================
# TEST 4 : LATENCE ET TIMEOUT
# ==========================================

def test_latency_and_timeout():
    assert is_latency_anomaly("TIMEOUT", 100)
    assert is_latency_anomaly("SUCCESS", 2500)
    assert not is_latency_anomaly("SUCCESS", 100)


# ==========================================
# TEST 5 : CONFIGURATION STREAMING
# ==========================================

def test_streaming_configuration():

    assert streaming_config.KAFKA_BOOTSTRAP_SERVERS == "kafka:29092"

    assert streaming_config.INPUT_TOPIC == "cdr-events"

    assert streaming_config.ALERT_TOPIC == "network-alerts"

    assert streaming_config.CELL_CALLS_PER_MINUTE_THRESHOLD == 500

    assert streaming_config.FAILED_RATE_THRESHOLD == 0.15

    assert streaming_config.DATA_MB_PER_HOUR_THRESHOLD == 1_000_000

    assert streaming_config.LATENCY_THRESHOLD_MS == 2_000

    assert streaming_config.CELL_WINDOW == "1 minute"

    assert streaming_config.FAILURE_WINDOW == "5 minutes"

    assert streaming_config.DATA_WINDOW == "1 hour"

    assert streaming_config.WATERMARK_DELAY == "2 minutes"

    assert streaming_config.PROCESSING_TRIGGER == "1 second"

    assert streaming_config.CHECKPOINT_ROOT == (
        "hdfs://namenode:9000/checkpoints/streaming"
    )
