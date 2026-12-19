"""Configuration centralisée du pipeline Spark Structured Streaming."""

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
INPUT_TOPIC = "cdr-events"
ALERT_TOPIC = "network-alerts"

# Seuils du cahier des charges
CELL_CALLS_PER_MINUTE_THRESHOLD = 500
FAILED_RATE_THRESHOLD = 0.15
DATA_MB_PER_HOUR_THRESHOLD = 1_000_000  # 1 TB décimal = 1 000 000 MB
LATENCY_THRESHOLD_MS = 2_000

# Fenêtres event-time
CELL_WINDOW = "1 minute"
CELL_SLIDE = "30 seconds"

FAILURE_WINDOW = "5 minutes"
FAILURE_SLIDE = "1 minute"

DATA_WINDOW = "1 hour"
DATA_SLIDE = "5 minutes"

WATERMARK_DELAY = "2 minutes"
PROCESSING_TRIGGER = "1 second"

CHECKPOINT_ROOT = "hdfs://namenode:9000/checkpoints/streaming"
