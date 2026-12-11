CREATE DATABASE IF NOT EXISTS telecom;

CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cdr_raw (
  call_id STRING,
  caller_msisdn STRING,
  callee_msisdn STRING,
  call_start TIMESTAMP,
  duration_sec INT,
  cell_id STRING,
  call_type STRING,
  status STRING,
  data_mb DOUBLE
)
PARTITIONED BY (year INT, month STRING, day STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/data/raw/cdr';

MSCK REPAIR TABLE telecom.cdr_raw;

CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cdr_daily_kpi (
  kpi_date DATE,
  total_calls BIGINT,
  voice_calls BIGINT,
  sms_count BIGINT,
  data_sessions BIGINT,
  failed_calls BIGINT,
  dropped_calls BIGINT,
  total_duration_sec BIGINT,
  avg_voice_duration_sec DOUBLE,
  total_data_mb DOUBLE,
  revenue_mad DOUBLE,
  active_clients BIGINT,
  failure_rate DOUBLE,
  drop_rate DOUBLE
)
PARTITIONED BY (year INT, month STRING, day STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/data/processed/cdr_daily_kpi';

CREATE EXTERNAL TABLE IF NOT EXISTS telecom.cell_performance (
  cell_id STRING,
  zone_code STRING,
  zone_name STRING,
  cell_date DATE,
  total_calls BIGINT,
  failed_calls BIGINT,
  dropped_calls BIGINT,
  failure_rate DOUBLE,
  drop_rate DOUBLE,
  peak_calls_per_min INT,
  avg_duration_sec DOUBLE,
  total_data_mb DOUBLE,
  status STRING
)
PARTITIONED BY (year INT, month STRING, day STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/data/processed/cell_performance';

CREATE EXTERNAL TABLE IF NOT EXISTS telecom.client_profile (
  msisdn STRING,
  nb_calls BIGINT,
  nb_voice BIGINT,
  nb_sms BIGINT,
  nb_data BIGINT,
  total_duration_sec BIGINT,
  total_data_mb DOUBLE,
  nb_failed BIGINT,
  active_days BIGINT,
  first_seen DATE,
  last_seen DATE,
  calls_last_7d BIGINT,
  calls_prev_7d BIGINT,
  revenue_mad DOUBLE,
  failure_rate DOUBLE,
  days_since_last_activity INT,
  tenure_days INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/data/processed/client_profile';

CREATE EXTERNAL TABLE IF NOT EXISTS telecom.top_clients (
  `rank` INT,
  msisdn STRING,
  nb_calls BIGINT,
  nb_sms BIGINT,
  total_duration_sec BIGINT,
  total_data_mb DOUBLE,
  nb_failed BIGINT,
  revenue_mad DOUBLE,
  period_start STRING
)
PARTITIONED BY (period_end STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/data/processed/top_clients';

CREATE EXTERNAL TABLE IF NOT EXISTS telecom.churn_predictions (
  msisdn STRING,
  churn_score DOUBLE,
  risk_level STRING,
  churn_flag INT,
  model_version STRING
)
PARTITIONED BY (scored_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/data/processed/churn_predictions';

MSCK REPAIR TABLE telecom.cdr_daily_kpi;
MSCK REPAIR TABLE telecom.cell_performance;
MSCK REPAIR TABLE telecom.top_clients;
MSCK REPAIR TABLE telecom.churn_predictions;