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