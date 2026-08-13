-- Tables externes Spark SQL sur Parquet HDFS. Aucune donnée réelle n'est utilisée.
CREATE DATABASE IF NOT EXISTS ciments_big_data;
USE ciments_big_data;

CREATE TABLE IF NOT EXISTS gold_equipment_hourly_kpi
USING PARQUET LOCATION 'hdfs://namenode:9000/data/gold/gold_equipment_hourly_kpi';
MSCK REPAIR TABLE gold_equipment_hourly_kpi;

CREATE TABLE IF NOT EXISTS gold_equipment_daily_kpi
USING PARQUET LOCATION 'hdfs://namenode:9000/data/gold/gold_equipment_daily_kpi';
MSCK REPAIR TABLE gold_equipment_daily_kpi;

CREATE TABLE IF NOT EXISTS gold_site_daily_kpi
USING PARQUET LOCATION 'hdfs://namenode:9000/data/gold/gold_site_daily_kpi';
MSCK REPAIR TABLE gold_site_daily_kpi;

CREATE TABLE IF NOT EXISTS gold_data_quality_daily
USING PARQUET LOCATION 'hdfs://namenode:9000/data/gold/gold_data_quality_daily';
MSCK REPAIR TABLE gold_data_quality_daily;

CREATE TABLE IF NOT EXISTS gold_alarms_daily
USING PARQUET LOCATION 'hdfs://namenode:9000/data/gold/gold_alarms_daily';
MSCK REPAIR TABLE gold_alarms_daily;

CREATE TABLE IF NOT EXISTS gold_pipeline_performance
USING PARQUET LOCATION 'hdfs://namenode:9000/data/gold/gold_pipeline_performance';
MSCK REPAIR TABLE gold_pipeline_performance;

-- Schéma explicite : la table peut être enregistrée avant le premier micro-batch.
CREATE TABLE IF NOT EXISTS gold_streaming_metrics (
  window STRUCT<start: TIMESTAMP, end: TIMESTAMP>,
  site_id STRING,
  equipment_id STRING,
  equipment_type STRING,
  message_count BIGINT,
  average_production_rate_tph_5m DOUBLE,
  average_electrical_power_kw_5m DOUBLE,
  maximum_temperature_c_5m DOUBLE,
  alarm_count_5m BIGINT,
  average_latency_seconds DOUBLE,
  maximum_latency_seconds DOUBLE,
  messages_per_minute DOUBLE,
  throughput_messages_per_second DOUBLE,
  metric_timestamp TIMESTAMP
)
USING PARQUET LOCATION 'hdfs://namenode:9000/data/gold/gold_streaming_metrics';
