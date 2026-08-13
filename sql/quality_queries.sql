USE ciments_big_data;

SELECT event_date, valid_rows, rejected_rows, total_rows, validity_rate
FROM gold_data_quality_daily ORDER BY event_date;

SELECT status, COUNT(*) AS pipeline_runs,
       AVG(duration_seconds) AS average_duration_seconds,
       SUM(rows_written) AS rows_written,
       SUM(rows_rejected) AS rows_rejected
FROM gold_pipeline_performance GROUP BY status;

SELECT pipeline, status, start_time, duration_seconds, rows_read, rows_written, rows_rejected
FROM gold_pipeline_performance ORDER BY start_time DESC;
