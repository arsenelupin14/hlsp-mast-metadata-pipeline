-- Aggregate request latency and row volume by collection, phase, and operation.
SELECT
  collection_code,
  phase,
  operation,
  COUNT(*) AS request_count,
  ROUND(AVG(duration_seconds), 3) AS avg_duration_seconds,
  ROUND(MAX(duration_seconds), 3) AS max_duration_seconds,
  SUM(COALESCE(retry_count, 0)) AS total_retries,
  SUM(COALESCE(row_count, 0)) AS total_rows_returned
FROM read_parquet('data/gold/request_metrics.parquet')
GROUP BY 1, 2, 3
ORDER BY max_duration_seconds DESC, avg_duration_seconds DESC;
