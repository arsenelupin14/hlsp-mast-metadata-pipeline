-- Failure counts grouped by category, severity, and retryability.
SELECT
  failure_category,
  failure_severity,
  retryable,
  COUNT(*) AS failure_count
FROM read_parquet('data/gold/request_failures.parquet')
GROUP BY 1, 2, 3
ORDER BY failure_count DESC, failure_category;
