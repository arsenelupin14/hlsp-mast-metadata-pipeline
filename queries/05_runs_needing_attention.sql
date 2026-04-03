-- Runs that show DQ issues, failed requests, or retries.
SELECT
  run_id,
  snapshot_date,
  collection_codes,
  load_mode,
  dq_passed,
  run_status,
  total_requests,
  total_failed_requests,
  total_retry_count,
  dq_failed_check_count
FROM read_parquet('data/gold/run_registry.parquet')
WHERE
  NOT dq_passed
  OR total_failed_requests > 0
  OR total_retry_count > 0
  OR dq_failed_check_count > 0
ORDER BY snapshot_date DESC, run_id DESC;
