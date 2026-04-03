-- Per-run operational overview ordered by snapshot date.
SELECT
  run_id,
  snapshot_date,
  load_mode,
  collection_codes,
  total_observations,
  total_products,
  total_requests,
  total_failed_requests,
  total_retry_count,
  dq_passed,
  run_status
FROM read_parquet('data/gold/run_registry.parquet')
ORDER BY snapshot_date, run_id;
