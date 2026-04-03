-- Request-level failures, useful once retries or API errors show up in the log surface.
SELECT
  run_id,
  snapshot_date,
  load_mode,
  collection_code,
  phase,
  operation,
  failure_category,
  failure_severity,
  retryable,
  attempt_count,
  error_type,
  error_message,
  page_number,
  batch_number,
  obsid_count,
  request_timestamp
FROM read_parquet('data/gold/request_failures.parquet')
ORDER BY snapshot_date DESC, run_id DESC, request_timestamp DESC;
