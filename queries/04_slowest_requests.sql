-- Top slowest individual requests across all recorded runs.
SELECT
  run_id,
  snapshot_date,
  collection_code,
  phase,
  operation,
  duration_seconds,
  row_count,
  total_count,
  page_number,
  batch_number,
  obsid_count,
  request_timestamp
FROM read_parquet('data/gold/request_metrics.parquet')
ORDER BY duration_seconds DESC, request_timestamp DESC
LIMIT 25;
