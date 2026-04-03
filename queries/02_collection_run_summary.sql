-- Collection-level run summary and request volume.
SELECT
  collection_codes AS collection_code,
  COUNT(*) AS run_count,
  MIN(snapshot_date) AS first_snapshot_date,
  MAX(snapshot_date) AS latest_snapshot_date,
  SUM(total_observations) AS total_observations,
  SUM(total_products) AS total_products,
  SUM(total_requests) AS total_requests,
  SUM(total_failed_requests) AS total_failed_requests
FROM read_parquet('data/gold/run_registry.parquet')
GROUP BY 1
ORDER BY latest_snapshot_date DESC, collection_code;
