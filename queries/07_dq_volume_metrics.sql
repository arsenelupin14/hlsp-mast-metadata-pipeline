-- Pull DQ volume metrics back out of the run registry JSON fields.
SELECT
  run_id,
  snapshot_date,
  collection_codes,
  CAST(json_extract(dq_metrics_json, '$.observation_rows') AS BIGINT) AS dq_observation_rows,
  CAST(json_extract(dq_metrics_json, '$.product_rows') AS BIGINT) AS dq_product_rows,
  CAST(json_extract(dq_metrics_json, '$.distinct_observations') AS BIGINT) AS dq_distinct_observations,
  CAST(json_extract(dq_metrics_json, '$.distinct_product_uris') AS BIGINT) AS dq_distinct_product_uris
FROM read_parquet('data/gold/run_registry.parquet')
ORDER BY snapshot_date DESC, run_id DESC;
