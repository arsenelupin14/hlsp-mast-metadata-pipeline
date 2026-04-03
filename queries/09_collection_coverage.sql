-- Snapshot-by-snapshot entity coverage for each normalized collection lane.
WITH observation_coverage AS (
  SELECT
    snapshot_date,
    collection_code,
    COUNT(*) AS observation_rows,
    COUNT(DISTINCT obsid) AS distinct_observations,
    SUM(CASE WHEN is_latest THEN 1 ELSE 0 END) AS latest_observation_rows
  FROM read_parquet('data/silver/observations_snapshots.parquet')
  GROUP BY 1, 2
),
product_coverage AS (
  SELECT
    snapshot_date,
    collection_code,
    COUNT(*) AS product_rows,
    COUNT(DISTINCT dataURI) AS distinct_product_uris,
    COUNT(DISTINCT obsid) AS product_observation_count,
    SUM(CASE WHEN is_latest THEN 1 ELSE 0 END) AS latest_product_rows
  FROM read_parquet('data/silver/products_snapshots.parquet')
  GROUP BY 1, 2
)
SELECT
  COALESCE(observation_coverage.snapshot_date, product_coverage.snapshot_date) AS snapshot_date,
  COALESCE(observation_coverage.collection_code, product_coverage.collection_code) AS collection_code,
  COALESCE(observation_rows, 0) AS observation_rows,
  COALESCE(distinct_observations, 0) AS distinct_observations,
  COALESCE(product_rows, 0) AS product_rows,
  COALESCE(distinct_product_uris, 0) AS distinct_product_uris,
  COALESCE(product_observation_count, 0) AS product_observation_count,
  ROUND(
    COALESCE(product_rows, 0)::DOUBLE / NULLIF(COALESCE(distinct_observations, 0), 0),
    2
  ) AS products_per_observation,
  COALESCE(latest_observation_rows, 0) AS latest_observation_rows,
  COALESCE(latest_product_rows, 0) AS latest_product_rows
FROM observation_coverage
FULL OUTER JOIN product_coverage
  USING (snapshot_date, collection_code)
ORDER BY snapshot_date DESC, collection_code;
