-- Compare consecutive snapshots and surface entity churn by collection.
WITH snapshot_series AS (
  SELECT
    collection_code,
    snapshot_date,
    LAG(snapshot_date) OVER (
      PARTITION BY collection_code
      ORDER BY snapshot_date
    ) AS previous_snapshot_date
  FROM (
    SELECT DISTINCT collection_code, snapshot_date
    FROM read_parquet('data/silver/observations_snapshots.parquet')
    UNION
    SELECT DISTINCT collection_code, snapshot_date
    FROM read_parquet('data/silver/products_snapshots.parquet')
  )
),
observation_entities AS (
  SELECT
    collection_code,
    snapshot_date,
    obsid,
    record_hash
  FROM read_parquet('data/silver/observations_snapshots.parquet')
),
product_entities AS (
  SELECT
    collection_code,
    snapshot_date,
    obsid,
    dataURI,
    record_hash
  FROM read_parquet('data/silver/products_snapshots.parquet')
),
observation_events AS (
  SELECT
    pairs.collection_code,
    pairs.snapshot_date,
    pairs.previous_snapshot_date,
    current_obs.obsid,
    TRUE AS in_current,
    previous_obs.obsid IS NOT NULL AS in_previous,
    current_obs.record_hash AS current_record_hash,
    previous_obs.record_hash AS previous_record_hash
  FROM snapshot_series pairs
  JOIN observation_entities current_obs
    ON current_obs.collection_code = pairs.collection_code
   AND current_obs.snapshot_date = pairs.snapshot_date
  LEFT JOIN observation_entities previous_obs
    ON previous_obs.collection_code = pairs.collection_code
   AND previous_obs.snapshot_date = pairs.previous_snapshot_date
   AND previous_obs.obsid = current_obs.obsid

  UNION ALL

  SELECT
    pairs.collection_code,
    pairs.snapshot_date,
    pairs.previous_snapshot_date,
    previous_obs.obsid,
    FALSE AS in_current,
    TRUE AS in_previous,
    NULL AS current_record_hash,
    previous_obs.record_hash AS previous_record_hash
  FROM snapshot_series pairs
  JOIN observation_entities previous_obs
    ON previous_obs.collection_code = pairs.collection_code
   AND previous_obs.snapshot_date = pairs.previous_snapshot_date
  LEFT JOIN observation_entities current_obs
    ON current_obs.collection_code = pairs.collection_code
   AND current_obs.snapshot_date = pairs.snapshot_date
   AND current_obs.obsid = previous_obs.obsid
  WHERE current_obs.obsid IS NULL
),
product_events AS (
  SELECT
    pairs.collection_code,
    pairs.snapshot_date,
    pairs.previous_snapshot_date,
    current_products.obsid,
    current_products.dataURI,
    TRUE AS in_current,
    previous_products.dataURI IS NOT NULL AND previous_products.obsid IS NOT NULL AS in_previous,
    current_products.record_hash AS current_record_hash,
    previous_products.record_hash AS previous_record_hash
  FROM snapshot_series pairs
  JOIN product_entities current_products
    ON current_products.collection_code = pairs.collection_code
   AND current_products.snapshot_date = pairs.snapshot_date
  LEFT JOIN product_entities previous_products
    ON previous_products.collection_code = pairs.collection_code
   AND previous_products.snapshot_date = pairs.previous_snapshot_date
   AND previous_products.obsid = current_products.obsid
   AND previous_products.dataURI = current_products.dataURI

  UNION ALL

  SELECT
    pairs.collection_code,
    pairs.snapshot_date,
    pairs.previous_snapshot_date,
    previous_products.obsid,
    previous_products.dataURI,
    FALSE AS in_current,
    TRUE AS in_previous,
    NULL AS current_record_hash,
    previous_products.record_hash AS previous_record_hash
  FROM snapshot_series pairs
  JOIN product_entities previous_products
    ON previous_products.collection_code = pairs.collection_code
   AND previous_products.snapshot_date = pairs.previous_snapshot_date
  LEFT JOIN product_entities current_products
    ON current_products.collection_code = pairs.collection_code
   AND current_products.snapshot_date = pairs.snapshot_date
   AND current_products.obsid = previous_products.obsid
   AND current_products.dataURI = previous_products.dataURI
  WHERE current_products.dataURI IS NULL
),
observation_summary AS (
  SELECT
    collection_code,
    snapshot_date,
    previous_snapshot_date,
    SUM(CASE WHEN in_current THEN 1 ELSE 0 END) AS observation_rows,
    SUM(CASE WHEN in_current AND NOT in_previous THEN 1 ELSE 0 END) AS new_observations,
    SUM(CASE WHEN NOT in_current AND in_previous THEN 1 ELSE 0 END) AS dropped_observations,
    SUM(
      CASE
        WHEN in_current AND in_previous AND current_record_hash <> previous_record_hash THEN 1
        ELSE 0
      END
    ) AS changed_observations
  FROM observation_events
  GROUP BY 1, 2, 3
),
product_summary AS (
  SELECT
    collection_code,
    snapshot_date,
    previous_snapshot_date,
    SUM(CASE WHEN in_current THEN 1 ELSE 0 END) AS product_rows,
    SUM(CASE WHEN in_current AND NOT in_previous THEN 1 ELSE 0 END) AS new_products,
    SUM(CASE WHEN NOT in_current AND in_previous THEN 1 ELSE 0 END) AS dropped_products,
    SUM(
      CASE
        WHEN in_current AND in_previous AND current_record_hash <> previous_record_hash THEN 1
        ELSE 0
      END
    ) AS changed_products
  FROM product_events
  GROUP BY 1, 2, 3
)
SELECT
  pairs.collection_code,
  pairs.snapshot_date,
  pairs.previous_snapshot_date,
  COALESCE(observation_summary.observation_rows, 0) AS observation_rows,
  COALESCE(product_summary.product_rows, 0) AS product_rows,
  COALESCE(observation_summary.new_observations, 0) AS new_observations,
  COALESCE(observation_summary.dropped_observations, 0) AS dropped_observations,
  COALESCE(observation_summary.changed_observations, 0) AS changed_observations,
  COALESCE(product_summary.new_products, 0) AS new_products,
  COALESCE(product_summary.dropped_products, 0) AS dropped_products,
  COALESCE(product_summary.changed_products, 0) AS changed_products,
  CASE
    WHEN pairs.previous_snapshot_date IS NULL THEN 'baseline'
    WHEN
      COALESCE(observation_summary.new_observations, 0) = 0
      AND COALESCE(observation_summary.dropped_observations, 0) = 0
      AND COALESCE(observation_summary.changed_observations, 0) = 0
      AND COALESCE(product_summary.new_products, 0) = 0
      AND COALESCE(product_summary.dropped_products, 0) = 0
      AND COALESCE(product_summary.changed_products, 0) = 0
    THEN 'stable'
    ELSE 'changed'
  END AS drift_status
FROM snapshot_series pairs
LEFT JOIN observation_summary
  ON observation_summary.collection_code = pairs.collection_code
 AND observation_summary.snapshot_date = pairs.snapshot_date
 AND (
   observation_summary.previous_snapshot_date = pairs.previous_snapshot_date
   OR (
     observation_summary.previous_snapshot_date IS NULL
     AND pairs.previous_snapshot_date IS NULL
   )
 )
LEFT JOIN product_summary
  ON product_summary.collection_code = pairs.collection_code
 AND product_summary.snapshot_date = pairs.snapshot_date
 AND (
   product_summary.previous_snapshot_date = pairs.previous_snapshot_date
   OR (
     product_summary.previous_snapshot_date IS NULL
     AND pairs.previous_snapshot_date IS NULL
   )
 )
ORDER BY pairs.collection_code, pairs.snapshot_date;
