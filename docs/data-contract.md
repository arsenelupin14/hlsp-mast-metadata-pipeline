# Data Contract v1

## Collections

Natural key:

- `source_system`
- `collection_code`

Required columns:

- `source_system`
- `collection_code`
- `collection_name`
- `collection_type`
- `active_flag`
- `first_seen_at`
- `last_seen_at`

## Observations

Natural key:

- `snapshot_date`
- `source_system`
- `obsid`

Business key:

- `source_system`
- `obsid`

Required columns:

- `snapshot_date`
- `source_system`
- `collection_code`
- `obsid`
- `obs_id`
- `obs_collection`
- `project`
- `instrument_name`
- `target_name`
- `s_ra`
- `s_dec`
- `t_min`
- `t_max`
- `calib_level`
- `dataproduct_type`
- `data_rights`
- `record_hash`
- `valid_from`
- `valid_to`
- `is_latest`

## Products

Natural key:

- `snapshot_date`
- `source_system`
- `obsid`
- `dataURI`

Business key:

- `source_system`
- `obsid`
- `dataURI`

Required columns:

- `snapshot_date`
- `source_system`
- `collection_code`
- `obsid`
- `product_filename`
- `productType`
- `dataURI`
- `size_bytes`
- `extension`
- `download_status`
- `storage_path`
- `record_hash`
- `valid_from`
- `valid_to`
- `is_latest`

## DQ Checks

Required checks:

- `obsid` not null
- `obsid` unique per observation snapshot
- `dataURI` unique per product snapshot
- `dataproduct_type` populated
- normalized observation row count <= raw observation row count
- normalized product row count <= raw product row count

## Summary Queries

Example SQL for DuckDB:

```sql
SELECT collection_code, COUNT(*) AS observation_count
FROM read_parquet('data/gold/observations_latest.parquet')
GROUP BY 1
ORDER BY 2 DESC;

SELECT collection_code, AVG(product_count) AS avg_products_per_observation
FROM (
  SELECT collection_code, obsid, COUNT(*) AS product_count
  FROM read_parquet('data/gold/products_latest.parquet')
  GROUP BY 1, 2
)
GROUP BY 1
ORDER BY 2 DESC;
```
