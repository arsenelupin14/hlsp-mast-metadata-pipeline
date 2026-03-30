# Architecture

## Logical Flow

```mermaid
flowchart LR
    A[Collection Config] --> B[Observation Discovery Job]
    B --> C[Bronze Raw Observation Snapshots]
    B --> D[Product Expansion Job]
    D --> E[Bronze Raw Product Snapshots]
    C --> F[Normalization Job]
    E --> F
    F --> G[Silver Collections Snapshot]
    F --> H[Silver Observations Snapshot]
    F --> I[Silver Products Snapshot]
    H --> J[Gold Observations Latest]
    I --> K[Gold Products Latest]
    G --> L[Gold Collections Latest]
    H --> M[DQ Checks]
    I --> M
    M --> N[Run Log + Failure Report]
```

## Storage Tiers

### Bronze

- append-only raw JSON
- request metadata attached
- page-aware observation snapshots
- batch-aware product snapshots

### Silver

- normalized parquet
- one snapshot partition per run date
- schema-constrained entities

### Gold

- latest view per entity
- change-aware history metadata
- run summaries and DQ metrics

## Naming Convention

- package: `hlsp_mast_ingestion`
- CLI: `hlsp-mast`
- config: `configs/collections.yaml`
- bronze path:
  `data/bronze/snapshot_date=YYYY-MM-DD/run_id=<timestamp>/<entity>/<collection_code>/...`
- silver path:
  `data/silver/<entity>/snapshot_date=YYYY-MM-DD/<entity>.parquet`
- gold path:
  `data/gold/<entity>_latest.parquet`

## Natural Keys

- collections:
  `source_system + collection_code`
- observations snapshot row:
  `snapshot_date + source_system + obsid`
- products snapshot row:
  `snapshot_date + source_system + obsid + dataURI`

## Operational Assumptions

- `obsid` is the product-expansion key
- `obs_id` remains a mission-facing identifier and must not replace `obsid`
- reruns for the same snapshot date must be idempotent at the parquet layer
- collection onboarding should happen through YAML config, not code edits
