# Project Charter

## Goal

Build a metadata-first ingestion pipeline for HLSP / MAST that can:

- fetch observation metadata end-to-end
- expand product manifests from observation results
- normalize responses into a stable schema
- persist snapshot versions per run
- support queryable downstream tables
- surface basic DQ and operational metrics

## Core Units

### Collections

Registry of target HLSP collections configured for ingestion.

### Observations

Observation-level metadata returned from MAST discovery queries.

### Products

Per-observation product manifests expanded from `obsid`.

## MVP

Included:

- metadata-only ingestion
- observation discovery
- product manifest expansion
- bronze raw snapshots
- silver parquet tables
- gold latest views
- run logging and DQ summaries

Explicitly delayed:

- bulk download of science products
- object storage / cloud warehouse integration
- complex orchestration platform
- alerting integrations

## Starter Target Collections

These are the first candidates to stabilize the pipeline:

1. `ullyses`
2. `hap`
3. `phangs_hst`
4. `hstpromo`

Operational note:

The discovery job must confirm the final query filter values used to select each collection before the first production run. The repo keeps target collection codes config-driven so those filters can be corrected without rewriting pipeline logic.

## Outputs

Required outputs for the MVP:

- raw JSON payload snapshots
- normalized `collections`, `observations`, and `products` tables
- per-run snapshot and latest-view parquet
- DQ summary and failure report
- sample analytic SQL queries

## Done Criteria

The MVP is done when these questions have a clean answer:

1. What data is being ingested?
   Observation metadata plus product manifests for selected HLSP collections.
2. From which workflow?
   MAST observation discovery followed by product-list expansion keyed from `obsid`.
3. What is persisted?
   Raw JSON snapshots, normalized parquet tables, latest views, and run metrics.
