# HLSP / MAST Metadata Pipeline

Metadata-first multi-archive ingestion pipeline for High Level Science Products (HLSP) hosted at MAST.

This project is intentionally scoped around metadata and product manifests first:

- fetch observation metadata from MAST
- expand each observation into a product manifest via `obsid`
- persist raw API snapshots
- normalize into stable observation and product tables
- publish snapshot and latest views
- run basic data quality checks and run-level monitoring

The first target is not bulk file download. The target is a reliable metadata lake/warehouse foundation that can be rerun safely and scaled to additional HLSP collections without a rewrite.

## MVP

In scope:

- 2-4 starter HLSP collections
- observation metadata ingestion
- product manifest expansion
- bronze raw JSON snapshots
- silver normalized parquet tables
- gold latest views and summary outputs
- idempotent reruns
- basic DQ checks and run logs

Out of scope for the first implementation:

- full bulk download of science files
- heavy downstream analysis products
- distributed orchestration
- cloud object storage integration

## Repo Layout

```text
configs/                 Pipeline and collection configuration
docs/                    Charter, architecture, and data contract
examples/                Small runners for query and ops inspection
queries/                 DuckDB SQL examples for run and request surfaces
src/hlsp_mast_ingestion/ Pipeline package
tests/                   Contract and normalization tests
data/                    Local bronze/silver/gold outputs
logs/                    Run logs and failure reports
```

## Data Model

Primary entities:

- `collections`
- `observations`
- `products`

Snapshot strategy:

- Bronze: append-only raw response payloads
- Silver: normalized snapshot tables
- Gold: latest views, summary tables, and run metrics

## CLI

After installing the package:

```bash
pip install -e .
hlsp-mast run --config configs/collections.yaml --snapshot-date 2026-03-30
```

Useful subcommands:

```bash
hlsp-mast backfill-run-registry --config configs/collections.yaml --reset
hlsp-mast discover-collections --config configs/collections.yaml
hlsp-mast discover-observations --config configs/collections.yaml
hlsp-mast expand-products --config configs/collections.yaml
hlsp-mast normalize --config configs/collections.yaml
hlsp-mast dq --config configs/collections.yaml
```

Smoke-run config for the first live validation:

```bash
hlsp-mast run --config configs/smoke-hap.yaml --snapshot-date 2026-03-30
```

## Design Constraints

- `obsid` and `obs_id` are stored separately
- product expansion is always keyed from `obsid`
- every run gets a snapshot timestamp and request fingerprint
- raw payloads are kept even after normalization
- collection onboarding should be config-driven
- load behavior is explicit: `initial_load` resets history from the current snapshot, `incremental_load` appends to existing history

## Starter Target Collections

The config ships with four starter targets that are reasonable HLSP candidates for early validation:

- `ullyses`
- `hap`
- `hags`
- `hstpromo`

The exact filter values should be confirmed through the collection discovery workflow before the first production-scale run.

Current validation note:

- `HAP` has already been confirmed as a working smoke-run target against live MAST queries.
- `ULLYSES` has also been confirmed as a working smoke-run target, but it must be filtered by `provenance_name=ULLYSES`, not by `project=ULLYSES`.
- `HAGS` has now also been confirmed as a working smoke-run target via `provenance_name=HAGS`.
- Other starter collection filters remain candidates until validated against live response behavior.

## Live Checkpoints

Current confirmed live smoke-runs:

- `HAP`
  - filter: `project=HAP`
  - snapshot: `2026-03-30`
  - observations: `5`
  - products: `272`
- `ULLYSES`
  - filter: `provenance_name=ULLYSES`
  - snapshot: `2026-03-30`
  - observations: `5`
  - products: `897`
- `HAGS`
  - filter: `provenance_name=HAGS`
  - snapshot: `2026-03-31`
  - observations: `5`
  - products: `10`

The pipeline now also writes request-level metrics and failure artifacts per run:

- request timestamps and fingerprints
- latency per request
- retry counts
- row counts per observation page and product batch
- separate failure report JSON
- queryable parquet tables in `data/gold/`:
  - `run_registry.parquet`
  - `request_metrics.parquet`
  - `request_failures.parquet`
- legacy JSON logs can be backfilled into these parquet tables with:
  - `hlsp-mast backfill-run-registry --config configs/collections.yaml --reset`
  - older runs without explicit load-mode metadata are tagged as `legacy_unknown`
- request failures are now categorized into:
  - `failure_category`
  - `failure_severity`
  - `retryable`
- synthetic failure demos can be generated with:
  - `./.venv/bin/python examples/run_failure_demo.py --reset-registry`
- query pack now also includes normalized history inspection:
  - `queries/09_collection_coverage.sql`
  - `queries/10_snapshot_drift.sql`

## Load Modes

Default config behavior is `incremental_load`.

- `incremental_load`
  - append the current snapshot into silver history
  - refresh gold latest views from the merged history
- `initial_load`
  - treat the current snapshot as a fresh bootstrap
  - replace existing silver history with the current snapshot before rebuilding latest views

CLI override examples:

```bash
hlsp-mast run --config configs/smoke-hags.yaml --snapshot-date 2026-04-01 --load-mode initial_load
hlsp-mast normalize --config configs/collections.yaml --snapshot-date 2026-04-01 --load-mode incremental_load
```

Latest live validation for load modes:

- `initial_load` was validated live on `2026-04-01` with the `HAGS` smoke config.
- `incremental_load` was validated live on `2026-04-02` with the `HAGS` smoke config.
  - silver history appended from `2026-04-01` to `2026-04-02`
  - prior records now carry `valid_to=2026-04-02`
  - gold latest views now point to the `2026-04-02` snapshot

## Official Workflow Notes

This scaffold follows the official MAST / astroquery workflow where observation discovery is the entry point and product expansion is performed from `obsid`, not `obs_id`.

References:

- MAST API docs: <https://mast.stsci.edu/api/v0/>
- Astroquery MAST docs: <https://astroquery.readthedocs.io/en/latest/mast/mast.html>
- `Observations.get_product_list` docs: <https://astroquery.readthedocs.io/en/stable/_modules/astroquery/mast/observations.html>
