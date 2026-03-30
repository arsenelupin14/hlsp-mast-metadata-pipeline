from __future__ import annotations

from typing import Any

import pandas as pd

from .client import MastMetadataClient
from .config import PipelineConfig, RunContext, build_run_context, load_config
from .contracts import COLLECTIONS_CONTRACT, OBSERVATIONS_CONTRACT, PRODUCTS_CONTRACT
from .dq import build_dq_report
from .normalize import (
    append_snapshot,
    build_collections_snapshot,
    decorate_history,
    build_latest_view,
    normalize_observations,
    normalize_products,
)
from .storage import PipelineStorage


def run_pipeline(config_path: str | Path, snapshot_date: str | None = None) -> dict[str, Any]:
    config = load_config(config_path)
    context = build_run_context(snapshot_date)
    storage = PipelineStorage(config.defaults.output_root)
    client = MastMetadataClient()

    observations_raw, observation_counts = discover_observations(
        config=config,
        context=context,
        storage=storage,
        client=client,
    )
    products_raw = expand_products(
        config=config,
        context=context,
        storage=storage,
        client=client,
        observations_raw=observations_raw,
    )
    published = normalize_and_publish(
        config=config,
        context=context,
        storage=storage,
        observations_raw=observations_raw,
        products_raw=products_raw,
    )
    dq_report = run_dq_checks(
        storage=storage,
        context=context,
        observations_snapshot=published["observations_snapshot"],
        products_snapshot=published["products_snapshot"],
    )

    summary = {
        "run_id": context.run_id,
        "snapshot_date": context.snapshot_date,
        "started_at": context.started_at,
        "collection_count": len(config.enabled_collections),
        "observation_request_counts": observation_counts,
        "total_observations": int(len(published["observations_snapshot"])),
        "total_products": int(len(published["products_snapshot"])),
        "dq_passed": all(check["passed"] for check in dq_report["checks"]),
    }
    storage.write_json(storage.run_log_path(context), {"summary": summary, "dq": dq_report})
    storage.write_json(storage.failure_report_path(context), {"failures": []})
    return summary


def discover_observations(
    *,
    config: PipelineConfig,
    context: RunContext,
    storage: PipelineStorage,
    client: MastMetadataClient,
) -> tuple[dict[str, list[Any]], dict[str, int | None]]:
    pages_by_collection: dict[str, list[Any]] = {}
    counts: dict[str, int | None] = {}

    for target in config.enabled_collections:
        total_count, pages = client.fetch_observation_pages(
            criteria=target.criteria,
            page_size=config.defaults.page_size,
            max_pages=config.defaults.max_pages,
        )
        counts[target.collection_code] = total_count
        pages_by_collection[target.collection_code] = pages
        bronze_dir = storage.bronze_dir(context, "observations", target.collection_code)
        for page in pages:
            storage.write_json(
                bronze_dir / f"page_{page.page_number:05d}.json",
                {
                    "collection_code": target.collection_code,
                    "criteria": target.criteria,
                    "page_number": page.page_number,
                    "row_count": page.row_count,
                    "request_timestamp": page.request_timestamp,
                    "request_fingerprint": page.request_fingerprint,
                    "records": page.records,
                },
            )
        storage.write_json(
            bronze_dir / "manifest.json",
            {
                "collection_code": target.collection_code,
                "collection_name": target.collection_name,
                "page_count": len(pages),
                "total_count": total_count,
            },
        )

    return pages_by_collection, counts


def expand_products(
    *,
    config: PipelineConfig,
    context: RunContext,
    storage: PipelineStorage,
    client: MastMetadataClient,
    observations_raw: dict[str, list[Any]],
) -> dict[str, list[Any]]:
    batches_by_collection: dict[str, list[Any]] = {}

    for target in config.enabled_collections:
        obsids = _extract_obsids(observations_raw.get(target.collection_code, []))
        batches = client.fetch_products(
            obsids=obsids,
            product_batch_size=config.defaults.product_batch_size,
        )
        batches_by_collection[target.collection_code] = batches
        bronze_dir = storage.bronze_dir(context, "products", target.collection_code)
        for batch in batches:
            storage.write_json(
                bronze_dir / f"batch_{batch.batch_number:05d}.json",
                {
                    "collection_code": target.collection_code,
                    "batch_number": batch.batch_number,
                    "row_count": batch.row_count,
                    "obsids": batch.obsids,
                    "request_timestamp": batch.request_timestamp,
                    "request_fingerprint": batch.request_fingerprint,
                    "records": batch.records,
                },
            )
        storage.write_json(
            bronze_dir / "manifest.json",
            {
                "collection_code": target.collection_code,
                "batch_count": len(batches),
                "distinct_obsids": len(obsids),
            },
        )

    return batches_by_collection


def normalize_and_publish(
    *,
    config: PipelineConfig,
    context: RunContext,
    storage: PipelineStorage,
    observations_raw: dict[str, list[Any]],
    products_raw: dict[str, list[Any]],
) -> dict[str, pd.DataFrame]:
    targets = {target.collection_code: target for target in config.enabled_collections}
    collections_snapshot = build_collections_snapshot(config, context)
    observations_snapshot = normalize_observations(
        pages_by_collection=observations_raw,
        targets=targets,
        context=context,
        source_system=config.defaults.source_system,
    )
    products_snapshot = normalize_products(
        batches_by_collection=products_raw,
        targets=targets,
        context=context,
        source_system=config.defaults.source_system,
    )

    _publish_entity(
        storage=storage,
        entity="collections",
        snapshot=collections_snapshot,
        natural_keys=list(COLLECTIONS_CONTRACT.natural_keys),
        business_keys=list(COLLECTIONS_CONTRACT.business_keys),
        snapshot_date=context.snapshot_date,
    )
    _publish_entity(
        storage=storage,
        entity="observations",
        snapshot=observations_snapshot,
        natural_keys=list(OBSERVATIONS_CONTRACT.natural_keys),
        business_keys=list(OBSERVATIONS_CONTRACT.business_keys),
        snapshot_date=context.snapshot_date,
    )
    _publish_entity(
        storage=storage,
        entity="products",
        snapshot=products_snapshot,
        natural_keys=list(PRODUCTS_CONTRACT.natural_keys),
        business_keys=list(PRODUCTS_CONTRACT.business_keys),
        snapshot_date=context.snapshot_date,
    )

    return {
        "collections_snapshot": collections_snapshot,
        "observations_snapshot": observations_snapshot,
        "products_snapshot": products_snapshot,
    }


def run_dq_checks(
    *,
    storage: PipelineStorage,
    context: RunContext,
    observations_snapshot: pd.DataFrame,
    products_snapshot: pd.DataFrame,
) -> dict[str, Any]:
    dq_report = build_dq_report(observations_snapshot, products_snapshot)
    storage.write_json(storage.logs_root / f"{context.run_id}.dq.json", dq_report)
    return dq_report


def _publish_entity(
    *,
    storage: PipelineStorage,
    entity: str,
    snapshot: pd.DataFrame,
    natural_keys: list[str],
    business_keys: list[str],
    snapshot_date: str,
) -> None:
    storage.write_parquet(storage.silver_snapshot_path(entity, snapshot_date), snapshot)
    existing = storage.read_parquet(storage.silver_history_path(entity))
    snapshot_history = append_snapshot(existing, snapshot, natural_keys)
    decorated_history = decorate_history(snapshot_history, business_keys)
    latest = build_latest_view(decorated_history, business_keys)
    storage.write_parquet(storage.silver_history_path(entity), decorated_history)
    storage.write_parquet(storage.gold_latest_path(entity), latest)


def _extract_obsids(pages: list[Any]) -> list[Any]:
    obsids: list[Any] = []
    seen = set()
    for page in pages:
        for record in page.records:
            obsid = record.get("obsid")
            if obsid in (None, "") or obsid in seen:
                continue
            seen.add(obsid)
            obsids.append(obsid)
    return obsids
