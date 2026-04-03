from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

import pandas as pd

from .client import (
    MastMetadataClient,
    RequestFailure,
    RequestMetric,
)
from .config import PipelineConfig, RunContext, VALID_LOAD_MODES, build_run_context, load_config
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


@dataclass(frozen=True)
class ObservationPhaseResult:
    pages_by_collection: dict[str, list[Any]]
    counts: dict[str, int | None]
    request_metrics: list[dict[str, Any]]
    failures: list[dict[str, Any]]


@dataclass(frozen=True)
class ProductPhaseResult:
    batches_by_collection: dict[str, list[Any]]
    request_metrics: list[dict[str, Any]]
    failures: list[dict[str, Any]]


def run_pipeline(
    config_path: str | Path,
    snapshot_date: str | None = None,
    load_mode: str | None = None,
) -> dict[str, Any]:
    config = load_config(config_path)
    context = build_run_context(snapshot_date)
    storage = PipelineStorage(config.defaults.output_root)
    client = MastMetadataClient(
        retry_attempts=config.defaults.retry_attempts,
        retry_backoff_seconds=config.defaults.retry_backoff_seconds,
    )
    effective_load_mode = _resolve_load_mode(config, load_mode)

    observation_result = discover_observations(
        config=config,
        context=context,
        storage=storage,
        client=client,
    )
    product_result = expand_products(
        config=config,
        context=context,
        storage=storage,
        client=client,
        observations_raw=observation_result.pages_by_collection,
    )
    published = normalize_and_publish(
        config=config,
        context=context,
        storage=storage,
        observations_raw=observation_result.pages_by_collection,
        products_raw=product_result.batches_by_collection,
        load_mode=effective_load_mode,
    )
    dq_report = run_dq_checks(
        storage=storage,
        context=context,
        observations_snapshot=published["observations_snapshot"],
        products_snapshot=published["products_snapshot"],
    )

    request_metrics = [*observation_result.request_metrics, *product_result.request_metrics]
    failures = [*observation_result.failures, *product_result.failures]
    summary = {
        "run_id": context.run_id,
        "snapshot_date": context.snapshot_date,
        "started_at": context.started_at,
        "collection_count": len(config.enabled_collections),
        "load_mode": effective_load_mode,
        "observation_request_counts": observation_result.counts,
        "total_observations": int(len(published["observations_snapshot"])),
        "total_products": int(len(published["products_snapshot"])),
        "dq_passed": all(check["passed"] for check in dq_report["checks"]),
        "run_status": "success" if not failures else "partial_success",
        "total_requests": len(request_metrics),
        "total_failed_requests": len(failures),
        "total_retry_count": sum(int(item["retry_count"]) for item in request_metrics),
        "request_metrics_summary": _summarize_request_metrics(request_metrics),
    }
    storage.write_json(
        storage.run_log_path(context),
        {
            "summary": summary,
            "requests": request_metrics,
            "dq": dq_report,
            "failures": failures,
        },
    )
    storage.write_json(
        storage.failure_report_path(context),
        {
            "summary": {
                "run_id": context.run_id,
                "failure_count": len(failures),
            },
            "failures": failures,
        },
    )
    _publish_run_registry(
        storage=storage,
        context=context,
        summary=summary,
        dq_report=dq_report,
        request_metrics=request_metrics,
        failures=failures,
        collection_codes=[target.collection_code for target in config.enabled_collections],
    )
    return summary


def discover_observations(
    *,
    config: PipelineConfig,
    context: RunContext,
    storage: PipelineStorage,
    client: MastMetadataClient,
) -> ObservationPhaseResult:
    pages_by_collection: dict[str, list[Any]] = {}
    counts: dict[str, int | None] = {}
    request_metrics: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []

    for target in config.enabled_collections:
        result = client.fetch_observation_pages(
            criteria=target.criteria,
            page_size=config.defaults.page_size,
            max_pages=config.defaults.max_pages,
        )
        counts[target.collection_code] = result.total_count
        pages_by_collection[target.collection_code] = result.pages
        request_metrics.extend(
            _serialize_request_metrics(
                result.request_metrics,
                collection_code=target.collection_code,
                phase="observations",
            )
        )
        failures.extend(
            _serialize_failures(
                result.failures,
                collection_code=target.collection_code,
                phase="observations",
            )
        )
        bronze_dir = storage.bronze_dir(context, "observations", target.collection_code)
        for page in result.pages:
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
                "page_count": len(result.pages),
                "total_count": result.total_count,
                "request_count": len(result.request_metrics),
                "failure_count": len(result.failures),
            },
        )

    return ObservationPhaseResult(
        pages_by_collection=pages_by_collection,
        counts=counts,
        request_metrics=request_metrics,
        failures=failures,
    )


def expand_products(
    *,
    config: PipelineConfig,
    context: RunContext,
    storage: PipelineStorage,
    client: MastMetadataClient,
    observations_raw: dict[str, list[Any]],
) -> ProductPhaseResult:
    batches_by_collection: dict[str, list[Any]] = {}
    request_metrics: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []

    for target in config.enabled_collections:
        obsids = _extract_obsids(observations_raw.get(target.collection_code, []))
        result = client.fetch_products(
            obsids=obsids,
            product_batch_size=config.defaults.product_batch_size,
        )
        batches_by_collection[target.collection_code] = result.batches
        request_metrics.extend(
            _serialize_request_metrics(
                result.request_metrics,
                collection_code=target.collection_code,
                phase="products",
            )
        )
        failures.extend(
            _serialize_failures(
                result.failures,
                collection_code=target.collection_code,
                phase="products",
            )
        )
        bronze_dir = storage.bronze_dir(context, "products", target.collection_code)
        for batch in result.batches:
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
                "batch_count": len(result.batches),
                "distinct_obsids": len(obsids),
                "request_count": len(result.request_metrics),
                "failure_count": len(result.failures),
            },
        )

    return ProductPhaseResult(
        batches_by_collection=batches_by_collection,
        request_metrics=request_metrics,
        failures=failures,
    )


def discover_collections(
    *,
    config: PipelineConfig,
    context: RunContext,
    storage: PipelineStorage,
    client: MastMetadataClient,
) -> dict[str, Any]:
    result = client.fetch_observation_pages(
        criteria=config.discovery.base_criteria,
        page_size=config.discovery.page_size,
        max_pages=config.discovery.max_pages,
        include_count=False,
    )
    records = [
        record
        for page in result.pages
        for record in page.records
    ]
    report = {
        "run_id": context.run_id,
        "snapshot_date": context.snapshot_date,
        "started_at": context.started_at,
        "base_criteria": config.discovery.base_criteria,
        "fields": list(config.discovery.fields),
        "pages_analyzed": len(result.pages),
        "records_analyzed": len(records),
        "total_count": result.total_count,
        "request_metrics": _serialize_request_metrics(
            result.request_metrics,
            collection_code="discovery",
            phase="discovery",
        ),
        "failures": _serialize_failures(
            result.failures,
            collection_code="discovery",
            phase="discovery",
        ),
        "candidates": {
            field: _summarize_candidates(records, field)
            for field in config.discovery.fields
        },
    }
    storage.write_json(storage.discovery_log_path(context), report)
    return report


def backfill_run_registry(
    *,
    storage: PipelineStorage,
    reset: bool = False,
) -> dict[str, Any]:
    registry_paths = [
        storage.gold_run_registry_path(),
        storage.gold_request_metrics_path(),
        storage.gold_request_failures_path(),
    ]
    if reset:
        for path in registry_paths:
            storage.delete_file(path)

    run_log_paths = sorted(
        path
        for path in storage.logs_root.glob("*.json")
        if not any(path.name.endswith(suffix) for suffix in (".dq.json", ".failures.json", ".discovery.json"))
    )

    processed_runs = 0
    skipped_files: list[str] = []
    for path in run_log_paths:
        payload = _read_json_file(path)
        summary = payload.get("summary")
        if not isinstance(summary, dict) or "run_id" not in summary:
            skipped_files.append(path.name)
            continue
        dq_report = _load_dq_report(storage, path, payload)
        failures = _load_failure_report(storage, path, payload)
        request_metrics = payload.get("requests", [])
        if not isinstance(request_metrics, list):
            request_metrics = []

        context = RunContext(
            snapshot_date=str(summary.get("snapshot_date", "")),
            run_id=str(summary["run_id"]),
            started_at=str(summary.get("started_at", "")),
        )
        normalized_summary = _normalize_backfill_summary(summary, dq_report, request_metrics, failures)
        collection_codes = _extract_collection_codes(normalized_summary, request_metrics, failures)
        _publish_run_registry(
            storage=storage,
            context=context,
            summary=normalized_summary,
            dq_report=dq_report,
            request_metrics=request_metrics,
            failures=failures,
            collection_codes=collection_codes,
        )
        processed_runs += 1

    registry_frame = storage.read_parquet(storage.gold_run_registry_path())
    metrics_frame = storage.read_parquet(storage.gold_request_metrics_path())
    failures_frame = storage.read_parquet(storage.gold_request_failures_path())
    return {
        "processed_runs": processed_runs,
        "skipped_files": skipped_files,
        "run_registry_rows": int(len(registry_frame)),
        "request_metrics_rows": int(len(metrics_frame)),
        "request_failures_rows": int(len(failures_frame)),
        "reset": reset,
    }


def normalize_and_publish(
    *,
    config: PipelineConfig,
    context: RunContext,
    storage: PipelineStorage,
    observations_raw: dict[str, list[Any]],
    products_raw: dict[str, list[Any]],
    load_mode: str,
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
        load_mode=load_mode,
    )
    _publish_entity(
        storage=storage,
        entity="observations",
        snapshot=observations_snapshot,
        natural_keys=list(OBSERVATIONS_CONTRACT.natural_keys),
        business_keys=list(OBSERVATIONS_CONTRACT.business_keys),
        snapshot_date=context.snapshot_date,
        load_mode=load_mode,
    )
    _publish_entity(
        storage=storage,
        entity="products",
        snapshot=products_snapshot,
        natural_keys=list(PRODUCTS_CONTRACT.natural_keys),
        business_keys=list(PRODUCTS_CONTRACT.business_keys),
        snapshot_date=context.snapshot_date,
        load_mode=load_mode,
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
    load_mode: str,
) -> None:
    storage.write_parquet(storage.silver_snapshot_path(entity, snapshot_date), snapshot)
    existing = storage.read_parquet(storage.silver_history_path(entity))
    snapshot_history = _materialize_history(existing, snapshot, natural_keys, load_mode)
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


def _materialize_history(
    existing: pd.DataFrame,
    current: pd.DataFrame,
    natural_keys: list[str],
    load_mode: str,
) -> pd.DataFrame:
    if load_mode == "initial_load":
        return current.reset_index(drop=True)
    if load_mode == "incremental_load":
        return append_snapshot(existing, current, natural_keys)
    raise ValueError(
        f"Unsupported load mode '{load_mode}'. Expected one of: {', '.join(VALID_LOAD_MODES)}."
    )


def _resolve_load_mode(config: PipelineConfig, override: str | None) -> str:
    load_mode = override or config.defaults.load_mode
    if load_mode not in VALID_LOAD_MODES:
        raise ValueError(
            f"Unsupported load mode '{load_mode}'. Expected one of: {', '.join(VALID_LOAD_MODES)}."
        )
    return load_mode


def _serialize_request_metrics(
    metrics: list[RequestMetric],
    *,
    collection_code: str,
    phase: str,
) -> list[dict[str, Any]]:
    return [
        {
            "collection_code": collection_code,
            "phase": phase,
            "operation": metric.operation,
            "request_timestamp": metric.request_timestamp,
            "request_fingerprint": metric.request_fingerprint,
            "duration_seconds": metric.duration_seconds,
            "attempt_count": metric.attempt_count,
            "retry_count": metric.retry_count,
            "success": metric.success,
            "row_count": metric.row_count,
            "total_count": metric.total_count,
            "page_number": metric.page_number,
            "batch_number": metric.batch_number,
            "obsid_count": metric.obsid_count,
        }
        for metric in metrics
    ]


def _serialize_failures(
    failures: list[RequestFailure],
    *,
    collection_code: str,
    phase: str,
) -> list[dict[str, Any]]:
    serialized: list[dict[str, Any]] = []
    for failure in failures:
        classified = _classify_failure(
            error_type=failure.error_type,
            error_message=failure.error_message,
            operation=failure.operation,
        )
        serialized.append(
            {
            "collection_code": collection_code,
            "phase": phase,
            "operation": failure.operation,
            "request_timestamp": failure.request_timestamp,
            "request_fingerprint": failure.request_fingerprint,
            "attempt_count": failure.attempt_count,
            "error_type": failure.error_type,
            "error_message": failure.error_message,
            "failure_category": classified["failure_category"],
            "failure_severity": classified["failure_severity"],
            "retryable": classified["retryable"],
            "page_number": failure.page_number,
            "batch_number": failure.batch_number,
            "obsid_count": failure.obsid_count,
        }
        )
    return serialized


def _summarize_request_metrics(request_metrics: list[dict[str, Any]]) -> dict[str, Any]:
    by_collection: dict[str, dict[str, Any]] = {}
    for item in request_metrics:
        entry = by_collection.setdefault(
            item["collection_code"],
            {
                "request_count": 0,
                "retry_count": 0,
                "total_duration_seconds": 0.0,
            },
        )
        entry["request_count"] += 1
        entry["retry_count"] += int(item["retry_count"] or 0)
        entry["total_duration_seconds"] = round(
            entry["total_duration_seconds"] + float(item["duration_seconds"] or 0.0),
            6,
        )
    return {"by_collection": by_collection}


def _summarize_candidates(records: list[dict[str, Any]], field: str) -> list[dict[str, Any]]:
    counts: Counter[str] = Counter()
    for record in records:
        raw_value = record.get(field)
        if raw_value in (None, "", [], ()):
            continue
        counts[_normalize_candidate_value(raw_value)] += 1
    return [
        {"value": value, "sample_count": count}
        for value, count in counts.most_common()
    ]


def _normalize_candidate_value(value: Any) -> str:
    if isinstance(value, (list, tuple, set)):
        return "|".join(sorted(str(item) for item in value))
    return str(value)


def _classify_failure(*, error_type: str, error_message: str, operation: str) -> dict[str, Any]:
    text = f"{error_type} {error_message} {operation}".lower()

    if any(token in text for token in ("timeout", "timed out", "readtimeout")):
        return {"failure_category": "timeout", "failure_severity": "warning", "retryable": True}
    if any(token in text for token in ("429", "too many requests", "rate limit")):
        return {"failure_category": "rate_limit", "failure_severity": "warning", "retryable": True}
    if any(token in text for token in ("connection", "dns", "ssl", "proxy", "network")):
        return {"failure_category": "network", "failure_severity": "warning", "retryable": True}
    if any(token in text for token in ("401", "403", "permission", "forbidden", "unauthorized")):
        return {"failure_category": "access", "failure_severity": "critical", "retryable": False}
    if any(token in text for token in ("json", "parse", "schema", "keyerror", "valueerror", "indexerror")):
        return {"failure_category": "response_shape", "failure_severity": "critical", "retryable": False}
    if any(token in text for token in ("5xx", "500", "502", "503", "504", "server error")):
        return {"failure_category": "upstream_server", "failure_severity": "warning", "retryable": True}
    return {"failure_category": "unknown", "failure_severity": "warning", "retryable": True}


def _read_json_file(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def _load_dq_report(storage: PipelineStorage, path: Path, payload: dict[str, Any]) -> dict[str, Any]:
    dq_report = payload.get("dq")
    if isinstance(dq_report, dict):
        return dq_report
    dq_path = storage.logs_root / f"{path.stem}.dq.json"
    if dq_path.exists():
        return _read_json_file(dq_path)
    return {"checks": [], "metrics": {}}


def _load_failure_report(storage: PipelineStorage, path: Path, payload: dict[str, Any]) -> list[dict[str, Any]]:
    failures = payload.get("failures")
    if isinstance(failures, list):
        return _normalize_failure_records(failures)
    failure_path = storage.logs_root / f"{path.stem}.failures.json"
    if failure_path.exists():
        failure_payload = _read_json_file(failure_path)
        loaded_failures = failure_payload.get("failures", [])
        if isinstance(loaded_failures, list):
            return _normalize_failure_records(loaded_failures)
    return []


def _normalize_failure_records(failures: list[Any]) -> list[dict[str, Any]]:
    normalized_failures: list[dict[str, Any]] = []
    for failure in failures:
        if not isinstance(failure, dict):
            continue
        if {
            "failure_category",
            "failure_severity",
            "retryable",
        }.issubset(failure.keys()):
            normalized_failures.append(failure)
            continue
        classified = _classify_failure(
            error_type=str(failure.get("error_type", "")),
            error_message=str(failure.get("error_message", "")),
            operation=str(failure.get("operation", "")),
        )
        normalized_failures.append(
            {
                **failure,
                **classified,
            }
        )
    return normalized_failures


def _normalize_backfill_summary(
    summary: dict[str, Any],
    dq_report: dict[str, Any],
    request_metrics: list[dict[str, Any]],
    failures: list[dict[str, Any]],
) -> dict[str, Any]:
    observation_request_counts = summary.get("observation_request_counts", {})
    if not isinstance(observation_request_counts, dict):
        observation_request_counts = {}
    request_metrics_summary = summary.get("request_metrics_summary")
    if not isinstance(request_metrics_summary, dict):
        request_metrics_summary = _summarize_request_metrics(request_metrics)
    return {
        "run_id": str(summary["run_id"]),
        "snapshot_date": str(summary.get("snapshot_date", "")),
        "started_at": str(summary.get("started_at", "")),
        "collection_count": int(summary.get("collection_count", len(observation_request_counts))),
        "load_mode": str(summary.get("load_mode", "legacy_unknown")),
        "observation_request_counts": observation_request_counts,
        "total_observations": int(summary.get("total_observations", 0)),
        "total_products": int(summary.get("total_products", 0)),
        "dq_passed": bool(summary.get("dq_passed", all(check.get("passed", False) for check in dq_report.get("checks", [])))),
        "run_status": str(summary.get("run_status", "success" if not failures else "partial_success")),
        "total_requests": int(summary.get("total_requests", len(request_metrics))),
        "total_failed_requests": int(summary.get("total_failed_requests", len(failures))),
        "total_retry_count": int(
            summary.get(
                "total_retry_count",
                sum(int(item.get("retry_count") or 0) for item in request_metrics),
            )
        ),
        "request_metrics_summary": request_metrics_summary,
    }


def _extract_collection_codes(
    summary: dict[str, Any],
    request_metrics: list[dict[str, Any]],
    failures: list[dict[str, Any]],
) -> list[str]:
    codes = set(str(code) for code in summary.get("observation_request_counts", {}).keys())
    for item in request_metrics:
        collection_code = item.get("collection_code")
        if collection_code:
            codes.add(str(collection_code))
    for item in failures:
        collection_code = item.get("collection_code")
        if collection_code:
            codes.add(str(collection_code))
    return sorted(codes)


def _publish_run_registry(
    *,
    storage: PipelineStorage,
    context: RunContext,
    summary: dict[str, Any],
    dq_report: dict[str, Any],
    request_metrics: list[dict[str, Any]],
    failures: list[dict[str, Any]],
    collection_codes: list[str],
) -> None:
    run_registry_row = {
        "run_id": summary["run_id"],
        "snapshot_date": summary["snapshot_date"],
        "started_at": summary["started_at"],
        "collection_count": summary["collection_count"],
        "collection_codes": "|".join(sorted(collection_codes)),
        "load_mode": summary["load_mode"],
        "total_observations": summary["total_observations"],
        "total_products": summary["total_products"],
        "dq_passed": summary["dq_passed"],
        "dq_check_count": len(dq_report.get("checks", [])),
        "dq_failed_check_count": sum(
            1 for check in dq_report.get("checks", []) if not check.get("passed", False)
        ),
        "dq_metrics_json": _json_string(dq_report.get("metrics", {})),
        "run_status": summary["run_status"],
        "total_requests": summary["total_requests"],
        "total_failed_requests": summary["total_failed_requests"],
        "total_retry_count": summary["total_retry_count"],
        "observation_request_counts_json": _json_string(summary["observation_request_counts"]),
        "request_metrics_summary_json": _json_string(summary["request_metrics_summary"]),
    }
    run_registry_frame = pd.DataFrame([run_registry_row])
    request_metrics_frame = pd.DataFrame(
        [
            {
                "run_id": context.run_id,
                "snapshot_date": context.snapshot_date,
                "load_mode": summary["load_mode"],
                **metric,
            }
            for metric in request_metrics
        ]
    )
    if request_metrics_frame.empty:
        request_metrics_frame = pd.DataFrame(
            columns=[
                "run_id",
                "snapshot_date",
                "load_mode",
                "collection_code",
                "phase",
                "operation",
                "request_timestamp",
                "request_fingerprint",
                "duration_seconds",
                "attempt_count",
                "retry_count",
                "success",
                "row_count",
                "total_count",
                "page_number",
                "batch_number",
                "obsid_count",
            ]
        )
    failures_frame = pd.DataFrame(
        [
            {
                "run_id": context.run_id,
                "snapshot_date": context.snapshot_date,
                "load_mode": summary["load_mode"],
                **failure,
            }
            for failure in failures
        ]
    )
    if failures_frame.empty:
        failures_frame = pd.DataFrame(
            columns=[
                "run_id",
                "snapshot_date",
                "load_mode",
                "collection_code",
                "phase",
                "operation",
                "request_timestamp",
                "request_fingerprint",
                "attempt_count",
                "error_type",
                "error_message",
                "failure_category",
                "failure_severity",
                "retryable",
                "page_number",
                "batch_number",
                "obsid_count",
            ]
        )

    _upsert_table(
        storage=storage,
        path=storage.gold_run_registry_path(),
        frame=run_registry_frame,
        key_columns=["run_id"],
    )
    _upsert_table(
        storage=storage,
        path=storage.gold_request_metrics_path(),
        frame=request_metrics_frame,
        key_columns=["run_id", "request_fingerprint"],
    )
    _upsert_table(
        storage=storage,
        path=storage.gold_request_failures_path(),
        frame=failures_frame,
        key_columns=["run_id", "request_fingerprint", "operation"],
    )


def _upsert_table(
    *,
    storage: PipelineStorage,
    path: Path,
    frame: pd.DataFrame,
    key_columns: list[str],
) -> None:
    if frame.empty:
        if not path.exists():
            storage.write_parquet(path, frame)
        return
    existing = storage.read_parquet(path)
    if existing.empty:
        storage.write_parquet(path, frame.reset_index(drop=True))
        return
    combined = pd.concat([existing, frame], ignore_index=True)
    combined = combined.drop_duplicates(subset=key_columns, keep="last").reset_index(drop=True)
    storage.write_parquet(path, combined)


def _json_string(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True)
