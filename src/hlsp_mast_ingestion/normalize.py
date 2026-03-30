from __future__ import annotations

from typing import Any

import pandas as pd

from .config import CollectionTarget, PipelineConfig, RunContext
from .contracts import COLLECTIONS_CONTRACT, OBSERVATIONS_CONTRACT, PRODUCTS_CONTRACT
from .utils import stable_json_hash


def build_collections_snapshot(config: PipelineConfig, context: RunContext) -> pd.DataFrame:
    rows = []
    for target in config.collections:
        rows.append(
            {
                "source_system": config.defaults.source_system,
                "collection_code": target.collection_code,
                "collection_name": target.collection_name,
                "collection_type": target.collection_type,
                "active_flag": target.enabled,
                "first_seen_at": context.started_at,
                "last_seen_at": context.started_at,
            }
        )
    return pd.DataFrame(rows, columns=COLLECTIONS_CONTRACT.required_columns)


def normalize_observations(
    *,
    pages_by_collection: dict[str, list[Any]],
    targets: dict[str, CollectionTarget],
    context: RunContext,
    source_system: str,
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for collection_code, pages in pages_by_collection.items():
        target = targets[collection_code]
        for page in pages:
            for record in page.records:
                mapped = {
                    "snapshot_date": context.snapshot_date,
                    "source_system": source_system,
                    "collection_code": target.collection_code,
                    "obsid": _as_nullable(record.get("obsid")),
                    "obs_id": _as_nullable(record.get("obs_id")),
                    "obs_collection": _as_nullable(record.get("obs_collection")),
                    "project": _as_nullable(record.get("project")),
                    "instrument_name": _as_nullable(record.get("instrument_name")),
                    "target_name": _as_nullable(record.get("target_name")),
                    "s_ra": _to_float(record.get("s_ra")),
                    "s_dec": _to_float(record.get("s_dec")),
                    "t_min": _to_float(record.get("t_min")),
                    "t_max": _to_float(record.get("t_max")),
                    "calib_level": _normalize_enum(record.get("calib_level")),
                    "dataproduct_type": _normalize_enum(record.get("dataproduct_type")),
                    "data_rights": _normalize_enum(record.get("data_rights")),
                    "record_hash": "",
                    "valid_from": context.snapshot_date,
                    "valid_to": None,
                    "is_latest": True,
                    "request_fingerprint": page.request_fingerprint,
                    "request_timestamp": page.request_timestamp,
                }
                mapped["record_hash"] = stable_json_hash(
                    {
                        key: mapped[key]
                        for key in (
                            "source_system",
                            "collection_code",
                            "obsid",
                            "obs_id",
                            "obs_collection",
                            "project",
                            "instrument_name",
                            "target_name",
                            "s_ra",
                            "s_dec",
                            "t_min",
                            "t_max",
                            "calib_level",
                            "dataproduct_type",
                            "data_rights",
                        )
                    }
                )
                rows.append(mapped)

    frame = pd.DataFrame(rows)
    if frame.empty:
        frame = pd.DataFrame(columns=[*OBSERVATIONS_CONTRACT.required_columns, "request_fingerprint", "request_timestamp"])
    return _dedupe_snapshot(frame, list(OBSERVATIONS_CONTRACT.natural_keys))


def normalize_products(
    *,
    batches_by_collection: dict[str, list[Any]],
    targets: dict[str, CollectionTarget],
    context: RunContext,
    source_system: str,
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for collection_code, batches in batches_by_collection.items():
        target = targets[collection_code]
        for batch in batches:
            for record in batch.records:
                product_filename = _as_nullable(
                    record.get("productFilename") or record.get("product_filename") or record.get("filename")
                )
                data_uri = _as_nullable(record.get("dataURI") or record.get("dataUri"))
                obsid = _as_nullable(
                    record.get("parent_obsid") or record.get("obsid") or record.get("obsID")
                )
                mapped = {
                    "snapshot_date": context.snapshot_date,
                    "source_system": source_system,
                    "collection_code": target.collection_code,
                    "obsid": obsid,
                    "product_filename": product_filename,
                    "productType": _normalize_enum(record.get("productType")),
                    "dataURI": data_uri,
                    "size_bytes": _to_int(record.get("size") or record.get("size_bytes")),
                    "extension": _infer_extension(product_filename, data_uri),
                    "download_status": "metadata_only",
                    "storage_path": None,
                    "record_hash": "",
                    "valid_from": context.snapshot_date,
                    "valid_to": None,
                    "is_latest": True,
                    "request_fingerprint": batch.request_fingerprint,
                    "request_timestamp": batch.request_timestamp,
                }
                mapped["record_hash"] = stable_json_hash(
                    {
                        key: mapped[key]
                        for key in (
                            "source_system",
                            "collection_code",
                            "obsid",
                            "product_filename",
                            "productType",
                            "dataURI",
                            "size_bytes",
                            "extension",
                        )
                    }
                )
                rows.append(mapped)

    frame = pd.DataFrame(rows)
    if frame.empty:
        frame = pd.DataFrame(columns=[*PRODUCTS_CONTRACT.required_columns, "request_fingerprint", "request_timestamp"])
    return _dedupe_snapshot(frame, list(PRODUCTS_CONTRACT.natural_keys))


def append_snapshot(existing: pd.DataFrame, current: pd.DataFrame, natural_keys: list[str]) -> pd.DataFrame:
    if existing.empty:
        return _sort_frame(current)
    combined = pd.concat([existing, current], ignore_index=True)
    combined = _dedupe_snapshot(combined, natural_keys)
    return _sort_frame(combined)


def decorate_history(snapshot_frame: pd.DataFrame, business_keys: list[str]) -> pd.DataFrame:
    if snapshot_frame.empty:
        return snapshot_frame.copy()
    if "snapshot_date" not in snapshot_frame.columns:
        return snapshot_frame.reset_index(drop=True)

    ordered = _sort_frame(snapshot_frame).copy()
    ordered["is_latest"] = False
    latest_index = ordered.groupby(business_keys, dropna=False).tail(1).index
    ordered.loc[latest_index, "is_latest"] = True
    ordered["valid_from"] = ordered["snapshot_date"]
    ordered["valid_to"] = ordered.groupby(business_keys, dropna=False)["snapshot_date"].shift(-1)
    return ordered.reset_index(drop=True)


def build_latest_view(snapshot_frame: pd.DataFrame, business_keys: list[str]) -> pd.DataFrame:
    if snapshot_frame.empty:
        return snapshot_frame.copy()
    if "snapshot_date" not in snapshot_frame.columns:
        return snapshot_frame.drop_duplicates(subset=business_keys, keep="last").reset_index(drop=True)
    decorated = (
        snapshot_frame
        if "is_latest" in snapshot_frame.columns
        else decorate_history(snapshot_frame, business_keys)
    )
    return decorated[decorated["is_latest"]].reset_index(drop=True)


def _sort_frame(frame: pd.DataFrame) -> pd.DataFrame:
    sort_candidates = [column for column in ("snapshot_date", "request_timestamp") if column in frame.columns]
    if not sort_candidates:
        return frame.reset_index(drop=True)
    return frame.sort_values(sort_candidates).reset_index(drop=True)


def _dedupe_snapshot(frame: pd.DataFrame, natural_keys: list[str]) -> pd.DataFrame:
    if frame.empty:
        return frame
    return frame.drop_duplicates(subset=natural_keys, keep="last").reset_index(drop=True)


def _normalize_enum(value: Any) -> str | None:
    if value is None or pd.isna(value) or value in ("", "nan"):
        return None
    return str(value).strip().lower().replace(" ", "_")


def _as_nullable(value: Any) -> Any:
    if value is None or pd.isna(value):
        return None
    return value


def _to_float(value: Any) -> float | None:
    if value is None or value == "" or pd.isna(value):
        return None
    return float(value)


def _to_int(value: Any) -> int | None:
    if value is None or value == "" or pd.isna(value):
        return None
    return int(value)


def _infer_extension(product_filename: Any, data_uri: Any) -> str | None:
    candidates = [candidate for candidate in (product_filename, data_uri) if candidate]
    for candidate in candidates:
        text = str(candidate)
        if "." in text:
            return text.rsplit(".", maxsplit=1)[-1].lower()
    return None
