from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from .utils import iso_now, make_run_id

VALID_LOAD_MODES = ("initial_load", "incremental_load")


@dataclass(frozen=True)
class DefaultSettings:
    source_system: str
    load_mode: str
    page_size: int
    max_pages: int | None
    product_batch_size: int
    timeout_seconds: int
    retry_attempts: int
    retry_backoff_seconds: int
    output_root: Path


@dataclass(frozen=True)
class DiscoverySettings:
    enabled: bool
    base_criteria: dict[str, Any]
    fields: tuple[str, ...]
    page_size: int
    max_pages: int | None


@dataclass(frozen=True)
class CollectionTarget:
    collection_code: str
    collection_name: str
    collection_type: str
    enabled: bool
    criteria: dict[str, Any]


@dataclass(frozen=True)
class PipelineConfig:
    defaults: DefaultSettings
    discovery: DiscoverySettings
    collections: tuple[CollectionTarget, ...]
    config_path: Path

    @property
    def enabled_collections(self) -> tuple[CollectionTarget, ...]:
        return tuple(target for target in self.collections if target.enabled)


@dataclass(frozen=True)
class RunContext:
    snapshot_date: str
    run_id: str
    started_at: str


def load_config(path: str | Path) -> PipelineConfig:
    config_path = Path(path).expanduser().resolve()
    with config_path.open("r", encoding="utf-8") as handle:
        raw_config = yaml.safe_load(handle) or {}

    defaults_raw = raw_config.get("defaults", {})
    load_mode = defaults_raw.get("load_mode", "incremental_load")
    _validate_load_mode(load_mode)
    defaults = DefaultSettings(
        source_system=defaults_raw.get("source_system", "mast"),
        load_mode=load_mode,
        page_size=int(defaults_raw.get("page_size", 500)),
        max_pages=(
            int(defaults_raw["max_pages"])
            if defaults_raw.get("max_pages") not in (None, "", "null")
            else None
        ),
        product_batch_size=int(defaults_raw.get("product_batch_size", 200)),
        timeout_seconds=int(defaults_raw.get("timeout_seconds", 60)),
        retry_attempts=int(defaults_raw.get("retry_attempts", 3)),
        retry_backoff_seconds=int(defaults_raw.get("retry_backoff_seconds", 2)),
        output_root=(config_path.parent / defaults_raw.get("output_root", ".")).resolve(),
    )

    discovery_raw = raw_config.get("discovery", {})
    discovery = DiscoverySettings(
        enabled=bool(discovery_raw.get("enabled", True)),
        base_criteria=discovery_raw.get("base_criteria", {"obs_collection": ["HLSP"]}),
        fields=tuple(
            discovery_raw.get(
                "fields",
                ("provenance_name", "project", "obs_collection", "instrument_name"),
            )
        ),
        page_size=int(discovery_raw.get("page_size", defaults.page_size)),
        max_pages=(
            int(discovery_raw["max_pages"])
            if discovery_raw.get("max_pages") not in (None, "", "null")
            else 3
        ),
    )

    collections = tuple(
        CollectionTarget(
            collection_code=item["collection_code"],
            collection_name=item["collection_name"],
            collection_type=item.get("collection_type", "hlsp"),
            enabled=bool(item.get("enabled", True)),
            criteria=item.get("criteria", {}),
        )
        for item in raw_config.get("collections", [])
    )

    return PipelineConfig(
        defaults=defaults,
        discovery=discovery,
        collections=collections,
        config_path=config_path,
    )


def build_run_context(snapshot_date: str | None = None) -> RunContext:
    today = snapshot_date or iso_now().split("T", maxsplit=1)[0]
    return RunContext(
        snapshot_date=today,
        run_id=make_run_id(),
        started_at=iso_now(),
    )


def _validate_load_mode(load_mode: str) -> None:
    if load_mode not in VALID_LOAD_MODES:
        raise ValueError(
            f"Unsupported load mode '{load_mode}'. Expected one of: {', '.join(VALID_LOAD_MODES)}."
        )
