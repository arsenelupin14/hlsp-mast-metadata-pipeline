from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

from .config import RunContext
from .utils import json_default


class PipelineStorage:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.data_root = root / "data"
        self.logs_root = root / "logs"
        self.data_root.mkdir(parents=True, exist_ok=True)
        self.logs_root.mkdir(parents=True, exist_ok=True)

    def bronze_dir(self, context: RunContext, entity: str, collection_code: str) -> Path:
        path = (
            self.data_root
            / "bronze"
            / f"snapshot_date={context.snapshot_date}"
            / f"run_id={context.run_id}"
            / entity
            / collection_code
        )
        path.mkdir(parents=True, exist_ok=True)
        return path

    def silver_snapshot_path(self, entity: str, snapshot_date: str) -> Path:
        path = self.data_root / "silver" / entity / f"snapshot_date={snapshot_date}" / f"{entity}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def silver_history_path(self, entity: str) -> Path:
        path = self.data_root / "silver" / f"{entity}_snapshots.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def gold_latest_path(self, entity: str) -> Path:
        path = self.data_root / "gold" / f"{entity}_latest.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def gold_run_registry_path(self) -> Path:
        path = self.data_root / "gold" / "run_registry.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def gold_request_metrics_path(self) -> Path:
        path = self.data_root / "gold" / "request_metrics.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def gold_request_failures_path(self) -> Path:
        path = self.data_root / "gold" / "request_failures.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    @staticmethod
    def delete_file(path: Path) -> None:
        if path.exists():
            path.unlink()

    def run_log_path(self, context: RunContext) -> Path:
        path = self.logs_root / f"{context.run_id}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def failure_report_path(self, context: RunContext) -> Path:
        path = self.logs_root / f"{context.run_id}.failures.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def discovery_log_path(self, context: RunContext) -> Path:
        path = self.logs_root / f"{context.run_id}.discovery.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    @staticmethod
    def write_json(path: Path, payload: Any) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, default=json_default)

    @staticmethod
    def write_parquet(path: Path, frame: pd.DataFrame) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path, index=False)

    @staticmethod
    def read_parquet(path: Path) -> pd.DataFrame:
        if not path.exists():
            return pd.DataFrame()
        return pd.read_parquet(path)
