from __future__ import annotations

import tempfile
import textwrap
import unittest
from pathlib import Path

import pandas as pd

from hlsp_mast_ingestion.config import RunContext, load_config
from hlsp_mast_ingestion.pipeline import (
    _classify_failure,
    backfill_run_registry,
    _materialize_history,
    _publish_run_registry,
    _summarize_candidates,
)
from hlsp_mast_ingestion.storage import PipelineStorage


class DiscoveryConfigTest(unittest.TestCase):
    def test_load_config_keeps_default_discovery_settings(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            config_path = Path(tmp_dir) / "collections.yaml"
            config_path.write_text(
                textwrap.dedent(
                    """
                    defaults:
                      output_root: ..

                    collections:
                      - collection_code: demo
                        collection_name: Demo
                        collection_type: hlsp
                        enabled: true
                        criteria:
                          provenance_name:
                            - DEMO
                    """
                ).strip()
                + "\n",
                encoding="utf-8",
            )

            config = load_config(config_path)

            self.assertTrue(config.discovery.enabled)
            self.assertEqual(config.discovery.base_criteria, {"obs_collection": ["HLSP"]})
            self.assertIn("provenance_name", config.discovery.fields)
            self.assertEqual(config.discovery.max_pages, 3)
            self.assertEqual(config.defaults.load_mode, "incremental_load")

    def test_load_config_reads_explicit_load_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            config_path = Path(tmp_dir) / "collections.yaml"
            config_path.write_text(
                textwrap.dedent(
                    """
                    defaults:
                      output_root: ..
                      load_mode: initial_load

                    collections:
                      - collection_code: demo
                        collection_name: Demo
                        collection_type: hlsp
                        enabled: true
                        criteria:
                          provenance_name:
                            - DEMO
                    """
                ).strip()
                + "\n",
                encoding="utf-8",
            )

            config = load_config(config_path)

            self.assertEqual(config.defaults.load_mode, "initial_load")

    def test_load_config_rejects_invalid_load_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            config_path = Path(tmp_dir) / "collections.yaml"
            config_path.write_text(
                textwrap.dedent(
                    """
                    defaults:
                      output_root: ..
                      load_mode: invalid_mode

                    collections:
                      - collection_code: demo
                        collection_name: Demo
                        collection_type: hlsp
                        enabled: true
                        criteria:
                          provenance_name:
                            - DEMO
                    """
                ).strip()
                + "\n",
                encoding="utf-8",
            )

            with self.assertRaises(ValueError):
                load_config(config_path)


class DiscoverySummaryTest(unittest.TestCase):
    def test_summarize_candidates_counts_non_null_values(self) -> None:
        records = [
            {"provenance_name": "HAGS"},
            {"provenance_name": "HAGS"},
            {"provenance_name": "ULLYSES"},
            {"provenance_name": None},
            {"provenance_name": ""},
        ]

        candidates = _summarize_candidates(records, "provenance_name")

        self.assertEqual(
            candidates,
            [
                {"value": "HAGS", "sample_count": 2},
                {"value": "ULLYSES", "sample_count": 1},
            ],
        )


class LoadModeTest(unittest.TestCase):
    def test_initial_load_resets_history_to_current_snapshot(self) -> None:
        existing = pd.DataFrame(
            [
                {"snapshot_date": "2026-03-30", "source_system": "mast", "obsid": 1},
                {"snapshot_date": "2026-03-30", "source_system": "mast", "obsid": 2},
            ]
        )
        current = pd.DataFrame(
            [
                {"snapshot_date": "2026-03-31", "source_system": "mast", "obsid": 3},
            ]
        )

        result = _materialize_history(existing, current, ["snapshot_date", "source_system", "obsid"], "initial_load")

        self.assertEqual(len(result), 1)
        self.assertEqual(result["obsid"].tolist(), [3])

    def test_incremental_load_appends_new_snapshot(self) -> None:
        existing = pd.DataFrame(
            [
                {"snapshot_date": "2026-03-30", "source_system": "mast", "obsid": 1},
            ]
        )
        current = pd.DataFrame(
            [
                {"snapshot_date": "2026-03-31", "source_system": "mast", "obsid": 2},
            ]
        )

        result = _materialize_history(existing, current, ["snapshot_date", "source_system", "obsid"], "incremental_load")

        self.assertEqual(len(result), 2)
        self.assertEqual(result["obsid"].tolist(), [1, 2])


class RunRegistryTest(unittest.TestCase):
    def test_publish_run_registry_writes_queryable_tables(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            storage = PipelineStorage(Path(tmp_dir))
            contexts = [
                RunContext(
                    snapshot_date="2026-04-03",
                    run_id="20260403T000000Z",
                    started_at="2026-04-03T00:00:00Z",
                ),
                RunContext(
                    snapshot_date="2026-04-04",
                    run_id="20260404T000000Z",
                    started_at="2026-04-04T00:00:00Z",
                ),
            ]

            for context in contexts:
                _publish_run_registry(
                    storage=storage,
                    context=context,
                    summary={
                        "run_id": context.run_id,
                        "snapshot_date": context.snapshot_date,
                        "started_at": context.started_at,
                        "collection_count": 1,
                        "load_mode": "incremental_load",
                        "total_observations": 5,
                        "total_products": 10,
                        "dq_passed": True,
                        "run_status": "success",
                        "total_requests": 2,
                        "total_failed_requests": 0,
                        "total_retry_count": 0,
                        "observation_request_counts": {"hags": 217},
                        "request_metrics_summary": {
                            "by_collection": {
                                "hags": {
                                    "request_count": 2,
                                    "retry_count": 0,
                                    "total_duration_seconds": 1.5,
                                }
                            }
                        },
                    },
                    dq_report={
                        "checks": [{"name": "dq.check", "passed": True}],
                        "metrics": {"observation_rows": 5, "product_rows": 10},
                    },
                    request_metrics=[
                        {
                            "collection_code": "hags",
                            "phase": "observations",
                            "operation": "query_criteria",
                            "request_timestamp": f"{context.snapshot_date}T00:00:01Z",
                            "request_fingerprint": f"{context.run_id}-obs-1",
                            "duration_seconds": 1.0,
                            "attempt_count": 1,
                            "retry_count": 0,
                            "success": True,
                            "row_count": 5,
                            "total_count": None,
                            "page_number": 1,
                            "batch_number": None,
                            "obsid_count": None,
                        }
                    ],
                    failures=[],
                    collection_codes=["hags"],
                )

            run_registry = storage.read_parquet(storage.gold_run_registry_path())
            request_metrics = storage.read_parquet(storage.gold_request_metrics_path())
            request_failures = storage.read_parquet(storage.gold_request_failures_path())

            self.assertEqual(len(run_registry), 2)
            self.assertEqual(set(run_registry["run_id"].tolist()), {item.run_id for item in contexts})
            self.assertTrue((run_registry["load_mode"] == "incremental_load").all())
            self.assertEqual(len(request_metrics), 2)
            self.assertEqual(
                set(request_metrics["request_fingerprint"].tolist()),
                {f"{item.run_id}-obs-1" for item in contexts},
            )
            self.assertTrue(request_failures.empty)

    def test_backfill_run_registry_handles_legacy_log_shape(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            storage = PipelineStorage(Path(tmp_dir))
            storage.write_json(
                storage.logs_root / "20260330T015710Z.json",
                {
                    "summary": {
                        "run_id": "20260330T015710Z",
                        "snapshot_date": "2026-03-30",
                        "started_at": "2026-03-30T01:57:10.287119+00:00",
                        "collection_count": 1,
                        "observation_request_counts": {"ullyses": 509},
                        "total_observations": 5,
                        "total_products": 897,
                        "dq_passed": True,
                    },
                    "dq": {
                        "checks": [{"name": "dq.check", "passed": True}],
                        "metrics": {"observation_rows": 5, "product_rows": 897},
                    },
                    "failures": [
                        {
                            "collection_code": "ullyses",
                            "phase": "observations",
                            "operation": "query_criteria",
                            "request_timestamp": "2026-03-30T01:57:00Z",
                            "request_fingerprint": "legacy-failure-1",
                            "attempt_count": 3,
                            "error_type": "ReadTimeout",
                            "error_message": "The request timed out after 60 seconds",
                            "page_number": 1,
                            "batch_number": None,
                            "obsid_count": None,
                        }
                    ],
                },
            )

            report = backfill_run_registry(storage=storage, reset=True)

            run_registry = storage.read_parquet(storage.gold_run_registry_path())
            request_metrics = storage.read_parquet(storage.gold_request_metrics_path())
            request_failures = storage.read_parquet(storage.gold_request_failures_path())

            self.assertEqual(report["processed_runs"], 1)
            self.assertEqual(len(run_registry), 1)
            self.assertEqual(run_registry.iloc[0]["run_id"], "20260330T015710Z")
            self.assertEqual(run_registry.iloc[0]["load_mode"], "legacy_unknown")
            self.assertEqual(run_registry.iloc[0]["collection_codes"], "ullyses")
            self.assertTrue(request_metrics.empty)
            self.assertEqual(len(request_failures), 1)
            self.assertEqual(request_failures.iloc[0]["failure_category"], "timeout")
            self.assertTrue(bool(request_failures.iloc[0]["retryable"]))


class FailureClassificationTest(unittest.TestCase):
    def test_classify_failure_marks_timeout_as_retryable_warning(self) -> None:
        classified = _classify_failure(
            error_type="ReadTimeout",
            error_message="The request timed out after 60 seconds",
            operation="query_criteria",
        )

        self.assertEqual(classified["failure_category"], "timeout")
        self.assertEqual(classified["failure_severity"], "warning")
        self.assertTrue(classified["retryable"])

    def test_classify_failure_marks_schema_error_as_critical(self) -> None:
        classified = _classify_failure(
            error_type="KeyError",
            error_message="Missing expected field in response payload",
            operation="get_product_list",
        )

        self.assertEqual(classified["failure_category"], "response_shape")
        self.assertEqual(classified["failure_severity"], "critical")
        self.assertFalse(classified["retryable"])


if __name__ == "__main__":
    unittest.main()
