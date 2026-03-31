from __future__ import annotations

import tempfile
import textwrap
import unittest
from pathlib import Path

import pandas as pd

from hlsp_mast_ingestion.config import load_config
from hlsp_mast_ingestion.pipeline import _materialize_history, _summarize_candidates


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


if __name__ == "__main__":
    unittest.main()
