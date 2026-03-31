from __future__ import annotations

import tempfile
import textwrap
import unittest
from pathlib import Path

from hlsp_mast_ingestion.config import load_config
from hlsp_mast_ingestion.pipeline import _summarize_candidates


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


if __name__ == "__main__":
    unittest.main()
