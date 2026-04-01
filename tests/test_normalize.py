from __future__ import annotations

import unittest

import pandas as pd

from hlsp_mast_ingestion.normalize import build_latest_view, decorate_history


class BuildLatestViewTest(unittest.TestCase):
    def test_latest_view_keeps_latest_snapshot_per_business_key(self) -> None:
        frame = pd.DataFrame(
            [
                {"snapshot_date": "2026-03-29", "source_system": "mast", "obsid": 1, "request_timestamp": "2026-03-29T00:00:00Z"},
                {"snapshot_date": "2026-03-30", "source_system": "mast", "obsid": 1, "request_timestamp": "2026-03-30T00:00:00Z"},
                {"snapshot_date": "2026-03-30", "source_system": "mast", "obsid": 2, "request_timestamp": "2026-03-30T00:00:00Z"},
            ]
        )

        latest = build_latest_view(frame, ["source_system", "obsid"])

        self.assertEqual(len(latest), 2)
        self.assertEqual(set(latest["obsid"].tolist()), {1, 2})
        self.assertTrue(latest["is_latest"].all())

    def test_decorate_history_sets_valid_to_for_prior_snapshot(self) -> None:
        frame = pd.DataFrame(
            [
                {
                    "snapshot_date": "2026-04-01",
                    "source_system": "mast",
                    "obsid": 348049886,
                    "request_timestamp": "2026-04-01T00:00:00Z",
                },
                {
                    "snapshot_date": "2026-04-02",
                    "source_system": "mast",
                    "obsid": 348049886,
                    "request_timestamp": "2026-04-02T00:00:00Z",
                },
            ]
        )

        decorated = decorate_history(frame, ["source_system", "obsid"])

        self.assertEqual(len(decorated), 2)
        self.assertEqual(decorated.iloc[0]["valid_to"], "2026-04-02")
        self.assertFalse(bool(decorated.iloc[0]["is_latest"]))
        self.assertTrue(bool(decorated.iloc[1]["is_latest"]))
        self.assertTrue(pd.isna(decorated.iloc[1]["valid_to"]))


if __name__ == "__main__":
    unittest.main()
