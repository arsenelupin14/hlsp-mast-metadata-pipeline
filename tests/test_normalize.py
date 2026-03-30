from __future__ import annotations

import unittest

import pandas as pd

from hlsp_mast_ingestion.normalize import build_latest_view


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


if __name__ == "__main__":
    unittest.main()
