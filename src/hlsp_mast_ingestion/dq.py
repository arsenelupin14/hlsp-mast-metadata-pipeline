from __future__ import annotations

from typing import Any

import pandas as pd


def build_dq_report(observations: pd.DataFrame, products: pd.DataFrame) -> dict[str, Any]:
    observation_duplicate_count = (
        int(observations.duplicated(subset=["snapshot_date", "source_system", "obsid"]).sum())
        if not observations.empty
        else 0
    )
    product_duplicate_count = (
        int(products.duplicated(subset=["snapshot_date", "source_system", "obsid", "dataURI"]).sum())
        if not products.empty
        else 0
    )

    return {
        "checks": [
            {
                "name": "observations.obsid_not_null",
                "passed": bool(observations.empty or observations["obsid"].notna().all()),
                "details": {
                    "null_count": int(observations["obsid"].isna().sum()) if "obsid" in observations else 0,
                },
            },
            {
                "name": "observations.unique_per_snapshot",
                "passed": observation_duplicate_count == 0,
                "details": {"duplicate_count": observation_duplicate_count},
            },
            {
                "name": "products.dataURI_unique_per_snapshot",
                "passed": product_duplicate_count == 0,
                "details": {"duplicate_count": product_duplicate_count},
            },
            {
                "name": "observations.dataproduct_type_present",
                "passed": bool(
                    observations.empty
                    or observations["dataproduct_type"].notna().all()
                ),
                "details": {
                    "null_count": (
                        int(observations["dataproduct_type"].isna().sum())
                        if "dataproduct_type" in observations
                        else 0
                    ),
                },
            },
            {
                "name": "products.products_per_observation_reasonable",
                "passed": _products_per_observation_reasonable(products),
                "details": _products_per_observation_stats(products),
            },
        ],
        "metrics": {
            "observation_rows": int(len(observations)),
            "product_rows": int(len(products)),
            "distinct_observations": int(observations["obsid"].nunique()) if "obsid" in observations else 0,
            "distinct_product_uris": int(products["dataURI"].nunique()) if "dataURI" in products else 0,
        },
    }


def _products_per_observation_reasonable(products: pd.DataFrame) -> bool:
    if products.empty:
        return True
    counts = products.groupby("obsid", dropna=False).size()
    return bool((counts > 0).all())


def _products_per_observation_stats(products: pd.DataFrame) -> dict[str, Any]:
    if products.empty:
        return {
            "min": 0,
            "median": 0,
            "max": 0,
        }
    counts = products.groupby("obsid", dropna=False).size()
    return {
        "min": int(counts.min()),
        "median": float(counts.median()),
        "max": int(counts.max()),
    }
