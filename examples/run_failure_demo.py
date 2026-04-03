from __future__ import annotations

import argparse
from pathlib import Path

from hlsp_mast_ingestion.pipeline import backfill_run_registry
from hlsp_mast_ingestion.storage import PipelineStorage


def main() -> None:
    parser = argparse.ArgumentParser(description="Write a synthetic failed run and backfill registry tables.")
    parser.add_argument(
        "--run-id",
        default="20260403T090000Z",
        help="Synthetic run_id to write into logs.",
    )
    parser.add_argument(
        "--snapshot-date",
        default="2026-04-03",
        help="Snapshot date for the synthetic run.",
    )
    parser.add_argument(
        "--collection-code",
        default="hags",
        help="Collection code to tag the synthetic failure run.",
    )
    parser.add_argument(
        "--reset-registry",
        action="store_true",
        help="Rebuild registry parquet tables from scratch after writing the synthetic run.",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[1]
    storage = PipelineStorage(repo_root)

    run_id = args.run_id
    snapshot_date = args.snapshot_date
    collection_code = args.collection_code
    started_at = f"{snapshot_date}T09:00:00+00:00"

    payload = {
        "summary": {
            "run_id": run_id,
            "snapshot_date": snapshot_date,
            "started_at": started_at,
            "collection_count": 1,
            "load_mode": "incremental_load",
            "observation_request_counts": {collection_code: 217},
            "total_observations": 5,
            "total_products": 6,
            "dq_passed": False,
            "run_status": "partial_success",
            "total_requests": 2,
            "total_failed_requests": 2,
            "total_retry_count": 3,
            "request_metrics_summary": {
                "by_collection": {
                    collection_code: {
                        "request_count": 2,
                        "retry_count": 0,
                        "total_duration_seconds": 2.463,
                    }
                }
            },
        },
        "requests": [
            {
                "collection_code": collection_code,
                "phase": "observations",
                "operation": "query_criteria_count",
                "request_timestamp": f"{snapshot_date}T09:00:01+00:00",
                "request_fingerprint": f"{run_id}-count",
                "duration_seconds": 1.932,
                "attempt_count": 1,
                "retry_count": 0,
                "success": True,
                "row_count": None,
                "total_count": 217,
                "page_number": None,
                "batch_number": None,
                "obsid_count": None,
            },
            {
                "collection_code": collection_code,
                "phase": "observations",
                "operation": "query_criteria",
                "request_timestamp": f"{snapshot_date}T09:00:03+00:00",
                "request_fingerprint": f"{run_id}-page-1",
                "duration_seconds": 0.531,
                "attempt_count": 1,
                "retry_count": 0,
                "success": True,
                "row_count": 5,
                "total_count": None,
                "page_number": 1,
                "batch_number": None,
                "obsid_count": None,
            },
        ],
        "dq": {
            "checks": [
                {"name": "observations.obsid_not_null", "passed": True, "details": {"null_count": 0}},
                {
                    "name": "products.dataURI_unique_per_snapshot",
                    "passed": False,
                    "details": {"duplicate_count": 2},
                },
            ],
            "metrics": {
                "observation_rows": 5,
                "product_rows": 6,
                "distinct_observations": 5,
                "distinct_product_uris": 4,
            },
        },
        "failures": [
            {
                "collection_code": collection_code,
                "phase": "products",
                "operation": "get_product_list",
                "request_timestamp": f"{snapshot_date}T09:00:04+00:00",
                "request_fingerprint": f"{run_id}-batch-1",
                "attempt_count": 3,
                "error_type": "ReadTimeout",
                "error_message": "The request timed out after 60 seconds while fetching product batch 1",
                "page_number": None,
                "batch_number": 1,
                "obsid_count": 3,
            },
            {
                "collection_code": collection_code,
                "phase": "products",
                "operation": "get_product_list",
                "request_timestamp": f"{snapshot_date}T09:00:05+00:00",
                "request_fingerprint": f"{run_id}-batch-2",
                "attempt_count": 2,
                "error_type": "HTTPError",
                "error_message": "429 Too Many Requests returned by upstream service during product expansion",
                "page_number": None,
                "batch_number": 2,
                "obsid_count": 2,
            },
        ],
    }

    storage.write_json(storage.logs_root / f"{run_id}.json", payload)
    storage.write_json(storage.logs_root / f"{run_id}.dq.json", payload["dq"])
    storage.write_json(
        storage.logs_root / f"{run_id}.failures.json",
        {
            "summary": {
                "run_id": run_id,
                "failure_count": len(payload["failures"]),
            },
            "failures": payload["failures"],
        },
    )

    report = backfill_run_registry(storage=storage, reset=args.reset_registry)
    print(report)


if __name__ == "__main__":
    main()
