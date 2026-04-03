from __future__ import annotations

import argparse
import json

from .config import build_run_context, load_config
from .pipeline import (
    backfill_run_registry,
    discover_collections,
    discover_observations,
    expand_products,
    normalize_and_publish,
    run_dq_checks,
    run_pipeline,
)
from .client import MastMetadataClient
from .storage import PipelineStorage


def main() -> None:
    parser = argparse.ArgumentParser(description="HLSP / MAST metadata-first ingestion pipeline")
    parser.add_argument(
        "--config",
        default="configs/collections.yaml",
        help="Path to collection config YAML.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    for command in (
        "run",
        "backfill-run-registry",
        "discover-collections",
        "discover-observations",
        "expand-products",
        "normalize",
        "dq",
    ):
        subparser = subparsers.add_parser(command)
        subparser.add_argument("--snapshot-date", default=None)
        if command in ("run", "normalize"):
            subparser.add_argument(
                "--load-mode",
                default=None,
                help="Override config load mode with initial_load or incremental_load.",
            )
        if command == "backfill-run-registry":
            subparser.add_argument(
                "--reset",
                action="store_true",
                help="Delete existing registry parquet tables before rebuilding from logs.",
            )

    args = parser.parse_args()

    if args.command == "run":
        summary = run_pipeline(
            args.config,
            snapshot_date=args.snapshot_date,
            load_mode=args.load_mode,
        )
        print(json.dumps(summary, indent=2))
        return

    config = load_config(args.config)
    context = build_run_context(args.snapshot_date)
    storage = PipelineStorage(config.defaults.output_root)
    client = MastMetadataClient(
        retry_attempts=config.defaults.retry_attempts,
        retry_backoff_seconds=config.defaults.retry_backoff_seconds,
    )

    if args.command == "backfill-run-registry":
        report = backfill_run_registry(
            storage=storage,
            reset=args.reset,
        )
        print(json.dumps(report, indent=2))
        return

    if args.command == "discover-collections":
        report = discover_collections(
            config=config,
            context=context,
            storage=storage,
            client=client,
        )
        print(json.dumps(report, indent=2))
        return

    if args.command == "discover-observations":
        result = discover_observations(
            config=config,
            context=context,
            storage=storage,
            client=client,
        )
        print(
            json.dumps(
                {
                    "run_id": context.run_id,
                    "observation_counts": result.counts,
                    "failure_count": len(result.failures),
                },
                indent=2,
            )
        )
        return

    if args.command == "expand-products":
        observations_result = discover_observations(
            config=config,
            context=context,
            storage=storage,
            client=client,
        )
        products_result = expand_products(
            config=config,
            context=context,
            storage=storage,
            client=client,
            observations_raw=observations_result.pages_by_collection,
        )
        print(
            json.dumps(
                {
                    "run_id": context.run_id,
                    "product_batch_counts": {
                        collection_code: len(batches)
                        for collection_code, batches in products_result.batches_by_collection.items()
                    },
                    "failure_count": len(products_result.failures),
                },
                indent=2,
            )
        )
        return

    if args.command == "normalize":
        observations_result = discover_observations(
            config=config,
            context=context,
            storage=storage,
            client=client,
        )
        products_result = expand_products(
            config=config,
            context=context,
            storage=storage,
            client=client,
            observations_raw=observations_result.pages_by_collection,
        )
        published = normalize_and_publish(
            config=config,
            context=context,
            storage=storage,
            observations_raw=observations_result.pages_by_collection,
            products_raw=products_result.batches_by_collection,
            load_mode=args.load_mode or config.defaults.load_mode,
        )
        print(
            json.dumps(
                {
                    "run_id": context.run_id,
                    "snapshot_date": context.snapshot_date,
                    "load_mode": args.load_mode or config.defaults.load_mode,
                    "observations": int(len(published["observations_snapshot"])),
                    "products": int(len(published["products_snapshot"])),
                },
                indent=2,
            )
        )
        return

    if args.command == "dq":
        observations_path = storage.silver_snapshot_path("observations", context.snapshot_date)
        products_path = storage.silver_snapshot_path("products", context.snapshot_date)
        observations = storage.read_parquet(observations_path)
        products = storage.read_parquet(products_path)
        report = run_dq_checks(
            storage=storage,
            context=context,
            observations_snapshot=observations,
            products_snapshot=products,
        )
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
