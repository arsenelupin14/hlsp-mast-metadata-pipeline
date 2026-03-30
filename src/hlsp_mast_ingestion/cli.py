from __future__ import annotations

import argparse
import json
from pathlib import Path

from .config import build_run_context, load_config
from .pipeline import (
    discover_observations,
    expand_products,
    normalize_and_publish,
    run_dq_checks,
    run_pipeline,
)
from .storage import PipelineStorage
from .client import MastMetadataClient


def main() -> None:
    parser = argparse.ArgumentParser(description="HLSP / MAST metadata-first ingestion pipeline")
    parser.add_argument(
        "--config",
        default="configs/collections.yaml",
        help="Path to collection config YAML.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    for command in ("run", "discover-observations", "expand-products", "normalize", "dq"):
        subparser = subparsers.add_parser(command)
        subparser.add_argument("--snapshot-date", default=None)

    args = parser.parse_args()

    if args.command == "run":
        summary = run_pipeline(args.config, snapshot_date=args.snapshot_date)
        print(json.dumps(summary, indent=2))
        return

    config = load_config(args.config)
    context = build_run_context(args.snapshot_date)
    storage = PipelineStorage(config.defaults.output_root)
    client = MastMetadataClient()

    if args.command == "discover-observations":
        _, counts = discover_observations(
            config=config,
            context=context,
            storage=storage,
            client=client,
        )
        print(json.dumps({"run_id": context.run_id, "observation_counts": counts}, indent=2))
        return

    if args.command == "expand-products":
        observations_raw, _ = discover_observations(
            config=config,
            context=context,
            storage=storage,
            client=client,
        )
        products_raw = expand_products(
            config=config,
            context=context,
            storage=storage,
            client=client,
            observations_raw=observations_raw,
        )
        print(
            json.dumps(
                {
                    "run_id": context.run_id,
                    "product_batch_counts": {
                        collection_code: len(batches)
                        for collection_code, batches in products_raw.items()
                    },
                },
                indent=2,
            )
        )
        return

    if args.command == "normalize":
        observations_raw, _ = discover_observations(
            config=config,
            context=context,
            storage=storage,
            client=client,
        )
        products_raw = expand_products(
            config=config,
            context=context,
            storage=storage,
            client=client,
            observations_raw=observations_raw,
        )
        published = normalize_and_publish(
            config=config,
            context=context,
            storage=storage,
            observations_raw=observations_raw,
            products_raw=products_raw,
        )
        print(
            json.dumps(
                {
                    "run_id": context.run_id,
                    "snapshot_date": context.snapshot_date,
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
