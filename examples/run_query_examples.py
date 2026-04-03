from __future__ import annotations

import argparse
from pathlib import Path

import duckdb


def main() -> None:
    parser = argparse.ArgumentParser(description="Run DuckDB SQL examples against local parquet surfaces.")
    parser.add_argument(
        "--query",
        action="append",
        default=[],
        help="Path to a SQL file to run. Can be passed multiple times.",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Run all SQL files under queries/ in lexical order.",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Optional directory to write each query result as CSV.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=10,
        help="Maximum number of rows to print per query result.",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[1]
    query_paths = _resolve_query_paths(repo_root, args.query, args.all)
    if not query_paths:
        raise SystemExit("No queries selected. Use --all or pass --query.")

    output_dir = Path(args.output_dir).resolve() if args.output_dir else None
    if output_dir is not None:
        output_dir.mkdir(parents=True, exist_ok=True)

    connection = duckdb.connect()
    try:
        for query_path in query_paths:
            sql = query_path.read_text(encoding="utf-8")
            frame = connection.execute(sql).df()
            print(f"\nQUERY {query_path.relative_to(repo_root)}")
            print(f"rows={len(frame)}")
            if len(frame):
                print(frame.head(args.limit).to_string(index=False))
            if output_dir is not None:
                output_path = output_dir / f"{query_path.stem}.csv"
                frame.to_csv(output_path, index=False)
                print(f"csv={output_path}")
    finally:
        connection.close()


def _resolve_query_paths(repo_root: Path, selected_queries: list[str], run_all: bool) -> list[Path]:
    query_paths: list[Path] = []
    if run_all:
        query_paths.extend(sorted((repo_root / "queries").glob("*.sql")))
    for raw_path in selected_queries:
        path = Path(raw_path)
        if not path.is_absolute():
            path = (repo_root / path).resolve()
        if path.suffix != ".sql":
            raise SystemExit(f"Query path must point to a .sql file: {raw_path}")
        query_paths.append(path)
    deduped: list[Path] = []
    seen: set[Path] = set()
    for path in query_paths:
        if path in seen:
            continue
        seen.add(path)
        deduped.append(path)
    return deduped


if __name__ == "__main__":
    main()
