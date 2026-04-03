# Query Examples

This directory contains DuckDB SQL examples for the operational parquet surfaces written by the pipeline:

- `data/gold/run_registry.parquet`
- `data/gold/request_metrics.parquet`
- `data/gold/request_failures.parquet`

Run a query from the repo root with DuckDB in Python:

```bash
./.venv/bin/python - <<'PY'
from pathlib import Path
import duckdb

sql = Path("queries/01_run_history.sql").read_text(encoding="utf-8")
print(duckdb.sql(sql).df().to_string(index=False))
PY
```

Or use the example runner:

```bash
./.venv/bin/python examples/run_query_examples.py --all
```

Recommended order:

1. `01_run_history.sql`
2. `02_collection_run_summary.sql`
3. `03_request_latency_by_operation.sql`
4. `04_slowest_requests.sql`
5. `05_runs_needing_attention.sql`
6. `06_failure_details.sql`
7. `07_dq_volume_metrics.sql`
8. `08_failure_category_summary.sql`
9. `09_collection_coverage.sql`
10. `10_snapshot_drift.sql`
