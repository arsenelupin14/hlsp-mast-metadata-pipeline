# Examples

Utility scripts for running the DuckDB query pack against the local parquet surfaces.

Run every SQL example in order:

```bash
./.venv/bin/python examples/run_query_examples.py --all
```

Run a single SQL file:

```bash
./.venv/bin/python examples/run_query_examples.py --query queries/04_slowest_requests.sql
```

Write results to CSV files:

```bash
./.venv/bin/python examples/run_query_examples.py --all --output-dir examples/output
```

Generate a synthetic failed run and rebuild the registry surface:

```bash
./.venv/bin/python examples/run_failure_demo.py --reset-registry
```
