"""
The compiler's cases: over the jaffle shop (see `registries/jaffle.py`), with the rows each returns, and
for ClickHouse, with the SQL alone.
"""

from __future__ import annotations

from metricflow_sql.testing import ROOT
from metricflow_sql.testing.yaml_cases import load_cases

CASES = load_cases(
    ROOT / "cases" / "compiler" / "jaffle.yaml",
    check_rows=True,
    compiler={"catalog": "jaffle", "db": "public"},
) + load_cases(
    # DuckDB can't run ClickHouse SQL, so these only compare it.
    ROOT / "cases" / "compiler" / "clickhouse.yaml",
    compiler={"input_dialect": "clickhouse", "output_dialect": "clickhouse"},
)
