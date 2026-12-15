"""Checks an installed metricflow-sql-sidecar: its executable serves a bundle with a page's YAML
frontmatter, and compiles a query, and converts a legacy MetricFlow semantic manifest.

    python smoke_test.py

It runs on the installing environment's Python, e.g. 3.9 as dbt's can be, so uses the standard
library alone.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

from metricflow_sql_sidecar import server_path

logger = logging.getLogger(__name__)

# A bundle of one dataset, whose metric the query aggregates, and a page, whose frontmatter needs
# the executable's YAML parser.
FRAGMENT = {
    "schema_version": "v1",
    "bundle": "smoke",
    "dialect": "duckdb",
    "datasets": [
        {
            "name": "orders",
            "source": {
                "location": '"shop"."main"."orders"',
                "columns": [{"name": "amount", "datatype": "numeric"}],
            },
            "calculations": [{"name": "revenue", "expr": "SUM(amount)"}],
        }
    ],
    "pages": [{"name": "guide", "path": "wiki/guide.md"}],
}
PAGE = "---\nlabel: Guide\n---\n# Guide\n"
QUERY = "SELECT AGG(revenue) AS revenue FROM orders"
# A legacy semantic manifest of one semantic model, with a metric of its measure.
SEMANTIC_MANIFEST = {
    "semantic_models": [
        {
            "name": "orders",
            "node_relation": {"alias": "orders", "schema_name": "shop"},
            "defaults": {"agg_time_dimension": "ordered_at"},
            "dimensions": [
                {"name": "ordered_at", "type": "time", "type_params": {"time_granularity": "day"}}
            ],
            "measures": [{"name": "revenue", "agg": "sum", "expr": "amount"}],
        }
    ],
    "metrics": [
        {"name": "revenue", "type": "simple", "type_params": {"measure": {"name": "revenue"}}}
    ],
}


def main() -> None:
    with tempfile.TemporaryDirectory() as directory:
        Path(directory, "fragment.json").write_text(json.dumps(FRAGMENT))
        Path(directory, "wiki").mkdir()
        Path(directory, "wiki", "guide.md").write_text(PAGE)
        command = [str(server_path()), "--bundle", directory, "--catalog", "smoke"]
        with subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
        ) as process:
            assert process.stdin is not None
            assert process.stdout is not None
            line = process.stdout.readline()
            if not line:
                sys.exit(f"The server exited with {process.wait()} before serving")
            address = json.loads(line)
            request = urllib.request.Request(
                f"http://{address['host']}:{address['port']}/v1/compile",
                data=json.dumps(
                    {"sql": QUERY, "input_dialect": "duckdb", "output_dialect": "duckdb"}
                ).encode(),
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(request, timeout=60) as response:
                compiled = json.loads(response.read())
            # The server exits once its stdin closes.
            process.stdin.close()
            returncode = process.wait(timeout=30)
    print(compiled["sql"])
    if compiled["tables"] != [["shop", "main", "orders"]]:
        sys.exit(f"Compiled to read {compiled['tables']}, not shop.main.orders")
    if returncode != 0:
        sys.exit(f"The server exited with {returncode}")
    convert_legacy()


def convert_legacy() -> None:
    """`convert-legacy` writes the fragment of a legacy semantic manifest."""
    with tempfile.TemporaryDirectory() as directory:
        manifest, fragment = Path(directory, "semantic_manifest.json"), Path(directory, "out.json")
        manifest.write_text(json.dumps(SEMANTIC_MANIFEST))
        command = [str(server_path()), "convert-legacy", str(manifest), str(fragment)]
        subprocess.run([*command, "--bundle", "smoke", "--dialect", "duckdb"], check=True)
        metrics = json.loads(fragment.read_text())["constellations"][0]["metrics"]
    print(metrics)
    if [metric["expr"] for metric in metrics] != ["AGG(orders.msr_revenue)"]:
        sys.exit(f"Converted the legacy metric to {metrics}")


if __name__ == "__main__":
    main()
