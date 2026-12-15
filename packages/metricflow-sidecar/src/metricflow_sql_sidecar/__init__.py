"""metricflow-sql's `metricflow-serve`, as an executable that needs no Python environment.

Each wheel carries the executable for its platform, which embeds its own CPython and
metricflow-sql (see `hatch_build.py`), e.g. for dbt-metricflow-sql to run in dbt's environment,
whatever its Python.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

logger = logging.getLogger(__name__)


def server_path() -> Path:
    """The `metricflow-serve` executable, or FileNotFoundError if this install has none."""
    name = "metricflow-serve.exe" if sys.platform == "win32" else "metricflow-serve"
    path = Path(__file__).parent / "bin" / name
    if not path.is_file():
        raise FileNotFoundError(f"metricflow-sql-sidecar has no `{name}` at {path}")
    return path
