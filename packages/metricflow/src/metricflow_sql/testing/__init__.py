"""Test support for MetricFlow SQL's packages: shared helpers, registries, cases, and a pytest plugin."""

from __future__ import annotations

import importlib
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).parent


def find(pattern: str) -> list[ModuleType]:
    """
    This package's modules whose files match `pattern`, imported in path order, e.g. every
    `registries` package's modules for `**/registries/*.py`.
    """
    return [
        importlib.import_module(".".join((__name__, *path.relative_to(ROOT).with_suffix("").parts)))
        for path in sorted(ROOT.glob(pattern))
        if not path.name.startswith("_")
    ]
