"""Every test registry, by the catalog name the compiler tests serve it as.

A registry module is any module of a `registries` package in `metricflow_sql.testing` with a `CATALOG`, its
`BATCH`, `DIALECT` and `STRATEGY`, and maybe its `REGISTRY`, or with `BATCHES`, `DIALECTS` and `STRATEGIES`
by catalog for several. One with `SERVED = False` isn't served. One with `load_data(connection)` has data,
which the compiler tests' warehouse loads.
"""

from __future__ import annotations

import logging
from types import ModuleType

from sqlglot.dialects.dialect import NormalizationStrategy

from metricflow_sql.registry.memory import InMemoryRegistry
from metricflow_sql.registry.operation import Batch
from metricflow_sql.registry.registry import Registry
from metricflow_sql.testing import find

logger = logging.getLogger(__name__)


def build_registry(batch: Batch, dialect: str, strategy: NormalizationStrategy) -> Registry:
    registry = InMemoryRegistry(dialect=dialect, normalization_strategy=strategy)
    registry.apply(batch)
    return registry


MODULES: list[ModuleType] = [
    module
    for module in find("**/registries/*.py")
    if module.__name__ != __name__ and getattr(module, "SERVED", True)
]

BATCHES: dict[str, Batch] = {}
# The main dialect of each registry.
DIALECTS: dict[str, str] = {}
# How each registry's names are normalized.
STRATEGIES: dict[str, NormalizationStrategy] = {}
REGISTRIES: dict[str, Registry] = {}

for _module in MODULES:
    if hasattr(_module, "CATALOG"):
        BATCHES[_module.CATALOG] = _module.BATCH
        DIALECTS[_module.CATALOG] = _module.DIALECT
        STRATEGIES[_module.CATALOG] = _module.STRATEGY
        REGISTRIES[_module.CATALOG] = getattr(_module, "REGISTRY", None) or build_registry(
            _module.BATCH, _module.DIALECT, _module.STRATEGY
        )
    elif hasattr(_module, "BATCHES"):
        BATCHES.update(_module.BATCHES)
        DIALECTS.update(_module.DIALECTS)
        STRATEGIES.update(_module.STRATEGIES)
        for _name, _batch in _module.BATCHES.items():
            REGISTRIES[_name] = build_registry(
                _batch, _module.DIALECTS[_name], _module.STRATEGIES[_name]
            )
