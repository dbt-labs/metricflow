"""A jaffle shop, served as the catalog `jaffle`: its customers and their orders (see `jaffle.yaml`)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import cast

from ruamel.yaml import YAML

from metricflow_sql.registry.operation import Batch, Insert
from metricflow_sql.schemas.load import Loader
from metricflow_sql.utils.normalize import strategy_of

logger = logging.getLogger(__name__)

CATALOG = "jaffle"
FRAGMENT = Path(__file__).parent / "jaffle.yaml"

_fragment = YAML(typ="safe").load(FRAGMENT)
DIALECT = cast(str, _fragment["dialect"])
STRATEGY = strategy_of(DIALECT)
BATCH = Batch([Insert(obj) for obj in Loader(STRATEGY).load_dict(_fragment)])
