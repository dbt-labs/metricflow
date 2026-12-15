"""A dbt plugin: dbt discovers it by its `dbt_` module prefix and `plugins` list."""

from __future__ import annotations

import logging

from dbt_metricflow_sql.plugin import MetricFlowPlugin

logger = logging.getLogger(__name__)

plugins = [MetricFlowPlugin]
