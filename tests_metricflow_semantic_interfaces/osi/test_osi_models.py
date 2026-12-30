from __future__ import annotations

import pytest

from metricflow.converters.models import OSIDialect, OSIDialectExpression


@pytest.mark.parametrize("dialect", ["BIGQUERY", "MAQL"])
def test_osi_dialect_accepts_all_core_spec_values(dialect: str) -> None:
    expression = OSIDialectExpression(dialect=dialect, expression="x")
    assert expression.dialect == OSIDialect(dialect)
