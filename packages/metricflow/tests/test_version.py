from importlib import metadata

import metricflow_sql


def test_version() -> None:
    assert metricflow_sql.__version__ == metadata.version("metricflow-sql")
