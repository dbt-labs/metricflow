"""A pytest plugin, which each suite loads with `-p metricflow_sql.testing.plugin`: the `--overwrite-fixtures`
option and the fixtures that read it."""

from collections.abc import Iterator

import pytest

from metricflow_sql.testing.yaml_cases import overwrite_fixtures

OVERWRITE_OPTION = "--overwrite-fixtures"


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        OVERWRITE_OPTION,
        action="store_true",
        default=False,
        help=(
            "Record what the code actually produces into the YAML fixtures instead of "
            "asserting against them. Only the selected cases are overwritten."
        ),
    )


@pytest.fixture(scope="session")
def overwrite_session(request: pytest.FixtureRequest) -> Iterator[bool]:
    enabled = bool(request.config.getoption(OVERWRITE_OPTION))
    yield enabled
    if enabled:
        overwrite_fixtures()


@pytest.fixture
def overwrite(overwrite_session: bool, request: pytest.FixtureRequest) -> bool:
    """
    Whether to record this test's fixture. Never for an xfail case, so a placeholder's
    expected output survives until its `xfail` is removed.
    """
    return overwrite_session and request.node.get_closest_marker("xfail") is None
