"""Checks the generated artifacts are up to date."""

from __future__ import annotations

from metricflow_sql.schemas.generate import ARTIFACT, fragment_jsonschema, serialize


def test_fragment_jsonschema_is_up_to_date() -> None:
    assert ARTIFACT.read_text() == serialize(fragment_jsonschema()), (
        "The fragment JSON Schema artifact is stale; regenerate it with "
        "`uv run python -m metricflow_sql.schemas.generate`."
    )
