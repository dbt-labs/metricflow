"""A parsed dbt project for the evals_v2 tests that need dbt's own context."""

from __future__ import annotations

from typing import Any

import pytest

from tests.utils import copy_project, invoke

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
from dbt.adapters.factory import get_adapter_by_type


def parsed_project(name: str, tmp_path: Any, env: dict[str, str] | None = None) -> tuple[Any, Any]:
    """The manifest and config of project `name`, as `dbtsl` gets them from dbt."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        # dbt reads the environment as it was when it was invoked, so it's set before.
        for key, value in (env or {}).items():
            monkeypatch.setenv(key, value)
        project = copy_project(name, tmp_path, monkeypatch)
        result = invoke(project, "parse")
        assert result.success, result.exception
        manifest = result.result
        return manifest, get_adapter_by_type(manifest.metadata.adapter_type).config


@pytest.fixture(scope="module")
def render_project(tmp_path_factory: pytest.TempPathFactory) -> Any:
    env = {"EVAL_RENDER_QUESTION": "from env", "EVAL_RENDER_SET": "from env"}
    return parsed_project("evals_v2/projects/eval_render", tmp_path_factory.mktemp("render"), env)


@pytest.fixture(scope="module")
def spec_errors_project(tmp_path_factory: pytest.TempPathFactory) -> Any:
    return parsed_project("evals_v2/projects/eval_spec_errors", tmp_path_factory.mktemp("errors"))
