"""Tests `metricflow-serve convert-legacy-yaml` migrations on whole dbt projects, verifies output files and the bundle
is the same as `legacy.py` would produce.

Each case is a directory of `convert_legacy_yaml/`: `input/` is a dbt project's files with MetricFlow v1
YAML, and `output/` is its YAML and SQL files once migrated. The test adds `dbt_project.yml` and
`profiles.yml` to both. To add a case, add its `input/`, and record its `output/` with
`--overwrite-fixtures`.
"""

from __future__ import annotations

import dataclasses
import shutil
from pathlib import Path
from typing import Any

import pytest

from metricflow_sql.converters import legacy_yaml
from metricflow_sql.objects.dataset import Column
from metricflow_sql.schemas.bundle import Bundle, load_bundle
from tests.utils import invoke, server_command

pytest.importorskip("dbt.cli.main")
semantics = pytest.importorskip("dbt_metricflow_sql.semantics")

CASES = Path(__file__).parent / "convert_legacy_yaml"
# The schema file of the objects several v1 files share.
SHARED = Path("models") / "legacy_shared_v2.yml"
_SUFFIXES = (".yml", ".yaml", ".sql")
# The directories dbt writes into a project it runs on.
_DBT_DIRECTORIES = ("target", "logs")
PROJECT_YAML = Path("dbt_project.yml")
PROFILES_YAML = Path("profiles.yml")
_PROJECT = """\
name: shop
version: "1.0"
profile: shop
config-version: 2
"""
# The relations the semantics name are in the DuckDB file's catalog, `shop`.
_PROFILES = """\
shop:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: {path}
"""


@pytest.mark.parametrize(
    "case", sorted(path for path in CASES.iterdir() if path.is_dir()), ids=lambda path: path.name
)
def test_convert_legacy_yaml(
    case: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, overwrite: bool
) -> None:
    # arrange
    v1_project = _create_project(case / "input", tmp_path / "v1", monkeypatch)
    v2_project = _create_project(case / "input", tmp_path / "v2", monkeypatch)

    # act
    v1_parse = invoke(
        v1_project,
        "parse",
        dbt_vars={"metricflow_convert_legacy": True, "metricflow_server": server_command()},
    )
    v1_objects = _get_legacy_objects(v1_project)

    legacy_yaml.main([str(v2_project), str(v2_project / SHARED), "--dialect", "duckdb"])
    v2_parse = invoke(v2_project, "parse", dbt_vars={"metricflow_server": server_command()})

    # assert
    assert v1_parse.success, v1_parse.exception
    assert v2_parse.success, v2_parse.exception

    output = case / "output"
    files = _get_files(v2_project)
    if overwrite:
        _write_files(output, files)
    else:
        assert files == _get_files(output)

    v2_objects = _drop_inherited_docs(_get_legacy_objects(v2_project), v1_objects)
    assert v2_objects == v1_objects


def _create_project(source: Path, directory: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """
    Copies `source` to `directory`, adds the dbt project and its profile, and changes into it.
    Returns `directory`.

    The profile's DuckDB path is absolute: dbt and DuckDB keep databases open for the process, and
    a relative path can reach another test's.
    """
    shutil.copytree(source, directory)
    (directory / PROJECT_YAML).write_text(_PROJECT)
    (directory / PROFILES_YAML).write_text(_PROFILES.format(path=directory / "shop.duckdb"))
    monkeypatch.chdir(directory)
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    return directory


def _get_files(directory: Path) -> dict[Path, str]:
    """
    Returns: path of a YAML or SQL file in `directory`, relative to it -> the file's text. Leaves
    out the files dbt writes when it runs, and the project and profile the test adds.
    """
    return {
        path.relative_to(directory): path.read_text()
        for path in sorted(directory.rglob("*"))
        if path.is_file()
        and path.suffix in _SUFFIXES
        and path.relative_to(directory).parts[0] not in _DBT_DIRECTORIES
        and path.relative_to(directory) not in {PROJECT_YAML, PROFILES_YAML}
    }


def _write_files(directory: Path, files: dict[Path, str]) -> None:
    """Replaces `directory` with `files`, which is: path relative to it -> the file's text."""
    shutil.rmtree(directory, ignore_errors=True)
    for path, text in files.items():
        (directory / path).parent.mkdir(parents=True, exist_ok=True)
        (directory / path).write_text(text)


def _drop_inherited_docs(migrated: dict[str, Any], expected: dict[str, Any]) -> dict[str, Any]:
    """
    Returns `migrated`, the objects by id, without the documentation `expected` doesn't have.

    A migrated dataset reads its model's columns from the model's documentation: all of them, their
    types, and descriptions the fields reading them inherit.
    """
    dropped = {}
    for key, obj in migrated.items():
        other = expected.get(key)
        if other is None and isinstance(obj, Column):
            continue
        kept = obj
        if isinstance(kept, Column) and isinstance(other, Column) and other.datatype is None:
            kept = dataclasses.replace(kept, datatype=None)
        if other is not None and getattr(other, "description", "") is None:
            kept = dataclasses.replace(kept, description=None)
        dropped[key] = kept
    return dropped


def _get_legacy_objects(project: Path) -> dict[str, Any]:
    """Returns the objects of the project's bundle in the `legacy` namespace, by id."""
    bundle = Bundle.from_directory(project / "target" / "metricflow")
    return {obj.id.text(): obj for obj in load_bundle(bundle) if ":legacy:" in obj.id.text()}
