"""`dbt parse` converting a project's legacy semantics, and `metricflow_convert_legacy`."""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path

import pytest

from metricflow_sql.schemas.bundle import Bundle, load_bundle
from tests.utils import copy_project, invoke, server_command

logger = logging.getLogger(__name__)

pytest.importorskip("dbt.cli.main")
semantics = pytest.importorskip("dbt_metricflow_sql.semantics")
plugin = pytest.importorskip("dbt_metricflow_sql.plugin")

# Legacy semantics of the shop's orders, named like the v2 semantics it declares: the dataset
# `orders`, the entity `customer` and the metric `revenue`, which the `legacy` namespace keeps apart.
LEGACY_YAML = """
semantic_models:
  - name: orders
    model: ref('orders')
    defaults:
      agg_time_dimension: ordered_at
    entities:
      - name: order
        type: primary
        expr: order_id
      - name: customer
        type: foreign
        expr: customer_id
    dimensions:
      - name: ordered_at
        type: time
        expr: CAST('2025-01-01' AS DATE)
        type_params:
          time_granularity: day
    measures:
      - name: revenue
        agg: sum
        expr: amount

metrics:
  - name: revenue
    type: simple
    type_params:
      measure: revenue

saved_queries:
  - name: order_totals
    query_params:
      metrics: [revenue]
"""

TIME_SPINE_SQL = "SELECT CAST('2025-01-01' AS DATE) AS date_day"
TIME_SPINE_YAML = """
models:
  - name: time_spine
    time_spine:
      standard_granularity_column: date_day
    columns:
      - name: date_day
        granularity: day
"""


# Converting legacy semantics, with metricflow-sql's own server command.
LEGACY_VARS = {"metricflow_convert_legacy": True, "metricflow_server": server_command()}
# A server command that fails.
FAILING = [sys.executable, "-c", "import sys; sys.exit('no converter here')"]
UNCONVERTED = "saved query 'order_totals': saved queries and exports aren't converted"
COULDNT_CONVERT = (
    "MetricFlow couldn't convert the project's MetricFlow v1 semantics, so MetricFlow v2 leaves "
    "them out: "
)
STOP_CONVERTING = "Set the `metricflow_convert_legacy` var to false to stop converting them."


def _project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "legacy.yml").write_text(LEGACY_YAML)
    (project / "models" / "time_spine.sql").write_text(TIME_SPINE_SQL)
    (project / "models" / "time_spine.yml").write_text(TIME_SPINE_YAML)
    return project


def _bundle(project: Path) -> Bundle:
    return Bundle.from_directory(project / "target" / "metricflow")


def test_parse_converts_legacy_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, monkeypatch)

    result = invoke(project, "parse", dbt_vars=LEGACY_VARS)

    assert result.success, result.exception
    # The server command converted the semantic manifest, a file in `target/`, into another.
    converted = project / "target" / "metricflow-legacy"
    assert {path.name for path in converted.iterdir()} == {
        "semantic_manifest.json",
        "fragment.json",
        "cache.json",
    }
    bundle = _bundle(project)
    fragment = json.loads(bundle.files[semantics.LEGACY_FRAGMENT])
    (constellation,) = fragment["constellations"]
    assert constellation["name"] == "legacy.metrics"
    assert [metric["expr"] for metric in constellation["metrics"]] == ["AGG(orders.msr_revenue)"]
    # The dataset's relation is the model's, as dbt resolves it.
    orders, spine = fragment["datasets"]
    assert orders["source"]["location"].endswith('"orders"')
    assert spine["source"]["location"].endswith('"time_spine"')
    # Each fragment of the bundle merges, the converted with the project's own.
    ids = {obj.id.text() for obj in load_bundle(bundle)}
    assert {
        "t:legacy:orders",
        "t:public:orders",
        "f:legacy:metrics:revenue",
        "f:public:sales:revenue",
        "p:sales",
    } <= ids
    assert UNCONVERTED in capsys.readouterr().out


def test_parse_converts_legacy_semantics_by_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, monkeypatch)

    result = invoke(project, "parse", dbt_vars={"metricflow_server": server_command()})

    assert result.success, result.exception
    assert semantics.LEGACY_FRAGMENT in _bundle(project).files
    out = capsys.readouterr().out
    assert UNCONVERTED in out
    assert COULDNT_CONVERT not in out


def test_parse_leaves_legacy_semantics_out_when_the_var_is_false(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, monkeypatch)

    # Switched off, parse runs no server command, so needs no sidecar.
    result = invoke(
        project,
        "parse",
        dbt_vars={"metricflow_convert_legacy": False, "metricflow_server": FAILING},
    )

    assert result.success, result.exception
    assert semantics.LEGACY_FRAGMENT not in _bundle(project).files
    assert not (project / "target" / "metricflow-legacy").exists()
    out = capsys.readouterr().out
    assert COULDNT_CONVERT not in out
    assert UNCONVERTED not in out


def test_parse_warns_when_the_conversion_fails_by_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, monkeypatch)

    result = invoke(project, "parse", dbt_vars={"metricflow_server": FAILING})

    assert result.success, result.exception
    assert semantics.LEGACY_FRAGMENT not in _bundle(project).files
    out = capsys.readouterr().out
    assert (
        COULDNT_CONVERT
        + "converting the legacy semantics failed with 1: no converter here. "
        + STOP_CONVERTING
    ) in out
    assert out.count(COULDNT_CONVERT) == 1
    # A failure isn't cached.
    assert not (project / "target" / "metricflow-legacy" / "cache.json").exists()


def test_parse_warns_how_to_get_a_server_when_theres_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, monkeypatch)
    # As if the `sidecar` extra weren't installed.
    monkeypatch.setitem(sys.modules, "metricflow_sql_sidecar", None)

    result = invoke(project, "parse")

    assert result.success, result.exception
    assert semantics.LEGACY_FRAGMENT not in _bundle(project).files
    out = capsys.readouterr().out
    assert COULDNT_CONVERT in out
    assert (
        "install dbt-metricflow-sql[sidecar], or set the `metricflow_server` var to the command "
        "that runs the MetricFlow server. " + STOP_CONVERTING
    ) in out


def test_parse_fails_when_the_conversion_does(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path, monkeypatch)

    result = invoke(project, "parse", dbt_vars={**LEGACY_VARS, "metricflow_server": FAILING})

    assert not result.success
    assert "converting the legacy semantics failed" in str(result.exception)
    assert "no converter here" in str(result.exception)


def test_parse_rejects_a_convert_legacy_that_isnt_a_boolean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path, monkeypatch)

    result = invoke(project, "parse", dbt_vars={"metricflow_convert_legacy": "sometimes"})

    assert not result.success
    assert "metricflow_convert_legacy" in str(result.exception)


# Runs metricflow-sql's server command, first appending its arguments to the file it's given.
RECORDING_SERVER = """
import runpy, sys
with open(sys.argv.pop(1), "a") as log:
    log.write(" ".join(sys.argv[1:2]) + "\\n")
runpy.run_module("metricflow_sql.server.serve", run_name="__main__", alter_sys=True)
"""


def _recording_server(tmp_path: Path) -> tuple[list[str], Path]:
    """A server command that records each time it runs, and the file it records them in."""
    script, log = tmp_path / "recording_server.py", tmp_path / "server_runs.log"
    script.write_text(RECORDING_SERVER)
    return [sys.executable, str(script), str(log)], log


def _runs(log: Path) -> list[str]:
    return log.read_text().splitlines() if log.exists() else []


def test_parse_reuses_the_conversion_while_the_semantics_dont_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, monkeypatch)
    command, log = _recording_server(tmp_path)

    first = invoke(project, "parse", dbt_vars={"metricflow_server": command})
    assert first.success, first.exception
    assert _runs(log) == ["convert-legacy"]
    fragment = _bundle(project).files[semantics.LEGACY_FRAGMENT]
    assert UNCONVERTED in capsys.readouterr().out

    second = invoke(project, "parse", dbt_vars={"metricflow_server": command})

    assert second.success, second.exception
    # The cached conversion, and its warnings again, without running the server.
    assert _runs(log) == ["convert-legacy"]
    assert _bundle(project).files[semantics.LEGACY_FRAGMENT] == fragment
    assert UNCONVERTED in capsys.readouterr().out


def test_parse_with_a_cached_conversion_doesnt_need_the_sidecar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path, monkeypatch)
    command, log = _recording_server(tmp_path)
    monkeypatch.setattr(plugin, "_server_command", lambda config: (command, None))
    first = invoke(project, "parse")
    assert first.success, first.exception
    fragment = _bundle(project).files[semantics.LEGACY_FRAGMENT]

    def unavailable(config: object) -> tuple[list[str], None]:
        raise plugin.MetricFlowError("unpacking metricflow-sql-sidecar's server failed")

    monkeypatch.setattr(plugin, "_server_command", unavailable)
    second = invoke(project, "parse")

    # The sidecar's command is found, and its payload unpacked, only when the conversion runs.
    assert second.success, second.exception
    assert _runs(log) == ["convert-legacy"]
    assert _bundle(project).files[semantics.LEGACY_FRAGMENT] == fragment


@pytest.mark.parametrize("repaired", [True, False])
def test_a_conversion_that_fails_runs_once_more_after_the_sidecar_is_repaired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, repaired: bool
) -> None:
    project = _project(tmp_path, monkeypatch)
    command, log = _recording_server(tmp_path)
    damaged = [sys.executable, "-c", "raise SystemExit(\"can't find '__main__' module\")"]
    installs = [damaged, command]
    monkeypatch.setattr(plugin, "_server_command", lambda config: (installs[0], None))
    repairs = []

    def repair() -> bool:
        repairs.append(installs.pop(0))
        return repaired

    monkeypatch.setattr(plugin, "_repaired_sidecar", repair)

    result = invoke(project, "parse")

    # A failed conversion only warns, so the parse succeeds either way.
    assert result.success, result.exception
    assert len(repairs) == 1
    assert _runs(log) == (["convert-legacy"] if repaired else [])


def test_the_var_s_command_is_never_repaired(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path, monkeypatch)
    repairs: list[None] = []
    monkeypatch.setattr(plugin, "_repaired_sidecar", lambda: bool(repairs.append(None)))

    result = invoke(
        project,
        "parse",
        dbt_vars={
            "metricflow_convert_legacy": True,
            "metricflow_server": [sys.executable, "-c", "raise SystemExit(1)"],
        },
    )

    # The explicit var makes a failed conversion fail the parse.
    assert not result.success
    assert repairs == []


def test_parse_converts_again_when_the_semantics_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path, monkeypatch)
    command, log = _recording_server(tmp_path)
    first = invoke(project, "parse", dbt_vars={"metricflow_server": command})
    assert first.success, first.exception
    legacy = project / "models" / "legacy.yml"
    legacy.write_text(LEGACY_YAML.replace("expr: amount", "expr: amount * 2"))

    second = invoke(project, "parse", dbt_vars={"metricflow_server": command})

    assert second.success, second.exception
    assert _runs(log) == ["convert-legacy", "convert-legacy"]
    fragment = json.loads(_bundle(project).files[semantics.LEGACY_FRAGMENT])
    (orders, _spine) = fragment["datasets"]
    assert "amount * 2" in json.dumps(orders)
