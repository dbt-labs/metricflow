"""The plugin's `ServerProcess`, over stand-in servers that follow the protocol, or don't."""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import Any

import pytest

# The plugin is only installed in its own environment: `task mfsql:test-dbt`.
server = pytest.importorskip("dbt_metricflow_sql.server")
client = pytest.importorskip("dbt_metricflow_sql.client")

logger = logging.getLogger(__name__)


def _python(script: str) -> list[str]:
    return [sys.executable, "-c", script]


def _start(tmp_path: Path, script: str) -> Any:
    """A `ServerProcess` running `script`; typed `Any`, as the workspace can't see the plugin."""
    return server.ServerProcess(
        _python(script), tmp_path, "shop", log=tmp_path / "server.log", cwd=tmp_path
    )


def test_ignores_other_output_and_stops_a_server_ignoring_stdin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(server, "_STOP_TIMEOUT_SECONDS", 0.5)
    process = _start(
        tmp_path,
        "import json, time\n"
        "print('starting up', flush=True)\n"
        "print(json.dumps({'note': 'not an address'}), flush=True)\n"
        "print(json.dumps({'port': 4321}), flush=True)\n"
        "time.sleep(60)\n",
    )

    assert process.url == "http://127.0.0.1:4321"
    process.stop()
    assert process._process.returncode is not None  # noqa: SLF001


def test_server_that_never_listens(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(server, "_START_TIMEOUT_SECONDS", 0.5)
    monkeypatch.setattr(server, "_STOP_TIMEOUT_SECONDS", 0.5)

    with pytest.raises(client.MetricFlowError, match=r"didn't start in 0\.5s"):
        _start(tmp_path, "import sys, time; print('loading', file=sys.stderr); time.sleep(60)")


def test_command_that_doesnt_exist(tmp_path: Path) -> None:
    with pytest.raises(client.MetricFlowError, match="couldn't run the server"):
        server.ServerProcess(
            ["no-such-metricflow-server"],
            tmp_path,
            "shop",
            log=tmp_path / "server.log",
            cwd=tmp_path,
        )
