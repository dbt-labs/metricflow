"""Running dbt projects, with the plugin running metricflow-sql's server."""

from __future__ import annotations

import json
import logging
import re
import selectors
import shutil
import socket
import sys
import threading
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from metricflow_sql.server import serve

logger = logging.getLogger(__name__)

PROJECTS = Path(__file__).parent


def server_command(*args: str) -> list[str]:
    """The `metricflow_server` command running metricflow-sql's server with `args`."""
    return [sys.executable, "-m", serve.__name__, *args]


def copy_project(name: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """
    A copy of project `name` to build, as dbt writes `target/` and `logs/` into the project, in
    the working directory. The profile's DuckDB path is made absolute: dbt and DuckDB keep
    databases open for the process, and a relative path can reach another test's.
    """
    project = Path(shutil.copytree(PROJECTS / name, tmp_path / name))
    profiles = project / "profiles.yml"
    # `path: shop.duckdb` becomes `path: /tmp/.../shop/shop.duckdb`.
    profiles.write_text(
        re.sub(r"(?m)^(\s*path:\s*)([^/\s]\S*)$", rf"\g<1>{project}/\g<2>", profiles.read_text())
    )
    monkeypatch.chdir(project)
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    return project


def invoke(project: Path, *args: str, dbt_vars: Mapping[str, Any] | None = None) -> Any:
    """Runs the dbt command `args` on `project`, returning dbt's `dbtRunnerResult`."""
    # dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
    dbt_main = pytest.importorskip("dbt.cli.main")
    vars_args = ["--vars", json.dumps(dict(dbt_vars))] if dbt_vars else []
    return dbt_main.dbtRunner().invoke(
        [*args, "--project-dir", str(project), "--profiles-dir", str(project), *vars_args]
    )


@contextmanager
def serving_http(server: ThreadingHTTPServer) -> Generator[None]:
    """Serve a test's HTTP requests until its context exits."""
    # Wake the selector directly at teardown, even if the test sent no requests.
    wake, stop = socket.socketpair()
    with server, wake, stop, selectors.DefaultSelector() as selector:
        selector.register(server, selectors.EVENT_READ)
        selector.register(wake, selectors.EVENT_READ)
        # The selector waits for connections. handle_request only dispatches them.
        server.timeout = 0

        def serve() -> None:
            while True:
                for key, _ in selector.select():
                    if key.fileobj is wake:
                        return
                    server.handle_request()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.sendall(b"\0")
            thread.join(timeout=10)
            assert not thread.is_alive(), "the test HTTP server did not stop"


@contextmanager
def stand_in(
    responses: Sequence[dict[str, Any] | tuple[int, dict[str, Any]]],
) -> Generator[tuple[str, list[dict[str, Any]]], None, None]:
    """
    A server answering each POST or GET with the next of `responses`, a body or its status and
    body, keeping each request's method, path, headers and body.
    """
    requests: list[dict[str, Any]] = []
    # Concurrent requests each take the next response, as they're answered on threads of their own.
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length)
            body = json.loads(raw) if raw else None
            with lock:
                requests.append(
                    {
                        "method": self.command,
                        "path": self.path,
                        "headers": self.headers,
                        "body": body,
                    }
                )
                index = len(requests) - 1
            response: dict[str, Any] | tuple[int, dict[str, Any]] = (
                responses[index]
                if index < len(responses)
                else (500, {"detail": f"the stand-in has no response for request {index + 1}"})
            )
            status, reply = response if isinstance(response, tuple) else (200, response)
            encoded = json.dumps(reply).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        do_GET = do_POST

        def log_message(self, format: str, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", requests
    finally:
        server.shutdown()
        server.server_close()
