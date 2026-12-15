"""`dbtsl query`, `explain`, `search` and `get-objects`, on a stand-in server, or `--local`."""

from __future__ import annotations

import json
import logging
import sys
import threading
import urllib.parse
from collections.abc import Generator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, NamedTuple

import pytest

from tests.utils import copy_project, invoke, server_command

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
plugin = pytest.importorskip("dbt_metricflow_sql.plugin")
cli = pytest.importorskip("dbt_metricflow_sql.cli")

logger = logging.getLogger(__name__)

TRINO_CATALOG_HEADER = plugin.client.TRINO_CATALOG_HEADER
DIALECT_HEADER = plugin.client.DIALECT_HEADER
# The headers a reading command may send the server.
SENT_HEADERS = (
    "Authorization",
    TRINO_CATALOG_HEADER,
    "X-Trino-User",
    plugin.PROJECT_HEADER,
    DIALECT_HEADER,
)
# The shop project's target's dialect, which its queries are written in.
DIALECT = "duckdb"
# The shop project's schema, which names its environment unless `metricflow_publish_env` does.
SCHEMA = "main"
QUERY = "SELECT customer.plan, AGG(revenue) AS revenue FROM sales GROUP BY ALL ORDER BY 1"


@pytest.fixture(autouse=True)
def _no_credentials(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keeps a developer's token and dbt Cloud configuration out of the tests."""
    monkeypatch.delenv(plugin.PUBLISH_TOKEN_ENV, raising=False)
    monkeypatch.delenv(plugin.PROJECT_ID_ENV, raising=False)
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", tmp_path / "no-dbt-cloud" / "dbt_cloud.yml")


class _Request(NamedTuple):
    method: str
    path: str
    headers: dict[str, str]
    body: str


class _StandInServer:
    """
    Answers as dbt Cloud's MetricFlow server does, keeping what it's sent. A query's first response
    names a `nextUri` on another host, which a client mustn't send its credentials to. A statement
    in `rejected_dialect` is answered with 400, as the server answers an unknown dialect.
    """

    def __init__(self, query_error: str | None = None, rejected_dialect: str | None = None) -> None:
        self.requests: list[_Request] = []
        server = self

        class Handler(BaseHTTPRequestHandler):
            def _record(self, method: str) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                server.requests.append(
                    _Request(
                        method,
                        self.path,
                        {name: self.headers[name] for name in SENT_HEADERS if name in self.headers},
                        self.rfile.read(length).decode(),
                    )
                )

            def _reply(self, status: int, body: dict[str, Any]) -> None:
                content = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            def do_POST(self) -> None:
                self._record("POST")
                if self.path == "/v1/statement":
                    if (
                        rejected_dialect is not None
                        and self.headers.get(DIALECT_HEADER) == rejected_dialect
                    ):
                        self._reply(
                            400,
                            {
                                "message": f"Invalid {DIALECT_HEADER}: Unknown dialect {rejected_dialect!r}"
                            },
                        )
                    elif query_error is not None:
                        self._reply(200, {"id": "q1", "error": {"message": query_error}})
                    elif server.requests[-1].body.startswith("EXPLAIN "):
                        self._reply(
                            200,
                            {
                                "id": "q2",
                                "columns": [{"name": "Compiled SQL", "type": "varchar"}],
                                "data": [["SELECT\n  1"]],
                            },
                        )
                    else:
                        # Still running: the rows come with a later page.
                        self._reply(
                            200,
                            {
                                "id": "q1",
                                "nextUri": "http://elsewhere.invalid/v1/statement/executing/q1?page=0",
                            },
                        )
                else:
                    self._reply(404, {"message": "no such route"})

            def do_GET(self) -> None:
                self._record("GET")
                parts = urllib.parse.urlsplit(self.path)
                params = urllib.parse.parse_qs(parts.query)
                if parts.path == "/v1/statement/executing/q1":
                    page = int(params["page"][0])
                    self._reply(
                        200,
                        {
                            "id": "q1",
                            "columns": [
                                {"name": "plan", "type": "varchar"},
                                {"name": "revenue", "type": "decimal(10,2)"},
                            ],
                            "data": [["free", "5.00"]] if page == 0 else [["pro", "51.50"]],
                            **(
                                {"nextUri": f"/v1/statement/executing/q1?page={page + 1}"}
                                if page == 0
                                else {}
                            ),
                        },
                    )
                elif parts.path == "/v1/search":
                    self._reply(
                        200,
                        {
                            "results": [
                                {
                                    "id": "p:sales",
                                    "type": "Page",
                                    "section": ["Sales", "Revenue"],
                                    "text": "Revenue is\nwhat customers paid.",
                                    "score": 2.0,
                                },
                                # Only pages carry text.
                                {
                                    "id": "f:main:sales:revenue",
                                    "type": "Metric",
                                    "label": "Revenue",
                                    "description": None,
                                    "parent": "t:main:sales",
                                    "score": 1.0,
                                },
                            ]
                        },
                    )
                elif parts.path == "/v1/objects":
                    self._reply(
                        200,
                        {
                            "objects": {
                                key: ({"id": key, "type": "Page"} if key == "p:sales" else None)
                                for key in params["id"]
                            }
                        },
                    )
                else:
                    self._reply(404, {"message": "no such route"})

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._http.server_address[1]}"

    @contextmanager
    def running(self) -> Generator[_StandInServer, None, None]:
        thread = threading.Thread(target=self._http.serve_forever, daemon=True)
        thread.start()
        try:
            yield self
        finally:
            self._http.shutdown()
            thread.join(timeout=10)


def _dbtsl(project: Path, *args: str, dbt_vars: dict[str, Any] | None = None) -> int:
    """Runs `dbtsl` on `project`, as its console script would, returning its exit code."""
    vars_args = ["--vars", json.dumps(dbt_vars)] if dbt_vars else []
    return int(
        cli.main([*args, "--project-dir", str(project), "--profiles-dir", str(project), *vars_args])
    )


def test_query_runs_on_the_server_following_each_next_uri_to_it_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_secret")

    with _StandInServer().running() as server:
        code = _dbtsl(project, "query", QUERY, dbt_vars={"metricflow_publish_url": server.url})

    assert code == 0
    assert capsys.readouterr().out.splitlines() == [
        "plan | revenue",
        "-----+--------",
        "free |    5.00",
        "pro  |   51.50",
        "(2 rows)",
    ]
    sent = {
        "Authorization": "Bearer tok_secret",
        TRINO_CATALOG_HEADER: SCHEMA,
        "X-Trino-User": "dbtsl",
        DIALECT_HEADER: DIALECT,
    }
    assert server.requests == [
        ("POST", "/v1/statement", sent, QUERY),
        ("GET", "/v1/statement/executing/q1?page=0", sent, ""),
        ("GET", "/v1/statement/executing/q1?page=1", sent, ""),
    ]


def test_a_failed_query_fails_with_its_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer(query_error="Unknown table `sales`").running() as server:
        code = _dbtsl(project, "query", QUERY, dbt_vars={"metricflow_publish_url": server.url})

    assert code == 1
    assert capsys.readouterr().err == "MetricFlow: Unknown table `sales`\n"


def test_the_environment_var_names_the_catalog_and_a_blank_one_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        for environment in ("env_42", ""):
            dbt_vars = {"metricflow_publish_url": server.url, plugin.ENVIRONMENT_VAR: environment}
            assert _dbtsl(project, "explain", "SELECT 1", dbt_vars=dbt_vars) == 0

    named, unnamed = server.requests
    assert named.headers == {
        TRINO_CATALOG_HEADER: "env_42",
        "X-Trino-User": "dbtsl",
        DIALECT_HEADER: DIALECT,
    }
    assert unnamed.headers == {"X-Trino-User": "dbtsl", DIALECT_HEADER: DIALECT}


@pytest.mark.parametrize(
    ("args", "expected"),
    [((), DIALECT), (("--dialect", "trino"), "trino"), (("--dialect", "BigQuery"), "bigquery")],
)
def test_queries_are_sent_in_the_targets_dialect_unless_dialect_overrides_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, args: tuple[str, ...], expected: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        dbt_vars = {"metricflow_publish_url": server.url}
        assert _dbtsl(project, "explain", *args, "SELECT 1", dbt_vars=dbt_vars) == 0
        assert _dbtsl(project, "query", *args, "SELECT 1", dbt_vars=dbt_vars) == 0

    assert {request.headers[DIALECT_HEADER] for request in server.requests} == {expected}


def test_an_unknown_dialect_fails_with_the_servers_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer(rejected_dialect="bigqury").running() as server:
        dbt_vars = {"metricflow_publish_url": server.url}
        code = _dbtsl(project, "query", "--dialect", "bigqury", "SELECT 1", dbt_vars=dbt_vars)

    assert code == 1
    assert (
        capsys.readouterr().err
        == f"MetricFlow: Invalid {DIALECT_HEADER}: Unknown dialect 'bigqury'\n"
    )
    # Sent as given: the server checks it.
    (request,) = server.requests
    assert request.headers[DIALECT_HEADER] == "bigqury"


def test_explain_asks_the_server_to_explain_the_query(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        code = _dbtsl(project, "explain", QUERY, dbt_vars={"metricflow_publish_url": server.url})

    assert code == 0
    assert capsys.readouterr().out == "SELECT\n  1\n"
    (request,) = server.requests
    assert request == (
        "POST",
        "/v1/statement",
        {TRINO_CATALOG_HEADER: SCHEMA, "X-Trino-User": "dbtsl", DIALECT_HEADER: DIALECT},
        f"EXPLAIN {QUERY}",
    )


def test_query_prints_an_explain_as_a_table_and_explain_prints_its_sql(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        dbt_vars = {"metricflow_publish_url": server.url}
        queried = _dbtsl(project, "query", f"EXPLAIN {QUERY}", dbt_vars=dbt_vars)
        queried_output = capsys.readouterr().out
        explained = _dbtsl(project, "explain", QUERY, dbt_vars=dbt_vars)
        explained_output = capsys.readouterr().out

    assert (queried, explained) == (0, 0)
    assert queried_output.splitlines() == [
        "Compiled SQL",
        "------------",
        "SELECT",
        "  1",
        "(1 row)",
    ]
    assert explained_output == "SELECT\n  1\n"
    # Both asked the server the same.
    assert [request.body for request in server.requests] == [f"EXPLAIN {QUERY}"] * 2


def test_search_prints_each_hit_on_a_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        code = _dbtsl(
            project,
            "search",
            "return",
            "rate",
            "--limit",
            "5",
            dbt_vars={"metricflow_publish_url": server.url},
        )

    assert code == 0
    assert capsys.readouterr().out.splitlines() == [
        "id                   | type   | label   | section         | text",
        "---------------------+--------+---------+-----------------+--------------------------------",
        "p:sales              | Page   |         | Sales > Revenue | Revenue is what customers paid.",
        # The server sends text only for pages.
        "f:main:sales:revenue | Metric | Revenue |                 |",
        "(2 results)",
    ]
    (request,) = server.requests
    assert request.path == "/v1/search?q=return+rate&limit=5"


def test_get_objects_prints_them_and_fails_for_one_that_does_not_exist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        code = _dbtsl(
            project,
            "get-objects",
            "p:sales",
            "p:nothing",
            dbt_vars={"metricflow_publish_url": server.url},
        )

    assert code == 1
    output = capsys.readouterr()
    assert json.loads(output.out) == {
        "p:sales": {"id": "p:sales", "type": "Page"},
        "p:nothing": None,
    }
    assert output.err == "MetricFlow: no object p:nothing\n"
    (request,) = server.requests
    assert request.path == "/v1/objects?id=p%3Asales&id=p%3Anothing"


def test_remote_commands_read_the_config_without_parsing_the_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "broken.sql").write_text("SELECT {{ 1 +")

    with _StandInServer().running() as server:
        dbt_vars = {"metricflow_publish_url": server.url}
        remote = _dbtsl(project, "search", "revenue", dbt_vars=dbt_vars)
        assert not (project / "target").exists()
        local = _dbtsl(project, "search", "--local", "revenue", dbt_vars=dbt_vars)

    assert (remote, local) == (0, 1)
    assert "p:sales" in capsys.readouterr().out
    assert [request.path for request in server.requests] == ["/v1/search?q=revenue&limit=10"]


def test_remote_commands_render_vars_as_dbt_does(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        monkeypatch.setenv("SHOP_METRICFLOW_URL", server.url)
        dbt_vars = {
            "metricflow_publish_url": "{{ env_var('SHOP_METRICFLOW_URL') }}",
            plugin.ENVIRONMENT_VAR: "{{ target.name }}_env",
        }
        code = _dbtsl(project, "get-objects", "p:sales", dbt_vars=dbt_vars)

    assert code == 0
    (request,) = server.requests
    assert request.headers[TRINO_CATALOG_HEADER] == "dev_env"


def test_a_remote_command_with_an_unknown_target_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    code = _dbtsl(project, "search", "revenue", "--target", "nope")

    assert code == 1
    assert "nope" in capsys.readouterr().err


def test_an_unknown_argument_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with pytest.raises(SystemExit) as exited:
        _dbtsl(project, "query", QUERY, "--threads", "4")

    assert exited.value.code == 2


def test_local_commands_read_the_project_and_run_on_the_warehouse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    # A publish URL that would fail anything sent to it.
    dbt_vars = {
        "metricflow_server": server_command(),
        "metricflow_publish_url": "http://127.0.0.1:1",
    }
    built = invoke(project, "build", dbt_vars={**dbt_vars, "metricflow_publish": False})
    assert built.success, built.exception
    capsys.readouterr()

    assert _dbtsl(project, "query", "--local", QUERY, dbt_vars=dbt_vars) == 0
    assert capsys.readouterr().out.splitlines() == [
        "plan | revenue",
        "-----+--------",
        "free |    5.00",
        "pro  |   51.50",
        "(2 rows)",
    ]

    assert _dbtsl(project, "explain", "--local", QUERY, dbt_vars=dbt_vars) == 0
    assert 'FROM "shop"."main"."orders"' in capsys.readouterr().out

    # As `dbtsl eval` gives its own vars to the commands its agents run, which add their own to
    # them. Without the eval's `metricflow_server`, no server would run: no sidecar is installed.
    monkeypatch.setenv("DBTSL_EVAL_VARS", json.dumps(dbt_vars))
    monkeypatch.setitem(sys.modules, "metricflow_sql_sidecar", None)
    assert _dbtsl(project, "explain", "--local", QUERY) == 0
    assert 'FROM "shop"."main"."orders"' in capsys.readouterr().out
    assert _dbtsl(project, "explain", "--local", QUERY, dbt_vars={"region": "emea"}) == 0
    assert 'FROM "shop"."main"."orders"' in capsys.readouterr().out
    monkeypatch.delenv("DBTSL_EVAL_VARS")

    assert _dbtsl(project, "search", "--local", "customers", "paid", dbt_vars=dbt_vars) == 0
    assert "p:sales | Page | Sales" in capsys.readouterr().out

    assert _dbtsl(project, "get-objects", "--local", "p:sales", dbt_vars=dbt_vars) == 0
    assert json.loads(capsys.readouterr().out)["p:sales"]["label"] == "Sales"


def test_a_local_explain_query_prints_the_compiled_sql_without_running_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    dbt_vars = {"metricflow_server": server_command()}

    # Nothing is built, so running the query would fail.
    code = _dbtsl(project, "query", "--local", f"EXPLAIN {QUERY}", dbt_vars=dbt_vars)

    assert code == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[:3] == ["Compiled SQL", "-" * len(max(lines[2:-1], key=len)), "SELECT"]
    assert '  FROM "shop"."main"."orders" AS "orders"' in "\n".join(lines)
    assert lines[-1] == "(1 row)"


# BigQuery's `DATE_TRUNC(date, part)`, whose bare `YEAR` DuckDB, the target's dialect, reads as a
# column.
BIGQUERY_DATE_TRUNC = (
    "SELECT DATE_TRUNC(d, YEAR) AS year FROM (SELECT CAST('2024-05-01' AS DATE) AS d) AS t"
)


def test_a_local_explain_reads_the_sql_in_the_dialect_named(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    dbt_vars = {"metricflow_server": server_command()}

    read_as_bigquery = _dbtsl(
        project,
        "explain",
        "--local",
        "--dialect",
        "bigquery",
        BIGQUERY_DATE_TRUNC,
        dbt_vars=dbt_vars,
    )
    assert read_as_bigquery == 0
    # Compiled to DuckDB's, the target's.
    assert "DATE_TRUNC('YEAR'" in capsys.readouterr().out

    assert _dbtsl(project, "explain", "--local", BIGQUERY_DATE_TRUNC, dbt_vars=dbt_vars) == 1
    assert "Column 'year' could not be resolved" in capsys.readouterr().err

    unknown = _dbtsl(
        project, "explain", "--local", "--dialect", "bigqury", "SELECT 1", dbt_vars=dbt_vars
    )
    assert unknown == 1
    assert capsys.readouterr().err.startswith(
        "MetricFlow: Invalid `input_dialect`: Unknown dialect 'bigqury'"
    )


def test_a_local_query_the_warehouse_rejects_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    dbt_vars = {"metricflow_server": server_command()}

    # Nothing is built, so the warehouse has no `orders`.
    code = _dbtsl(project, "query", "--local", QUERY, dbt_vars=dbt_vars)

    assert code == 1
    assert "orders" in capsys.readouterr().err


def _without_profile(project: Path) -> None:
    """As dbt Cloud's CLI's users have no `profiles.yml`."""
    (project / "profiles.yml").unlink()


@pytest.mark.parametrize(
    "args",
    [("query", QUERY), ("explain", "SELECT 1"), ("search", "revenue"), ("get-objects", "p:sales")],
    ids=lambda args: args[0],
)
def test_remote_commands_run_without_a_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, args: tuple[str, str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _without_profile(project)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_secret")

    with _StandInServer().running() as server:
        code = _dbtsl(project, *args, dbt_vars={"metricflow_publish_url": server.url})

    assert code == 0
    # No target, so no catalog: the server's default environment.
    assert all(TRINO_CATALOG_HEADER not in request.headers for request in server.requests)
    assert all(
        request.headers["Authorization"] == "Bearer tok_secret" for request in server.requests
    )


def test_without_a_profile_queries_are_in_the_servers_dialect_unless_dialect_names_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _without_profile(project)

    with _StandInServer().running() as server:
        dbt_vars = {"metricflow_publish_url": server.url, plugin.ENVIRONMENT_VAR: "alice"}
        assert _dbtsl(project, "explain", "SELECT 1", dbt_vars=dbt_vars) == 0
        assert (
            _dbtsl(project, "explain", "--dialect", "snowflake", "SELECT 1", dbt_vars=dbt_vars) == 0
        )

    plain, named = server.requests
    assert DIALECT_HEADER not in plain.headers
    assert named.headers[DIALECT_HEADER] == "snowflake"
    # The var still names the environment.
    assert {plain.headers[TRINO_CATALOG_HEADER], named.headers[TRINO_CATALOG_HEADER]} == {"alice"}


def test_without_a_profile_a_local_command_still_needs_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _without_profile(project)

    assert _dbtsl(project, "query", "--local", QUERY) == 1


@pytest.mark.parametrize("eval_vars", ["{unclosed", "[1, 2]"])
def test_eval_vars_that_arent_a_mapping_are_ignored(
    eval_vars: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A command run under `dbtsl eval` keeps its own args when the eval's vars can't be read."""
    from dbt_metricflow_sql import eval_vars as module  # noqa: PLC0415

    monkeypatch.setenv(module.EVAL_VARS_ENV, eval_vars)
    args = ["--target", "dev", "--vars", "{region: emea}"]
    assert module.with_eval_vars(args) == args
