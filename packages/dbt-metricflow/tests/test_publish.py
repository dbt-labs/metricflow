"""`dbt run` and `dbt build` ending by publishing the project's bundle, over a stand-in server."""

from __future__ import annotations

import io
import json
import logging
import threading
import zipfile
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from select import select
from socket import socketpair
from typing import Any, NamedTuple
from uuid import UUID

import pytest

from tests.utils import copy_project, invoke

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
plugin = pytest.importorskip("dbt_metricflow_sql.plugin")

logger = logging.getLogger(__name__)

PUBLISH = "operation.shop.metricflow-publish"
CATALOG_HEADER = plugin.client.CATALOG_HEADER
PROFILE_HEADER = plugin.client.PROFILE_HEADER
# The headers carrying a publisher's credentials, and the environment and profile it publishes to.
CREDENTIAL_HEADERS = (
    "Authorization",
    CATALOG_HEADER,
    PROFILE_HEADER,
    plugin.PROJECT_HEADER,
    plugin.IDENTITY_HEADER,
)


@pytest.fixture(autouse=True)
def _no_publish_credentials(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keeps a token exported in a developer's shell, or a dbt Cloud job's, and the developer's
    own dbt Cloud configuration, out of the tests."""
    monkeypatch.delenv(plugin.PUBLISH_TOKEN_ENV, raising=False)
    monkeypatch.delenv(plugin.PROJECT_ID_ENV, raising=False)
    for name in (
        plugin.JOB_RUN_ENV,
        plugin.JOB_TOKEN_ENV,
        plugin.JOB_URL_ENV,
        plugin.JOB_PULL_REQUEST_ENV,
        plugin.CLOUD_CLI_CONTEXT_ENV,
        plugin.IDENTITY_JWT_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", tmp_path / "no-dbt-cloud" / "dbt_cloud.yml")


# The shop project's schema, which names its environment unless `metricflow_publish_env` does.
SCHEMA = "main"


class _Request(NamedTuple):
    """A request the stand-in server received."""

    method: str
    # Without the query.
    path: str
    # The credential headers it carried, by name.
    credentials: dict[str, str]


class _StandInServer:
    """
    Answers the bundle API as a MetricFlow server does, keeping what it's sent. `redirects`, by
    the path of a request, answer it with a redirect, `(status, location)`, instead. A publish's
    response names its catalog, as dbt Cloud's server does: the one the request named, else
    `default_catalog`, if set.
    """

    def __init__(
        self,
        redirects: Mapping[str, tuple[int, str]] | None = None,
        default_catalog: str | None = None,
        refresh_status: int = 202,
        truncate_refresh: bool = False,
    ) -> None:
        self.archives: list[bytes] = []
        self.refreshes: list[Any] = []
        self.requests: list[_Request] = []
        self.redirects: Mapping[str, tuple[int, str]] = redirects or {}
        self.version = 0
        server = self

        class Handler(BaseHTTPRequestHandler):
            def _record(self, method: str, path: str) -> None:
                credentials = {
                    name: self.headers[name] for name in CREDENTIAL_HEADERS if name in self.headers
                }
                server.requests.append(_Request(method, path, credentials))

            def _read(self) -> bytes:
                return self.rfile.read(int(self.headers["Content-Length"]))

            def _reply(
                self,
                status: int,
                body: dict[str, Any],
                headers: Mapping[str, str] | None = None,
                *,
                truncate: bool = False,
            ) -> None:
                content = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(content)))
                for name, value in (headers or {}).items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(content[:-1] if truncate else content)

            def _redirected(self, path: str) -> bool:
                """Answers with `path`'s redirect, if it has one."""
                if path not in server.redirects:
                    return False
                status, location = server.redirects[path]
                self.send_response(status)
                self.send_header("Location", location)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return True

            def do_GET(self) -> None:
                # Not in the API: urllib follows a 302 to a `POST` with a `GET`, so this records
                # one.
                self._record("GET", self.path)
                self._reply(404, {"message": "no such route"})

            def do_POST(self) -> None:
                self._record("POST", self.path)
                body = self._read()
                if self._redirected(self.path):
                    return
                if self.path == "/api/v1/bundles/uploads":
                    self._reply(
                        200,
                        {
                            "ref": "ref1",
                            "url": f"{server.url}/upload/ref1?X-Amz-Signature=secret",
                            "method": "PUT",
                            "headers": {"Content-Type": "application/zip"},
                            "expires_at": "2099-01-01T00:00:00Z",
                        },
                    )
                elif self.path == "/api/v1/indexes/refresh":
                    server.refreshes.append(json.loads(body))
                    self._reply(
                        refresh_status,
                        {"status": "accepted"}
                        if refresh_status == 202
                        else {"message": "indexer unavailable"},
                        truncate=truncate_refresh,
                    )
                else:
                    self._reply(404, {"message": "no such route"})

            def do_PUT(self) -> None:
                path = self.path.split("?")[0]
                self._record("PUT", path)
                body = self._read()
                if self._redirected(path):
                    return
                if path.startswith("/api/v1/bundles/"):
                    # Publishing the uploaded bundle.
                    assert json.loads(body) == {"ref": "ref1"}
                    server.version += 1
                    catalog = self.headers.get(CATALOG_HEADER) or default_catalog
                    self._reply(
                        200,
                        {
                            "name": path.rsplit("/", 1)[1],
                            "changed": True,
                            "version": server.version,
                            "sha": "x",
                            "upserted": 1,
                            "deleted": 0,
                        },
                        {} if catalog is None else {CATALOG_HEADER: catalog},
                    )
                else:
                    # The upload itself.
                    server.archives.append(body)
                    self._reply(200, {})

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.host = f"127.0.0.1:{self._http.server_address[1]}"
        self.url = f"http://{self.host}"

    @contextmanager
    def running(self) -> Generator[_StandInServer, None, None]:
        stop_reader, stop_writer = socketpair()
        with self._http, stop_reader, stop_writer:
            # The default serve_forever shutdown poll adds up to half a second per stop.
            def serve() -> None:
                while stop_reader not in select([self._http, stop_reader], [], [])[0]:
                    self._http.handle_request()

            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            try:
                yield self
            finally:
                stop_writer.sendall(b"\0")
                thread.join()


def _run_results(project: Path) -> dict[str, dict[str, Any]]:
    """What dbt recorded of the run, by unique id: `target/run_results.json`."""
    document = json.loads((project / "target" / "run_results.json").read_text())
    return {entry["unique_id"]: entry for entry in document["results"]}


def _published_files(server: _StandInServer) -> dict[str, bytes]:
    (archive,) = server.archives
    with zipfile.ZipFile(io.BytesIO(archive)) as published:
        return {name: published.read(name) for name in published.namelist()}


@pytest.mark.parametrize("command", ["build", "run"])
def test_a_run_ends_by_publishing_the_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        result = invoke(project, command, dbt_vars={"metricflow_publish_url": server.url})

    assert result.success, result.exception
    # The environment is the target's schema.
    assert server.requests == [
        ("POST", "/api/v1/bundles/uploads", {CATALOG_HEADER: SCHEMA}),
        ("PUT", "/upload/ref1", {}),
        ("PUT", "/api/v1/bundles/shop", {CATALOG_HEADER: SCHEMA}),
    ]
    # What it sent is the bundle dbt wrote to the target path.
    written = project / "target" / "metricflow"
    assert _published_files(server) == {
        path.relative_to(written).as_posix(): path.read_bytes()
        for path in written.rglob("*")
        if path.is_file()
    }
    # The publish is recorded in the run's results, last, as a hook is.
    results = _run_results(project)
    assert results[PUBLISH]["status"] == "success"
    assert results[PUBLISH]["message"] == f"published `shop` version 1 to catalog `{SCHEMA}`"
    assert list(results)[-1] == PUBLISH


def test_it_sends_the_token_environment_and_profile_to_the_server_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, " tok_secret ")

    with _StandInServer().running() as server:
        result = invoke(
            project,
            "build",
            dbt_vars={
                "metricflow_publish_url": server.url,
                "metricflow_publish_env": " alice/feature-x ",
                "metricflow_publish_profile": " alice-dev ",
            },
        )

    assert result.success, result.exception
    credentials = {
        "Authorization": "Bearer tok_secret",
        CATALOG_HEADER: "alice/feature-x",
        PROFILE_HEADER: "alice-dev",
    }
    # The upload goes to the store, which mustn't see the credentials.
    assert [request.credentials for request in server.requests] == [credentials, {}, credentials]


def _set_environment(project: Path, value: str) -> None:
    """Sets the project's `metricflow_publish_env` var, as `dbt_project.yml` would."""
    with (project / "dbt_project.yml").open("a") as settings:
        settings.write(f"\nvars:\n  metricflow_publish_env: {json.dumps(value)}\n")


@pytest.mark.parametrize(
    ("target", "expected"),
    [("dev", "alice/feature-x"), ("prod", "prod")],
)
def test_the_environment_is_rendered_so_it_can_follow_the_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, target: str, expected: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _add_target(project, "prod")
    _set_environment(
        project, "{{ 'prod' if target.name == 'prod' else env_var('METRICFLOW_PUBLISH_ENV') }}"
    )
    monkeypatch.setenv("METRICFLOW_PUBLISH_ENV", "alice/feature-x")

    with _StandInServer().running() as server:
        result = invoke(
            project, "build", "--target", target, dbt_vars={"metricflow_publish_url": server.url}
        )

    assert result.success, result.exception
    sent = [request.credentials.get(CATALOG_HEADER) for request in server.requests]
    assert sent == [expected, None, expected]
    assert _run_results(project)[PUBLISH]["message"] == (
        f"published `shop` version 1 to catalog `{expected}`"
    )


@pytest.mark.parametrize("var", [plugin.ENVIRONMENT_VAR, plugin.PROFILE_VAR])
def test_a_var_that_is_not_a_header_value_fails_the_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, var: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        result = invoke(
            project, "build", dbt_vars={"metricflow_publish_url": server.url, var: "pr\nod"}
        )

    assert not result.success
    published = _run_results(project)[PUBLISH]
    assert published["status"] == "error"
    assert var in published["message"]
    assert server.requests == []


@pytest.mark.parametrize(
    ("url", "allowed"),
    [
        ("https://metricflow.example.com", True),
        ("http://localhost:8080", True),
        ("http://LOCALHOST:8080", True),
        ("http://127.0.0.1:8080", True),
        ("http://127.0.0.2", True),
        ("http://[::1]:8080", True),
        ("http://metricflow.example.com", False),
        ("http://localhost.example.com", False),
        # Names that resolve to loopback, which the plugin never resolves.
        ("http://localtest.me", False),
        ("http://localhost.", False),
        ("http://0.0.0.0:8080", False),
        ("ftp://localhost", False),
    ],
)
def test_the_token_goes_only_to_https_or_loopback(url: str, allowed: bool) -> None:
    assert plugin._may_receive_token(url) is allowed  # noqa: SLF001


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost"])
def test_the_token_goes_to_http_on_this_machine(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, host: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_secret")

    with _StandInServer().running() as server:
        url = server.url.replace("127.0.0.1", host)
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": url})

    assert result.success, result.exception
    assert server.requests[0].credentials == {
        "Authorization": "Bearer tok_secret",
        CATALOG_HEADER: SCHEMA,
    }


def test_the_token_is_not_sent_over_http_to_another_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_secret")

    with _StandInServer().running() as server:
        # A name that resolves to loopback, e.g. through a hosts file, isn't this machine's to the
        # plugin.
        url = server.url.replace("127.0.0.1", "localtest.me")
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": url})

    assert not result.success
    published = _run_results(project)[PUBLISH]
    assert published["status"] == "error"
    assert plugin.PUBLISH_TOKEN_ENV in published["message"]
    assert "secret" not in published["message"]
    assert server.requests == []


def test_without_an_environment_it_names_the_default_catalog_the_server_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer(default_catalog="prod").running() as server:
        # Blank, rather than unset, which would name the target's schema.
        result = invoke(
            project,
            "build",
            dbt_vars={"metricflow_publish_url": server.url, "metricflow_publish_env": ""},
        )

    assert result.success, result.exception
    assert [request.credentials for request in server.requests] == [{}, {}, {}]
    assert _run_results(project)[PUBLISH]["message"] == (
        "published `shop` version 1 to catalog `prod`"
    )


# The requests of a publish, in order, as far as a redirect lets it go.
_PUBLISH_REQUESTS = [("POST", "/api/v1/bundles/uploads"), ("PUT", "/upload/ref1")]


@pytest.mark.parametrize(
    ("redirected", "status", "location"),
    [
        # The server's `POST`, as a gateway in front of it answers.
        (0, 302, "/stolen"),
        # The upload's `PUT`, as S3 answers one for a bucket in another region.
        (1, 307, "/stolen?X-Amz-Signature=secret"),
    ],
    ids=["server", "upload"],
)
def test_a_redirect_is_not_followed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, redirected: int, status: int, location: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_secret")
    elsewhere = _StandInServer()
    _, path = _PUBLISH_REQUESTS[redirected]
    server = _StandInServer(redirects={path: (status, f"{elsewhere.url}{location}")})

    with elsewhere.running(), server.running():
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": server.url})

    assert not result.success
    published = _run_results(project)[PUBLISH]
    assert published["status"] == "error"
    # Named by its host: a `Location` can carry a signature.
    assert elsewhere.host in published["message"]
    assert "/stolen" not in published["message"]
    assert "secret" not in published["message"]
    sent = [(request.method, request.path) for request in server.requests]
    assert sent == _PUBLISH_REQUESTS[: redirected + 1]
    # Nothing reached the redirect's host, so neither did the token.
    assert elsewhere.requests == []


def test_a_token_that_is_not_a_header_value_fails_the_publish_without_being_shown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    # As pasted from a wrapped line.
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_\nsecret")

    with _StandInServer().running() as server:
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": server.url})

    assert not result.success
    published = _run_results(project)[PUBLISH]
    assert published["status"] == "error"
    assert plugin.PUBLISH_TOKEN_ENV in published["message"]
    assert "secret" not in published["message"]
    assert "tok_" not in published["message"]
    assert server.requests == []


def test_it_sends_no_credentials_that_are_not_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _set_environment(project, "{{ env_var('MISSING', '') }}")
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "")

    with _StandInServer().running() as server:
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": server.url})

    assert result.success, result.exception
    assert [request.credentials for request in server.requests] == [{}, {}, {}]


def test_it_publishes_though_the_run_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "orders.sql").write_text("SELECT * FROM table_that_does_not_exist")

    with _StandInServer().running() as server:
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": server.url})

    # The run fails, and still publishes: the semantics don't wait on every model building.
    assert not result.success
    results = _run_results(project)
    assert results["model.shop.orders"]["status"] == "error"
    assert results["model.shop.revenue_by_plan"]["status"] == "skipped"
    assert results[PUBLISH]["status"] == "success"
    assert len(server.archives) == 1


def test_a_failed_publish_fails_the_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    result = invoke(project, "build", dbt_vars={"metricflow_publish_url": "http://127.0.0.1:1"})

    assert not result.success
    results = _run_results(project)
    assert results[PUBLISH]["status"] == "error"
    assert "MetricFlow: unreachable at http://127.0.0.1:1" in results[PUBLISH]["message"]
    # What the run built stays built.
    assert results["model.shop.revenue_by_plan"]["status"] == "success"


def test_nothing_is_published_without_a_url(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    result = invoke(project, "build")

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)


@pytest.mark.parametrize("command", ["test", "seed", "compile"])
def test_only_run_and_build_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    # Something for `dbt seed` and `dbt test` to run, as they do nothing for a project without.
    (project / "seeds").mkdir()
    (project / "seeds" / "colors.csv").write_text("id,color\n1,red\n")
    (project / "tests").mkdir()
    (project / "tests" / "no_rows.sql").write_text("SELECT 1 WHERE FALSE")

    with _StandInServer().running() as server:
        result = invoke(project, command, dbt_vars={"metricflow_publish_url": server.url})

    assert result.success, result.exception
    if command != "compile":
        assert _run_results(project), "the command ran nodes"
    assert server.requests == []


def _set_publish_url(project: Path, value: str) -> None:
    """Sets the project's `metricflow_publish_url` var, as `dbt_project.yml` would."""
    with (project / "dbt_project.yml").open("a") as settings:
        settings.write(f"\nvars:\n  metricflow_publish_url: {json.dumps(value)}\n")


def _add_target(project: Path, name: str) -> None:
    """Adds a target of its own, with a DuckDB database of its own, to the project's profile."""
    with (project / "profiles.yml").open("a") as profiles:
        profiles.write(f"    {name}:\n      type: duckdb\n      path: {project}/{name}.duckdb\n")


@pytest.mark.parametrize("url", ["", "   "])
def test_a_blank_url_publishes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, url: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    result = invoke(project, "build", dbt_vars={"metricflow_publish_url": url})

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)


def test_a_malformed_url_fails_the_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    result = invoke(project, "build", dbt_vars={"metricflow_publish_url": "localhost:8080"})

    assert not result.success
    results = _run_results(project)
    assert results[PUBLISH]["status"] == "error"
    assert "invalid URL `localhost:8080`" in results[PUBLISH]["message"]


def test_the_url_can_come_from_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _set_publish_url(project, "{{ env_var('METRICFLOW_URL', '') }}")

    # Without the variable, as in development, nothing is published.
    assert invoke(project, "build").success
    assert PUBLISH not in _run_results(project)

    with _StandInServer().running() as server:
        monkeypatch.setenv("METRICFLOW_URL", server.url)
        result = invoke(project, "build")

    assert result.success, result.exception
    assert _run_results(project)[PUBLISH]["status"] == "success"
    assert len(server.archives) == 1


def test_it_can_publish_from_the_production_target_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _add_target(project, "prod")
    _set_publish_url(project, "{{ env_var('METRICFLOW_URL') if target.name == 'prod' else '' }}")

    with _StandInServer().running() as server:
        monkeypatch.setenv("METRICFLOW_URL", server.url)
        assert invoke(project, "build").success  # The default target, dev.
        assert PUBLISH not in _run_results(project)
        assert server.archives == []

        result = invoke(project, "build", "--target", "prod")

    assert result.success, result.exception
    assert _run_results(project)[PUBLISH]["status"] == "success"
    assert len(server.archives) == 1


@pytest.mark.parametrize("switch", [False, "false", "{{ target.name == 'prod' }}"])
def test_the_switch_can_turn_off_publishing_to_a_url(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, switch: Any
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        result = invoke(
            project,
            "build",
            dbt_vars={"metricflow_publish_url": server.url, "metricflow_publish": switch},
        )

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)
    assert server.requests == []


def test_a_switch_that_is_not_a_boolean_fails_the_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    result = invoke(project, "build", dbt_vars={"metricflow_publish": "sometimes"})

    assert not result.success
    published = _run_results(project)[PUBLISH]
    assert published["status"] == "error"
    assert plugin.PUBLISH_VAR in published["message"]


def test_publishing_without_a_url_needs_dbt_cloud_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    result = invoke(project, "build", dbt_vars={"metricflow_publish": True})

    assert not result.success
    published = _run_results(project)[PUBLISH]
    assert published["status"] == "error"
    assert plugin.PUBLISH_URL_VAR in published["message"]
    assert (
        "Download it from the dbt platform, in your profile settings under CLI, and save it as "
        f"{plugin.DBT_CLOUD_CONFIG}"
    ) in published["message"]


def _write_dbt_cloud_config(monkeypatch: pytest.MonkeyPatch, path: Path, text: str) -> None:
    path.write_text(text)
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", path)


_DBT_CLOUD_CONFIG = """\
version: "1"
context:
  active-host: "ab123.us1.dbt.com"
  active-project: "1"
projects:
  - project-name: "Analytics"
    project-id: "1"
    account-id: "7"
    account-host: "ab123.us1.dbt.com"
    token-name: "cloud-cli"
    token-value: "tok_active"
  - project-name: "Shop"
    project-id: "2"
    account-id: "7"
    account-host: "ab123.us1.dbt.com"
    token-name: "cloud-cli"
    token-value: "tok_shop"
"""


@pytest.mark.parametrize(
    ("block", "token"),
    [
        # The file's active project.
        (None, "tok_active"),
        # The project `dbt_project.yml` names, as a number or a string.
        ("project-id: 2", "tok_shop"),
        ('project-id: "2"', "tok_shop"),
    ],
    ids=["active", "number", "string"],
)
def test_without_a_url_it_publishes_to_the_dbt_cloud_semantic_layer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, block: str | None, token: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    if block is not None:
        with (project / "dbt_project.yml").open("a") as settings:
            settings.write(f"\ndbt-cloud:\n  {block}\n")
    _write_dbt_cloud_config(monkeypatch, tmp_path / "dbt_cloud.yml", _DBT_CLOUD_CONFIG)
    hosts: list[str] = []

    with _StandInServer().running() as server:

        def semantic_layer_url(account_host: str) -> str:
            hosts.append(plugin._semantic_layer_host(account_host))  # noqa: SLF001
            return server.url

        monkeypatch.setattr(plugin, "_semantic_layer_url", semantic_layer_url)
        result = invoke(project, "build", dbt_vars={"metricflow_publish": True})

    assert result.success, result.exception
    assert hosts == ["ab123.semantic-layer.us1.dbt.com"]
    credentials = {"Authorization": f"Bearer {token}", CATALOG_HEADER: SCHEMA}
    if block is not None:
        # The project `dbt_project.yml` names goes too, for servers that still need it.
        credentials[plugin.PROJECT_HEADER] = "2"
    assert [request.credentials for request in server.requests] == [credentials, {}, credentials]


def test_the_environment_token_wins_over_dbt_cloud_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _write_dbt_cloud_config(monkeypatch, tmp_path / "dbt_cloud.yml", _DBT_CLOUD_CONFIG)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_exported")

    with _StandInServer().running() as server:
        monkeypatch.setattr(plugin, "_semantic_layer_url", lambda account_host: server.url)
        result = invoke(project, "build", dbt_vars={"metricflow_publish": True})

    assert result.success, result.exception
    assert server.requests[0].credentials["Authorization"] == "Bearer tok_exported"


def test_the_dbt_cloud_token_goes_only_to_the_semantic_layer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _write_dbt_cloud_config(monkeypatch, tmp_path / "dbt_cloud.yml", _DBT_CLOUD_CONFIG)

    with _StandInServer().running() as server:
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": server.url})

    assert result.success, result.exception
    assert all("Authorization" not in request.credentials for request in server.requests)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("projects: [", "failed"),
        ("version: '1'\nprojects: []\ncontext:\n  active-project: '1'\n", "no project 1"),
        ("version: '1'\nprojects: []\n", "active project"),
    ],
    ids=["malformed", "no-such-project", "no-project"],
)
def test_dbt_cloud_configuration_it_cannot_use_fails_the_publish_without_being_shown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str, expected: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _write_dbt_cloud_config(monkeypatch, tmp_path / "dbt_cloud.yml", f"# tok_secret\n{text}")

    result = invoke(project, "build", dbt_vars={"metricflow_publish": True})

    assert not result.success
    published = _run_results(project)[PUBLISH]
    assert published["status"] == "error"
    assert expected in published["message"]
    assert "tok_secret" not in published["message"]


@pytest.mark.parametrize(
    ("account_host", "expected"),
    [
        ("cloud.getdbt.com", "semantic-layer.cloud.getdbt.com"),
        ("emea.dbt.com", "semantic-layer.emea.dbt.com"),
        ("au.dbt.com", "semantic-layer.au.dbt.com"),
        ("ab123.us1.dbt.com", "ab123.semantic-layer.us1.dbt.com"),
        ("https://AB123.us1.dbt.com/", "ab123.semantic-layer.us1.dbt.com"),
        ("dev-barak.dev.dbt.com", "dev-barak.semantic-layer.dev.dbt.com"),
    ],
)
def test_the_semantic_layer_host_follows_the_account_host(account_host: str, expected: str) -> None:
    assert plugin._semantic_layer_host(account_host) == expected  # noqa: SLF001


@pytest.mark.parametrize("account_host", ["", "localhost", "evil.com/path", "a b.dbt.com"])
def test_an_account_host_that_is_not_a_host_name_is_refused(account_host: str) -> None:
    with pytest.raises(plugin.MetricFlowError):
        plugin._semantic_layer_host(account_host)  # noqa: SLF001


def _name_dbt_cloud_project(project: Path, project_id: int) -> None:
    with (project / "dbt_project.yml").open("a") as settings:
        settings.write(f"\ndbt-cloud:\n  project-id: {project_id}\n")


def test_it_publishes_automatically_to_the_project_dbt_project_yml_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _name_dbt_cloud_project(project, 2)
    _write_dbt_cloud_config(monkeypatch, tmp_path / "dbt_cloud.yml", _DBT_CLOUD_CONFIG)

    with _StandInServer().running() as server:
        monkeypatch.setattr(plugin, "_semantic_layer_url", lambda account_host: server.url)
        # No var at all.
        result = invoke(project, "build")

    assert result.success, result.exception
    assert _run_results(project)[PUBLISH]["status"] == "success"
    assert server.requests[0].credentials["Authorization"] == "Bearer tok_shop"


def test_it_does_not_publish_automatically_to_the_active_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _write_dbt_cloud_config(monkeypatch, tmp_path / "dbt_cloud.yml", _DBT_CLOUD_CONFIG)

    with _StandInServer().running() as server:
        monkeypatch.setattr(plugin, "_semantic_layer_url", lambda account_host: server.url)
        result = invoke(project, "build")

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)
    assert server.requests == []


def test_the_switch_turns_off_publishing_automatically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _name_dbt_cloud_project(project, 2)
    _write_dbt_cloud_config(monkeypatch, tmp_path / "dbt_cloud.yml", _DBT_CLOUD_CONFIG)

    with _StandInServer().running() as server:
        monkeypatch.setattr(plugin, "_semantic_layer_url", lambda account_host: server.url)
        result = invoke(project, "build", dbt_vars={"metricflow_publish": False})

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)
    assert server.requests == []


@pytest.mark.parametrize("unreachable", [True, False], ids=["unreachable", "unknown-project"])
def test_a_failed_automatic_publish_warns_without_failing_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unreachable: bool
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _name_dbt_cloud_project(project, 2 if unreachable else 3)
    _write_dbt_cloud_config(monkeypatch, tmp_path / "dbt_cloud.yml", _DBT_CLOUD_CONFIG)
    monkeypatch.setattr(plugin, "_semantic_layer_url", lambda account_host: "http://127.0.0.1:1")

    result = invoke(project, "build")

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)
    # A warning in dbt's log.
    log = (project / "logs" / "dbt.log").read_text()
    assert plugin.PUBLISH_VAR in log
    assert ("unreachable" if unreachable else "no project 3") in log


def _dbtsl_publish(project: Path, *args: str, dbt_vars: Mapping[str, Any] | None = None) -> int:
    """Runs `dbtsl publish` on `project`, as its console script would, returning its exit code."""
    cli = pytest.importorskip("dbt_metricflow_sql.cli")
    vars_args = ["--vars", json.dumps(dict(dbt_vars))] if dbt_vars else []
    return int(
        cli.main(
            [
                "publish",
                "--project-dir",
                str(project),
                "--profiles-dir",
                str(project),
                *args,
                *vars_args,
            ]
        )
    )


def test_dbtsl_publish_publishes_without_building_anything(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_secret")

    with _StandInServer().running() as server:
        # Though publishing is off for runs.
        code = _dbtsl_publish(
            project,
            dbt_vars={"metricflow_publish_url": server.url, "metricflow_publish": False},
        )

    assert code == 0
    credentials = {"Authorization": "Bearer tok_secret", CATALOG_HEADER: SCHEMA}
    assert server.requests == [
        ("POST", "/api/v1/bundles/uploads", credentials),
        ("PUT", "/upload/ref1", {}),
        ("PUT", "/api/v1/bundles/shop", credentials),
    ]
    # What it sent is the bundle the parse wrote.
    written = project / "target" / "metricflow"
    assert _published_files(server) == {
        path.relative_to(written).as_posix(): path.read_bytes()
        for path in written.rglob("*")
        if path.is_file()
    }
    # Nothing ran.
    assert not (project / "target" / "run_results.json").exists()


def test_dbtsl_publish_passes_its_other_arguments_to_dbt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _add_target(project, "prod")
    _set_environment(project, "{{ 'prod' if target.name == 'prod' else target.schema }}")

    with _StandInServer().running() as server:
        code = _dbtsl_publish(
            project, "--target", "prod", dbt_vars={"metricflow_publish_url": server.url}
        )

    assert code == 0
    assert server.requests[0].credentials == {CATALOG_HEADER: "prod"}


def test_dbtsl_publish_fails_if_it_cannot_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    code = _dbtsl_publish(project, dbt_vars={"metricflow_publish_url": "http://127.0.0.1:1"})

    assert code == 1
    assert "MetricFlow: unreachable at http://127.0.0.1:1" in capsys.readouterr().err


def test_dbtsl_publish_fails_if_the_project_does_not_parse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    code = _dbtsl_publish(project, "--target", "no_such_target")

    assert code == 1


@pytest.mark.parametrize(
    ("block", "environment", "expected"),
    [
        # A number in YAML, as an id is likely to be written, or a string.
        ("project-id: 160", {}, "160"),
        ('project-id: "160"', {}, "160"),
        # dbt renders the block, so it can read the environment.
        ("project-id: \"{{ env_var('SHOP_PROJECT_ID') }}\"", {"SHOP_PROJECT_ID": "160"}, "160"),
        # The environment variable, which dbt Cloud's job runs set, wins.
        ("project-id: 160", {plugin.PROJECT_ID_ENV: " 7 "}, "7"),
        # A block without the project.
        ("defer-env-id: 5", {plugin.PROJECT_ID_ENV: "7"}, "7"),
    ],
    ids=["number", "string", "rendered", "environment-wins", "no-project-in-block"],
)
def test_it_sends_the_project_alongside_the_catalog_for_servers_that_still_need_it(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    block: str,
    environment: Mapping[str, str],
    expected: str,
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    with (project / "dbt_project.yml").open("a") as settings:
        settings.write(f"\ndbt-cloud:\n  {block}\n")
    for name, value in environment.items():
        monkeypatch.setenv(name, value)

    with _StandInServer().running() as server:
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": server.url})

    assert result.success, result.exception
    sent = {CATALOG_HEADER: SCHEMA, plugin.PROJECT_HEADER: expected}
    assert [request.credentials for request in server.requests] == [sent, {}, sent]


@pytest.mark.parametrize("project_id", ["abc", "0", "-3", "1.5", "１６０"])  # noqa: RUF001
def test_a_project_id_that_is_not_a_positive_integer_fails_the_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, project_id: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    monkeypatch.setenv(plugin.PROJECT_ID_ENV, project_id)

    with _StandInServer().running() as server:
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": server.url})

    assert not result.success
    published = _run_results(project)[PUBLISH]
    assert published["status"] == "error"
    assert plugin.PROJECT_ID_ENV in published["message"]
    assert server.requests == []


# The token dbt Cloud gives a job's run, URL-encoded as it is in `SL_HMAC_AUTH_TOKEN`.
JOB_TOKEN = "103%3A1762455600000+" + "ab" * 32


def _in_dbt_cloud_job(monkeypatch: pytest.MonkeyPatch, v2_url: str) -> None:
    """Sets what dbt Cloud gives a deployment job's run."""
    monkeypatch.setenv(plugin.JOB_RUN_ENV, "287")
    monkeypatch.setenv(plugin.JOB_TOKEN_ENV, JOB_TOKEN)
    monkeypatch.setenv(plugin.JOB_URL_ENV, v2_url)


@pytest.mark.parametrize("command", ["build", "run"])
def test_a_dbt_cloud_job_publishes_to_v2_with_no_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    # A token for other dbt tools, which the job's own token wins over.
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, "tok_other")

    with _StandInServer(default_catalog="prod").running() as server:
        _in_dbt_cloud_job(monkeypatch, server.url)
        result = invoke(project, command)

    assert result.success, result.exception
    # The run's own token, and no environment or profile: the server picks the linked one.
    credentials = {"Authorization": f"Bearer {JOB_TOKEN}"}
    assert server.requests == [
        ("POST", "/api/v1/bundles/uploads", credentials),
        ("PUT", "/upload/ref1", {}),
        ("PUT", "/api/v1/bundles/shop", credentials),
        ("POST", "/api/v1/indexes/refresh", credentials),
    ]
    (refresh,) = server.refreshes
    assert set(refresh) == {"invocation_id"}
    assert UUID(refresh["invocation_id"]).version == 4
    results = _run_results(project)
    assert results[PUBLISH]["status"] == "success"
    assert results[PUBLISH]["message"] == "published `shop` version 1 to catalog `prod`"


@pytest.mark.parametrize(
    ("status", "truncate", "error"),
    [(502, False, "indexer unavailable"), (202, True, "IncompleteRead")],
)
def test_a_refresh_failure_leaves_the_dbt_build_and_publish_successful(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    status: int,
    truncate: bool,
    error: str,
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer(refresh_status=status, truncate_refresh=truncate).running() as server:
        _in_dbt_cloud_job(monkeypatch, server.url)
        result = invoke(project, "build")

    assert result.success, result.exception
    assert _run_results(project)[PUBLISH]["status"] == "success"
    assert server.requests[-1].path == "/api/v1/indexes/refresh"
    assert f"could not request document index refresh: {error}" in capsys.readouterr().out


def test_a_dbt_cloud_job_publishes_over_http_to_its_in_cluster_address() -> None:
    target = plugin._PublishTarget(  # noqa: SLF001
        "http://metricflow-server-v2.prod.svc.cluster.local:80", JOB_TOKEN, job=True
    )

    assert plugin._token_headers(target) == {"Authorization": f"Bearer {JOB_TOKEN}"}  # noqa: SLF001


def test_a_dbt_cloud_job_publishes_to_the_default_environment_whatever_the_vars_say(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer(default_catalog="prod").running() as server:
        _in_dbt_cloud_job(monkeypatch, server.url)
        result = invoke(
            project,
            "build",
            dbt_vars={"metricflow_publish_env": "alice", "metricflow_publish_profile": "alice-dev"},
        )

    assert result.success, result.exception
    assert server.requests[0].credentials == {"Authorization": f"Bearer {JOB_TOKEN}"}


def test_a_dbt_cloud_job_whose_run_failed_does_not_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "orders.sql").write_text("SELECT * FROM table_that_does_not_exist")

    with _StandInServer().running() as server:
        _in_dbt_cloud_job(monkeypatch, server.url)
        result = invoke(project, "build")

    assert not result.success
    assert PUBLISH not in _run_results(project)
    assert server.requests == []
    assert "not publishing" in (project / "logs" / "dbt.log").read_text()


def test_a_pull_requests_ci_run_does_not_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        _in_dbt_cloud_job(monkeypatch, server.url)
        monkeypatch.setenv(plugin.JOB_PULL_REQUEST_ENV, "42")
        result = invoke(project, "build")

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)
    assert server.requests == []


@pytest.mark.parametrize("missing", ["JOB_RUN_ENV", "JOB_TOKEN_ENV", "JOB_URL_ENV"])
def test_without_all_of_what_dbt_cloud_gives_a_job_nothing_is_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        _in_dbt_cloud_job(monkeypatch, server.url)
        monkeypatch.delenv(getattr(plugin, missing))
        result = invoke(project, "build")

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)
    assert server.requests == []


def test_the_switch_turns_off_a_dbt_cloud_jobs_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        _in_dbt_cloud_job(monkeypatch, server.url)
        result = invoke(project, "build", dbt_vars={"metricflow_publish": False})

    assert result.success, result.exception
    assert server.requests == []


def test_a_url_var_wins_over_a_dbt_cloud_jobs_v2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as v2, _StandInServer().running() as named:
        _in_dbt_cloud_job(monkeypatch, v2.url)
        result = invoke(project, "build", dbt_vars={"metricflow_publish_url": named.url})

    assert result.success, result.exception
    assert v2.requests == []
    assert len(named.archives) == 1
    # Not the job's token: that's only for dbt Cloud's own v2.
    assert "Authorization" not in named.requests[0].credentials


def test_a_dbt_cloud_job_that_cannot_reach_v2_warns_without_failing_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _in_dbt_cloud_job(monkeypatch, "http://127.0.0.1:1")

    result = invoke(project, "build")

    assert result.success, result.exception
    assert PUBLISH not in _run_results(project)
    assert plugin.PUBLISH_VAR in (project / "logs" / "dbt.log").read_text()


IDENTITY_JWT = "eyJ.developer.jwt"


def _in_dbt_cloud_cli(monkeypatch: pytest.MonkeyPatch, v2_url: str) -> None:
    """Sets what dbt Cloud's CLI gives a developer's run."""
    monkeypatch.setenv(plugin.CLOUD_CLI_CONTEXT_ENV, plugin.CLOUD_CLI_CONTEXT)
    monkeypatch.setenv(plugin.JOB_TOKEN_ENV, JOB_TOKEN)
    monkeypatch.setenv(plugin.JOB_URL_ENV, v2_url)
    monkeypatch.setenv(plugin.IDENTITY_JWT_ENV, IDENTITY_JWT)


@pytest.mark.parametrize("command", ["build", "run"])
def test_a_dbt_cloud_cli_run_publishes_as_its_user_to_their_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        _in_dbt_cloud_cli(monkeypatch, server.url)
        result = invoke(project, command, dbt_vars={"metricflow_publish_profile": "alice-dev"})

    assert result.success, result.exception
    # The run's token, the user's identity, and the environment and profile a local publish names.
    credentials = {
        "Authorization": f"Bearer {JOB_TOKEN}",
        plugin.IDENTITY_HEADER: IDENTITY_JWT,
        CATALOG_HEADER: SCHEMA,
        PROFILE_HEADER: "alice-dev",
    }
    assert server.requests == [
        ("POST", "/api/v1/bundles/uploads", credentials),
        ("PUT", "/upload/ref1", {}),
        ("PUT", "/api/v1/bundles/shop", credentials),
    ]
    assert "MetricFlow: published `shop` version 1" in (project / "logs" / "dbt.log").read_text()


def test_a_dbt_cloud_cli_run_publishes_as_it_parses_before_any_node_builds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "orders.sql").write_text("SELECT * FROM table_that_does_not_exist")

    with _StandInServer().running() as server:
        _in_dbt_cloud_cli(monkeypatch, server.url)
        result = invoke(project, "build")

    # The run fails on its model, after publishing; there's no publish result at its end.
    assert not result.success
    assert len(server.archives) == 1
    assert PUBLISH not in _run_results(project)


def test_a_dbt_cloud_cli_parse_doesnt_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        _in_dbt_cloud_cli(monkeypatch, server.url)
        result = invoke(project, "parse")

    assert result.success, result.exception
    assert server.requests == []


@pytest.mark.parametrize(
    "missing", ["CLOUD_CLI_CONTEXT_ENV", "JOB_TOKEN_ENV", "JOB_URL_ENV", "IDENTITY_JWT_ENV"]
)
def test_without_all_of_what_dbt_cloud_cli_gives_a_run_nothing_is_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)

    with _StandInServer().running() as server:
        _in_dbt_cloud_cli(monkeypatch, server.url)
        monkeypatch.delenv(getattr(plugin, missing))
        result = invoke(project, "build")

    assert result.success, result.exception
    assert server.requests == []


def test_a_dbt_cloud_cli_publish_that_fails_only_warns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _in_dbt_cloud_cli(monkeypatch, "http://127.0.0.1:1")

    result = invoke(project, "build")

    assert result.success, result.exception
    assert plugin.PUBLISH_VAR in (project / "logs" / "dbt.log").read_text()


def test_a_required_dbt_cloud_cli_publish_that_fails_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    _in_dbt_cloud_cli(monkeypatch, "http://127.0.0.1:1")

    result = invoke(project, "build", dbt_vars={"metricflow_publish": True})

    assert not result.success
