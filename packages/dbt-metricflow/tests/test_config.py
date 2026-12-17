"""`dbtsl config`'s commands, on a stand-in dbt Cloud and Semantic Layer."""

from __future__ import annotations

import json
import logging
import re
import threading
import urllib.parse
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, NamedTuple

import pytest
from dbt import tracking

from tests.utils import copy_project

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
plugin = pytest.importorskip("dbt_metricflow_sql.plugin")
cli = pytest.importorskip("dbt_metricflow_sql.cli")
sl_config = pytest.importorskip("dbt_metricflow_sql.sl_config")

logger = logging.getLogger(__name__)

ACCOUNT_ID = 42
TOKEN = "dbtc_token_secret"
# In every secret, to check none is ever printed.
SECRET = "SECRET_SENTINEL"
KEYFILE = {
    "type": "service_account",
    "project_id": "sa-project",
    "private_key_id": "key-1",
    "private_key": f"-----BEGIN PRIVATE KEY-----\n{SECRET}\n-----END PRIVATE KEY-----\n",
    "client_email": "analytics-sa@sa-project.iam.gserviceaccount.com",
    "client_id": "123",
    "auth_uri": "https://accounts.google.com/o/oauth2/auth",
    "token_uri": "https://oauth2.googleapis.com/token",
    "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
    "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/analytics-sa",
}
# The shop project's target and schema, which name its profile and environment by default.
TARGET = "dev"
SCHEMA = "main"
# A route of the account: a collection, e.g. `sl-profiles/1/logins/`, or an item in one.
_ROUTE = re.compile(
    rf"/api/(?:private|v3)/accounts/{ACCOUNT_ID}/(?P<collection>[a-z0-9/-]+?/)(?:(?P<id>[0-9]+)/)?"
)
_ENVIRONMENT = re.compile(
    r"/api/v1/environments(?:/(?P<name>[a-z0-9_]+)"
    r"(?:(?P<default>/default)|(?P<jobs>/jobs(?:/(?P<dbt_environment>[0-9]+))?))?)?"
)


@pytest.fixture(autouse=True)
def _no_credentials(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keeps a developer's token and dbt Cloud configuration out of the tests."""
    monkeypatch.delenv(plugin.PUBLISH_TOKEN_ENV, raising=False)
    monkeypatch.delenv(plugin.PROJECT_ID_ENV, raising=False)
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", tmp_path / "no-dbt-cloud" / "dbt_cloud.yml")
    # Retries without waiting.
    monkeypatch.setattr(sl_config, "_FIRST_RETRY_DELAY_SECONDS", 0.01)


class _Request(NamedTuple):
    method: str
    path: str
    authorization: str | None
    body: str


class _StandInCloud:
    """
    Answers as dbt Cloud's routes and the Semantic Layer's environment routes do, keeping what
    it's sent: names are unique in a collection, and secrets are never returned. Its first
    `stale_404s` requests to dbt Cloud answer 404, as a server not seeing the flag yet does.
    """

    def __init__(self) -> None:
        self.requests: list[_Request] = []
        self.stale_404s = 0
        # Statuses its next requests to dbt Cloud answer first, as a gateway whose backend is
        # starting or gone does, e.g. [502, 503].
        self.gateway_errors: list[int] = []
        self.page_size = 100
        # By collection, e.g. `sl-profiles/` or `groups/`, its items.
        self.items: dict[str, list[dict[str, Any]]] = {
            "groups/": [{"id": 7, "name": "Analysts"}],
            "service-tokens/": [{"id": 9, "name": "ci"}],
        }
        self.environments: list[dict[str, Any]] = []
        # The account's dbt environments, which may be linked to publish.
        self.publishing_dbt_environments = {103, 104}
        # Whether the environment routes answer 404, as a Semantic Layer not serving them does.
        self.environments_404 = False
        self._next_id = 100
        cloud = self

        class Handler(BaseHTTPRequestHandler):
            def _serve(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length).decode() if length else ""
                cloud.requests.append(
                    _Request(self.command, self.path, self.headers.get("Authorization"), body)
                )
                status, payload = cloud.answer(self.command, self.path, body)
                content = b"" if payload is None else json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

            do_GET = do_POST = do_PATCH = do_PUT = do_DELETE = _serve

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._http.server_address[1]}"

    def answer(self, method: str, path: str, body: str) -> tuple[int, Any]:
        parts = urllib.parse.urlsplit(path)
        environment = _ENVIRONMENT.fullmatch(parts.path)
        if environment is not None and self.environments_404:
            return 404, {"detail": "Not Found"}
        if environment is not None:
            if environment["jobs"]:
                dbt_environment = environment["dbt_environment"]
                return self._link_jobs(
                    method,
                    environment["name"],
                    None if dbt_environment is None else int(dbt_environment),
                )
            return self._environment(method, environment["name"], bool(environment["default"]))
        route = _ROUTE.fullmatch(parts.path)
        if route is None:
            return 404, {"message": "no such route"}
        if self.stale_404s > 0:
            self.stale_404s -= 1
            return 404, {"status": {"code": 404, "user_message": "Not found"}, "data": None}
        if self.gateway_errors:
            return self.gateway_errors.pop(0), None
        items = self.items.setdefault(route["collection"], [])
        if route["id"] is not None:
            matches = [item for item in items if str(item["id"]) == route["id"]]
            if not matches:
                return 404, {"status": {"code": 404}, "data": None}
            if method == "DELETE":
                items.remove(matches[0])
                return 200, {"data": None}
            if method == "PATCH":
                matches[0].update(json.loads(body))
            return 200, {"data": _shown(matches[0])}
        if method == "GET":
            offset = int(urllib.parse.parse_qs(parts.query).get("offset", ["0"])[0])
            page = items[offset : offset + self.page_size]
            return 200, {"data": [_shown(item) for item in page]}
        item = json.loads(body)
        if "name" in item and any(other.get("name") == item["name"] for other in items):
            error = {"name": "This name is taken."}
            return 400, {"status": {"code": 400, "user_message": "Invalid."}, "data": error}
        self._next_id += 1
        items.append({"id": self._next_id, "account_id": ACCOUNT_ID, **item})
        return 201, {"data": _shown(items[-1])}

    def _environment(self, method: str, name: str | None, default: bool) -> tuple[int, Any]:
        if name is None:
            return 200, {"environments": self.environments}
        matches = [e for e in self.environments if e["name"] == name]
        if not matches:
            return 404, {"message": "Not found"}
        if method == "PUT" and default:
            for environment in self.environments:
                environment["default"] = environment is matches[0]
            return 200, matches[0]
        self.environments.remove(matches[0])
        return 204, None

    def _link_jobs(self, method: str, name: str, dbt_environment: int | None) -> tuple[int, Any]:
        """As v2 links jobs: one dbt environment, moved off any other environment, or unlinks."""
        matches = [e for e in self.environments if e["name"] == name]
        if not matches or (method, dbt_environment is None) not in {
            ("PUT", False),
            ("DELETE", False),
            ("DELETE", True),
        }:
            return 404, {"message": "Not found"}
        linked = matches[0].get("dbt_environment_ids", [])
        if method == "DELETE":
            kept = [] if dbt_environment is None else [i for i in linked if i != dbt_environment]
            matches[0]["dbt_environment_ids"] = kept
            return 200, matches[0]
        if dbt_environment not in self.publishing_dbt_environments:
            return 400, {"message": "The dbt environment must be one of this account's"}
        for environment in self.environments:
            ids = environment.get("dbt_environment_ids", [])
            environment["dbt_environment_ids"] = [i for i in ids if i != dbt_environment]
        matches[0]["dbt_environment_ids"] = sorted({*linked, dbt_environment})
        return 200, matches[0]

    def sent(self, method: str) -> list[_Request]:
        return [request for request in self.requests if request.method == method]

    @contextmanager
    def running(self) -> Generator[_StandInCloud, None, None]:
        thread = threading.Thread(target=self._http.serve_forever, daemon=True)
        thread.start()
        try:
            yield self
        finally:
            self._http.shutdown()
            thread.join(timeout=10)


def _shown(item: dict[str, Any]) -> dict[str, Any]:
    """An item as dbt Cloud answers with it: without its secrets."""
    return {key: value for key, value in item.items() if key != "secrets"}


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    project = copy_project("shop", tmp_path, monkeypatch)
    monkeypatch.setenv(plugin.PUBLISH_TOKEN_ENV, TOKEN)
    return project


@pytest.fixture
def keyfile(tmp_path: Path) -> Path:
    path = tmp_path / "keyfile.json"
    path.write_text(json.dumps(KEYFILE))
    return path


@pytest.fixture
def cloud() -> Iterator[_StandInCloud]:
    with _StandInCloud().running() as server:
        yield server


class _Run(NamedTuple):
    code: int
    document: dict[str, Any]


def _common(project: Path, cloud: _StandInCloud, profiles_dir: Path | None = None) -> list[str]:
    return [
        "--account-host",
        cloud.url,
        "--account-id",
        str(ACCOUNT_ID),
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(profiles_dir or project),
        "--vars",
        json.dumps({plugin.PUBLISH_URL_VAR: cloud.url}),
    ]


def _config(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    cloud: _StandInCloud,
    *args: str,
    profiles_dir: Path | None = None,
) -> _Run:
    """
    Runs `dbtsl config ARGS --json` on `project`, against `cloud`, checking no secret's printed:
    with the project's own `profiles.yml` unless `profiles_dir` is given.
    """
    code = cli.main(["config", *args, "--json", *_common(project, cloud, profiles_dir)])
    out, err = capsys.readouterr()
    for secret in (SECRET, TOKEN):
        assert secret not in out
        assert secret not in err
    document = json.loads(out)
    assert document["schema"] == "dbtsl.config/v1"
    return _Run(int(code), document)


PROFILE = ("profiles", "create", "prod", "--adapter-type", "bigquery")
CONNECTION = ("--connection", "project_id=data-project", "--connection", "port=5432")
LOGIN = ("logins", "create", "--profile", "prod", "sa")


def test_profiles_are_created_listed_read_updated_and_deleted(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    created = _config(capsys, project, cloud, *PROFILE, *CONNECTION)
    assert created.code == 0
    profile = created.document["result"]
    assert profile["created"] is True
    # A JSON number is sent as one.
    assert profile["connection_details"] == {"project_id": "data-project", "port": 5432}

    listed = _config(capsys, project, cloud, "profiles", "list").document["result"]
    assert [p["name"] for p in listed] == ["prod"]
    by_id = _config(capsys, project, cloud, "profiles", "get", str(profile["id"])).document
    assert by_id["result"]["name"] == "prod"

    update = ("profiles", "update", "prod", "--name", "production", "--connection", "port=1")
    updated = _config(capsys, project, cloud, *update).document["result"]
    assert updated["name"] == "production"
    # The others are kept.
    assert updated["connection_details"] == {"project_id": "data-project", "port": 1}

    deleted = _config(capsys, project, cloud, "profiles", "delete", "production")
    assert deleted.document["result"] == {"deleted": "production"}
    assert cloud.items["sl-profiles/"] == []
    missing = _config(capsys, project, cloud, "profiles", "get", "production")
    assert (missing.code, missing.document["error"]["code"]) == (
        sl_config.Exit.NOT_FOUND,
        "not_found",
    )


def test_create_if_missing_returns_the_existing_one_and_without_fails_with_its_fields(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    first = _config(capsys, project, cloud, *PROFILE, *CONNECTION, "--if-missing")
    again = _config(capsys, project, cloud, *PROFILE, *CONNECTION, "--if-missing")
    taken = _config(capsys, project, cloud, *PROFILE, *CONNECTION)

    assert (first.document["result"]["created"], again.document["result"]["created"]) == (
        True,
        False,
    )
    assert again.document["result"]["id"] == first.document["result"]["id"]
    assert len(cloud.sent("POST")) == 2
    assert taken.code == sl_config.Exit.REJECTED
    assert taken.document["ok"] is False
    assert taken.document["error"]["code"] == "rejected"
    assert taken.document["error"]["fields"] == {"name": "This name is taken."}


def test_a_profile_and_login_copy_a_dbt_environments_connection_and_credential(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    profile = ("profiles", "create", "prod", "--from-environment", "103", "--if-missing")
    login = ("logins", "create", "--profile", "prod", "sa", "--from-environment", "103")

    created = _config(capsys, project, cloud, *profile)
    again = _config(capsys, project, cloud, *profile)
    login_created = _config(capsys, project, cloud, *login, "--if-missing")
    login_again = _config(capsys, project, cloud, *login, "--if-missing")

    assert (created.code, created.document["result"]["created"]) == (0, True)
    assert again.document["result"]["created"] is False
    assert (login_created.code, login_created.document["result"]["created"]) == (0, True)
    assert login_again.document["result"]["created"] is False
    # Only the name and the dbt environment: dbt Cloud copies the rest.
    assert [json.loads(request.body) for request in cloud.sent("POST")] == [
        {"name": "prod", "from_environment_id": 103},
        {"name": "sa", "from_environment_id": 103},
    ]


def test_a_login_copies_the_named_semantic_layer_credentials(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    _config(capsys, project, cloud, *PROFILE, *CONNECTION)

    run = _config(
        capsys,
        project,
        cloud,
        *LOGIN,
        "--from-environment",
        "103",
        "--semantic-layer-credentials",
        "Finance",
    )

    assert run.code == 0
    assert json.loads(cloud.sent("POST")[-1].body) == {
        "name": LOGIN[-1],
        "from_environment_id": 103,
        "semantic_layer_credentials_name": "Finance",
    }


def test_semantic_layer_credentials_need_from_environment(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    run = _config(capsys, project, cloud, *LOGIN, "--semantic-layer-credentials", "Finance")

    assert (run.code, run.document["error"]["code"]) == (sl_config.Exit.USAGE, "options_conflict")
    assert cloud.requests == []


@pytest.mark.parametrize(
    "args",
    [
        ("profiles", "create", "prod", "--from-environment", "103", "--connection", "port=1"),
        (*LOGIN, "--from-environment", "103", "--password-env", "PASSWORD"),
        (*LOGIN, "--from-environment", "103", "--login-detail", "role=READER"),
    ],
    ids=["connection", "secret", "login-detail"],
)
def test_from_environment_conflicts_with_what_it_copies(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    cloud: _StandInCloud,
    args: tuple[str, ...],
) -> None:
    run = _config(capsys, project, cloud, *args)

    assert (run.code, run.document["error"]["code"]) == (sl_config.Exit.USAGE, "options_conflict")
    assert cloud.requests == []


def test_a_profile_takes_an_adapter_type_or_a_dbt_environment_not_both(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    both = ("profiles", "create", "prod", "--adapter-type", "bigquery", "--from-environment", "1")
    for args in (both, ("profiles", "create", "prod")):
        with pytest.raises(SystemExit) as exited:
            cli.main(["config", *args, "--json", *_common(project, cloud)])
        assert exited.value.code == sl_config.Exit.USAGE
    assert cloud.requests == []


def test_a_bigquery_login_sends_its_keyfile_once_and_never_prints_it(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, keyfile: Path
) -> None:
    _config(capsys, project, cloud, *PROFILE, *CONNECTION)

    created = _config(capsys, project, cloud, *LOGIN, "--keyfile", str(keyfile), "--if-missing")
    again = _config(capsys, project, cloud, *LOGIN, "--keyfile", str(keyfile), "--if-missing")

    assert created.document["result"]["login_details"] == {"method": "service-account-json"}
    assert again.document["result"]["created"] is False
    with_secret = [request for request in cloud.requests if SECRET in request.body]
    assert [request.method for request in with_secret] == ["POST"]
    assert json.loads(with_secret[0].body)["secrets"] == {
        "keyfile_json": {name: KEYFILE[name] for name in sl_config.BIGQUERY_KEYFILE_FIELDS}
    }
    listed = _config(capsys, project, cloud, "logins", "list", "--profile", "prod")
    assert [item["name"] for item in listed.document["result"]] == ["sa"]
    got = _config(capsys, project, cloud, "logins", "get", "--profile", "prod", "sa")
    assert "secrets" not in got.document["result"]


def test_a_login_is_updated_merging_its_fields_and_replacing_its_secret(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    cloud: _StandInCloud,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = tmp_path / "key.p8"
    key.write_text(
        f"-----BEGIN ENCRYPTED PRIVATE KEY-----\n{SECRET}\n-----END ENCRYPTED PRIVATE KEY-----\n"
    )
    monkeypatch.setenv("PASSPHRASE", f"pass_{SECRET}")
    monkeypatch.setenv("PASSWORD", f"password_{SECRET}")
    _config(capsys, project, cloud, "profiles", "create", "sf", "--adapter-type", "snowflake")
    login = ("--profile", "sf", "reporter")
    details = ("--login-detail", "user=REPORTER", "--login-detail", "role=READER")
    key_pair = ("--private-key-file", str(key), "--private-key-passphrase-env", "PASSPHRASE")

    created = _config(capsys, project, cloud, "logins", "create", *login, *details, *key_pair)
    password = ("--password-env", "PASSWORD", "--login-detail", "role=WRITER")
    updated = _config(capsys, project, cloud, "logins", "update", *login, *password)

    assert created.document["result"]["login_details"] == {
        "auth_type": "keypair",
        "user": "REPORTER",
        "role": "READER",
    }
    assert json.loads(cloud.sent("POST")[-1].body)["secrets"] == {
        "private_key": key.read_text(),
        "private_key_passphrase": f"pass_{SECRET}",
    }
    assert updated.document["result"]["login_details"] == {
        "auth_type": "password",
        "user": "REPORTER",
        "role": "WRITER",
    }
    assert json.loads(cloud.sent("PATCH")[-1].body)["secrets"] == {"password": f"password_{SECRET}"}
    deleted = _config(capsys, project, cloud, "logins", "delete", *login)
    assert deleted.document["result"] == {"deleted": "sf/reporter"}


def test_a_secret_file_is_checked_before_anything_is_sent(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, tmp_path: Path
) -> None:
    _config(capsys, project, cloud, *PROFILE, *CONNECTION)
    partial = tmp_path / "partial.json"
    partial.write_text(json.dumps({k: v for k, v in KEYFILE.items() if k != "client_id"}))
    not_a_key = tmp_path / "key.p8"
    not_a_key.write_text(SECRET)

    keyfile = _config(capsys, project, cloud, *LOGIN, "--keyfile", str(partial))
    key = _config(capsys, project, cloud, *LOGIN, "--private-key-file", str(not_a_key))
    none = _config(capsys, project, cloud, *LOGIN)

    assert keyfile.code == key.code == none.code == sl_config.Exit.USAGE
    assert keyfile.document["error"]["fields"] == {
        "secrets.keyfile_json.client_id": "This field is required."
    }
    assert key.document["error"]["code"] == "secret_invalid"
    assert none.document["error"]["code"] == "secret_required"
    assert len(cloud.sent("POST")) == 1


def test_mappings_and_grants_name_groups_tokens_profiles_and_logins_by_name(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, keyfile: Path
) -> None:
    _config(capsys, project, cloud, *PROFILE, *CONNECTION)
    _config(capsys, project, cloud, *LOGIN, "--keyfile", str(keyfile))
    login = ("--profile", "prod", "--login", "sa")
    mapping = ("mappings", "create", "--group", "Analysts", "--priority", "100", *login)
    grant = ("grants", "create", "--service-token", "ci", *login)

    mapped = _config(capsys, project, cloud, *mapping, "--if-missing").document["result"]
    again = _config(capsys, project, cloud, *mapping, "--if-missing").document["result"]
    granted = _config(capsys, project, cloud, *grant, "--if-missing").document["result"]

    assert {k: mapped[k] for k in ("group_id", "login_id", "priority", "created")} == {
        "group_id": 7,
        "login_id": 102,
        "priority": 100,
        "created": True,
    }
    assert (again["id"], again["created"]) == (mapped["id"], False)
    assert (granted["service_token_id"], granted["login_id"]) == (9, 102)
    assert len(cloud.sent("POST")) == 4
    listed = _config(capsys, project, cloud, "mappings", "list", "--profile", "prod")
    assert [item["id"] for item in listed.document["result"]] == [mapped["id"]]
    for kind, item in (("mappings", mapped), ("grants", granted)):
        deleted = _config(capsys, project, cloud, kind, "delete", str(item["id"]))
        assert deleted.document["result"] == {"deleted": str(item["id"])}
    unknown = _config(capsys, project, cloud, "grants", "create", "--service-token", "nope", *login)
    assert unknown.code == sl_config.Exit.NOT_FOUND


def test_environments_are_listed_made_the_default_and_deleted(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    cloud.environments.extend(
        [
            {"name": "prod", "profile": "prod", "default": True, "dialect": "bigquery"},
            {"name": "dev", "profile": "prod", "default": False, "dialect": "bigquery"},
        ]
    )

    listed = _config(capsys, project, cloud, "environments", "list").document["result"]
    made = _config(capsys, project, cloud, "environments", "set-default", "dev")
    deleted = _config(capsys, project, cloud, "environments", "delete", "prod")
    missing = _config(capsys, project, cloud, "environments", "delete", "prod", "--retry-for", "0")

    assert [e["name"] for e in listed] == ["prod", "dev"]
    assert made.document["result"]["default"] is True
    assert deleted.document["result"] == {"deleted": "prod"}
    assert [(e["name"], e["default"]) for e in cloud.environments] == [("dev", True)]
    assert (missing.code, missing.document["error"]["code"]) == (
        sl_config.Exit.NOT_FOUND,
        "environment_not_found",
    )


def test_status_reports_every_gap_with_a_command(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, keyfile: Path
) -> None:
    # `other` has no login, `prod` one nobody runs as, and the project's `dev` profile is missing.
    _config(capsys, project, cloud, "profiles", "create", "other", "--adapter-type", "snowflake")
    _config(capsys, project, cloud, *PROFILE, *CONNECTION)
    _config(capsys, project, cloud, *LOGIN, "--keyfile", str(keyfile))
    cloud.environments.append({"name": "prod", "profile": "prod", "default": False})

    run = _config(capsys, project, cloud, "status")

    assert run.code == sl_config.Exit.NEEDS_ACTION
    result = run.document["result"]
    assert result["ready"] is False
    gaps = {gap["code"]: gap for gap in result["gaps"]}
    assert list(gaps) == [
        "profile_missing",
        "login_missing",
        "login_unused",
        "environment_missing",
        "default_environment_missing",
    ]
    assert gaps["login_missing"]["command"][:6] == [
        "dbtsl", "config", "logins", "create", "--profile", "other"
    ]  # fmt: skip
    assert gaps["login_missing"]["placeholders"] == ["LOGIN", "PRIVATE_KEY_FILE", "ROLE", "USER"]
    assert gaps["login_unused"]["placeholders"] == ["GROUP", "PRIORITY"]
    publish = gaps["environment_missing"]["command"]
    assert publish[:2] == ["dbtsl", "publish"]
    assert json.loads(publish[publish.index("--vars") + 1]) == {
        plugin.PUBLISH_URL_VAR: cloud.url,
        plugin.PROFILE_VAR: TARGET,
    }
    assert [p["name"] for p in result["profiles"]] == ["other", "prod"]
    assert [login["name"] for login in result["profiles"][1]["logins"]] == ["sa"]


def test_status_of_a_set_up_account_is_ready(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, keyfile: Path
) -> None:
    _config(capsys, project, cloud, "profiles", "create", TARGET, "--adapter-type", "bigquery")
    _config(
        capsys,
        project,
        cloud,
        "logins",
        "create",
        "--profile",
        TARGET,
        "sa",
        "--keyfile",
        str(keyfile),
    )
    grant = ("grants", "create", "--service-token", "9", "--profile", TARGET, "--login", "sa")
    _config(capsys, project, cloud, *grant)
    cloud.environments.append({"name": SCHEMA, "profile": TARGET, "default": True})

    run = _config(capsys, project, cloud, "status")

    assert (run.code, run.document["result"]["gaps"]) == (0, [])


def test_404s_are_retried_until_dbt_cloud_answers(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    cloud.stale_404s = 3
    run = _config(capsys, project, cloud, *PROFILE, *CONNECTION)

    assert run.code == 0
    assert [request.method for request in cloud.requests] == ["POST"] * 4


def test_a_404_past_the_retry_time_explains_what_it_may_mean(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    cloud.stale_404s = 1000
    run = _config(capsys, project, cloud, "status", "--retry-for", "0")

    assert run.code == sl_config.Exit.UNAVAILABLE
    error = run.document["error"]
    assert (error["code"], error["retryable"]) == ("not_found", True)
    assert "experimental-semantic-layer" in error["message"]
    assert "permission" in error["message"]
    assert len(cloud.requests) == 1


def test_a_gateways_transient_failures_are_retried_for_a_read(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    cloud.gateway_errors = [502, 503, 504]
    run = _config(capsys, project, cloud, "profiles", "list")

    assert run.code == 0
    assert [request.method for request in cloud.requests] == ["GET"] * 4


def test_a_create_is_not_retried_after_a_gateway_failure(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    # A POST's 502 may come after dbt Cloud created what it sent: repeating it could create it twice.
    cloud.gateway_errors = [502]
    run = _config(capsys, project, cloud, *PROFILE, *CONNECTION)

    assert run.code == sl_config.Exit.UNAVAILABLE
    error = run.document["error"]
    assert (error["code"], error["retryable"]) == ("server_error", True)
    assert [request.method for request in cloud.requests] == ["POST"]


def test_transient_failures_past_the_retry_time_fail(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    cloud: _StandInCloud,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sl_config, "_TRANSIENT_RETRY_SECONDS", 0.0)
    cloud.gateway_errors = [502] * 10
    run = _config(capsys, project, cloud, "profiles", "list")

    assert run.code == sl_config.Exit.UNAVAILABLE
    assert run.document["error"]["code"] == "server_error"
    assert len(cloud.requests) == 1


def test_lists_are_read_page_by_page(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    cloud.page_size = 2
    cloud.items["sl-profiles/"] = [{"id": i, "name": f"p{i}"} for i in range(5)]

    run = _config(capsys, project, cloud, "profiles", "get", "p4")

    assert run.document["result"] == {"id": 4, "name": "p4"}


def test_text_output_never_prints_a_secret(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, keyfile: Path
) -> None:
    common = _common(project, cloud)
    assert cli.main(["config", *PROFILE, *CONNECTION, *common]) == 0
    assert cli.main(["config", *LOGIN, "--keyfile", str(keyfile), *common]) == 0
    assert cli.main(["config", "status", *common]) == sl_config.Exit.NEEDS_ACTION

    out, err = capsys.readouterr()
    assert SECRET not in out + err
    assert TOKEN not in out + err
    assert "created login" in out
    assert "dbtsl config mappings create --profile prod --login sa" in out


def test_the_account_and_token_come_from_dbt_cloud_yml(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    cloud: _StandInCloud,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(plugin.PUBLISH_TOKEN_ENV)
    path = tmp_path / "dbt_cloud.yml"
    path.write_text(
        "context:\n  active-project: '5'\nprojects:\n"
        f"  - project-id: '5'\n    account-id: '{ACCOUNT_ID}'\n"
        f"    account-host: {cloud.url}\n    token-value: file_{TOKEN}\n"
    )
    monkeypatch.setattr(plugin, "DBT_CLOUD_CONFIG", path)
    common = _common(project, cloud)[4:]

    code = cli.main(["config", "profiles", "list", "--json", *common])

    assert code == 0
    document = json.loads(capsys.readouterr().out)
    assert document["account"]["token_source"] == str(path)
    assert {request.authorization for request in cloud.requests} == {f"Bearer file_{TOKEN}"}


def test_without_dbt_cloud_yml_it_says_how_to_get_it(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    common = _common(project, cloud)[4:]

    code = cli.main(["config", "profiles", "list", "--json", *common])

    error = json.loads(capsys.readouterr().out)["error"]
    assert (code, error["code"]) == (sl_config.Exit.AUTH, "account_unresolved")
    message = error["message"]
    assert "`--account-host` and `--account-id`" in message
    assert (
        "Download it from the dbt platform, in your profile settings under CLI, and save it as "
        f"{plugin.DBT_CLOUD_CONFIG}"
    ) in message
    assert cloud.requests == []


def test_a_semantic_layer_404_is_not_retried_and_is_one_gap(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    # As the hosted Semantic Layer does where it doesn't route its environments API.
    cloud.environments_404 = True
    _config(capsys, project, cloud, "profiles", "create", TARGET, "--adapter-type", "bigquery")

    listed = _config(capsys, project, cloud, "environments", "list")
    status = _config(capsys, project, cloud, "status")

    assert (listed.code, listed.document["error"]["code"]) == (
        sl_config.Exit.UNAVAILABLE,
        "environments_unavailable",
    )
    assert "doesn't serve its environments API" in listed.document["error"]["message"]
    assert listed.document["error"]["retryable"] is False
    gaps = [gap for gap in status.document["result"]["gaps"] if "environment" in gap["code"]]
    assert [gap["code"] for gap in gaps] == ["environments_unavailable"]
    environment_gets = [r for r in cloud.requests if r.path.startswith("/api/v1/environments")]
    assert len(environment_gets) == 2


@pytest.fixture
def no_profiles(tmp_path: Path) -> Path:
    """A profiles directory without `profiles.yml`, as dbt Cloud's CLI's users have."""
    path = tmp_path / "no-profiles"
    path.mkdir()
    return path


def test_a_profile_is_created_without_profiles_yml(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, no_profiles: Path
) -> None:
    run = _config(capsys, project, cloud, *PROFILE, *CONNECTION, profiles_dir=no_profiles)

    assert (run.code, run.document["result"]["name"]) == (0, "prod")
    # The vars are still read: `--vars`' URL.
    assert run.document["account"]["semantic_layer_url"] == cloud.url
    assert [p["name"] for p in cloud.items["sl-profiles/"]] == ["prod"]


def test_status_without_profiles_yml_needs_the_profile_named(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, no_profiles: Path
) -> None:
    run = _config(capsys, project, cloud, "status", profiles_dir=no_profiles)

    assert (run.code, run.document["error"]["code"]) == (sl_config.Exit.USAGE, "profile_unknown")
    assert "`--profile`" in run.document["error"]["message"]
    assert plugin.PROFILE_VAR in run.document["error"]["message"]
    assert cloud.requests == []


def test_status_without_profiles_yml_reports_the_environment_unknown(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud, no_profiles: Path
) -> None:
    _config(capsys, project, cloud, *PROFILE, profiles_dir=no_profiles)

    run = _config(capsys, project, cloud, "status", "--profile", "prod", profiles_dir=no_profiles)

    result = run.document["result"]
    assert result["profile"] == {"name": "prod", "source": "--profile"}
    assert result["environment"] is None
    assert "environment_unknown" in [gap["code"] for gap in result["gaps"]]


def test_the_project_config_can_use_run_started_at(
    capsys: pytest.CaptureFixture[str],
    project: Path,
    cloud: _StandInCloud,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # As dbt's preflight sets it, though no earlier `dbt` invocation in the process has.
    monkeypatch.setattr(tracking, "active_user", None)
    config = project / "dbt_project.yml"
    config.write_text(
        config.read_text()
        + "models:\n"
        + "  shop:\n"
        + '    +begin: "{{ (run_started_at - modules.datetime.timedelta(hours=48))'
        + ".strftime('%Y-%m-%d') }}\"\n"
    )

    run = _config(capsys, project, cloud, "profiles", "list")

    assert run.code == 0, run.document


def test_a_missing_target_still_fails(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    # Only a missing profile falls back to the project alone: a broken one is the user's to fix.
    run = _config(capsys, project, cloud, "profiles", "list", "--target", "nope")

    assert (run.code, run.document["error"]["code"]) == (
        sl_config.Exit.USAGE,
        "dbt_config_invalid",
    )


def test_dbt_environments_are_linked_to_an_environment_and_unlinked(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    cloud.environments.extend(
        [
            {"name": "prod", "profile": "prod", "default": True, "dialect": "bigquery"},
            {"name": "dev", "profile": "prod", "default": False, "dialect": "bigquery"},
        ]
    )
    dev = ("environments", "link", "dev", "--dbt-environment", "104", "--dbt-environment", "103")

    linked = _config(capsys, project, cloud, *dev)
    moved = _config(
        capsys, project, cloud, "environments", "link", "prod", "--dbt-environment", "103"
    )
    listed = _config(capsys, project, cloud, "environments", "list")
    one = _config(
        capsys, project, cloud, "environments", "unlink", "dev", "--dbt-environment", "104"
    )
    every = _config(capsys, project, cloud, "environments", "unlink", "prod")

    assert linked.code == sl_config.Exit.OK
    assert linked.document["result"]["dbt_environment_ids"] == [103, 104]
    # One request per dbt environment, in the path.
    paths = [
        (r.method, urllib.parse.urlsplit(r.path).path) for r in cloud.requests if "/jobs" in r.path
    ]
    assert paths == [
        ("PUT", "/api/v1/environments/dev/jobs/104"),
        ("PUT", "/api/v1/environments/dev/jobs/103"),
        ("PUT", "/api/v1/environments/prod/jobs/103"),
        ("DELETE", "/api/v1/environments/dev/jobs/104"),
        ("DELETE", "/api/v1/environments/prod/jobs"),
    ]
    assert moved.document["result"]["dbt_environment_ids"] == [103]
    assert {e["name"]: e["dbt_environment_ids"] for e in listed.document["result"]} == {
        "prod": [103],
        "dev": [104],
    }
    assert one.document["result"]["dbt_environment_ids"] == []
    assert every.document["result"]["dbt_environment_ids"] == []


def test_linking_a_dbt_environment_the_server_refuses_reports_its_reason(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    cloud.environments.append({"name": "prod", "profile": "prod", "default": True})

    refused = _config(
        capsys, project, cloud, "environments", "link", "prod", "--dbt-environment", "9"
    )
    missing = _config(
        capsys, project, cloud, "environments", "link", "nope", "--dbt-environment", "103"
    )

    assert refused.code == sl_config.Exit.REJECTED
    assert "this account" in json.dumps(refused.document["error"])
    assert (missing.code, missing.document["error"]["code"]) == (
        sl_config.Exit.NOT_FOUND,
        "environment_not_found",
    )


def test_linking_needs_at_least_one_dbt_environment(
    capsys: pytest.CaptureFixture[str], project: Path, cloud: _StandInCloud
) -> None:
    with pytest.raises(SystemExit) as exited:
        _config(capsys, project, cloud, "environments", "link", "prod")

    assert exited.value.code == 2
    assert cloud.sent("PUT") == []
