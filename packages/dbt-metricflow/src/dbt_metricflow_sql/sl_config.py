"""`dbtsl config`: the dbt Cloud account's Semantic Layer setup, about one API call per command.

The Semantic Layer runs each MetricFlow environment as a dbt Cloud **profile**, a warehouse
connection, whose **logins** are its credentials. A user runs as the login a **mapping** from one
of their groups names, the highest priority's; a service token as the login its **grant** names,
as tokens ignore mappings. Publishing to an environment that doesn't exist, with the
`metricflow_publish_profile` var naming a profile, creates it on that profile.

- `profiles`, `logins`, `mappings`, `grants`: `list`, `create` and `delete` dbt Cloud's, and `get`
  and `update` profiles and logins. A profile, login, group or service token is named by its name
  or its id. `create --if-missing` returns the one with the same key instead of failing.
  `profiles create` takes `--from-environment ID` to copy a dbt environment's connection, and
  `logins create` to copy its Semantic Layer credentials, which dbt Cloud does, instead of giving
  them. `--semantic-layer-credentials NAME` picks one when the project has several.
- `environments`: `list`, `set-default` and `delete` the Semantic Layer's, and `link` dbt Cloud
  environments to one, or `unlink` them: a dbt Cloud job publishes, with no configuration, to the
  environment its dbt environment is linked to, and to none without a link.
- `status`: everything above, and every gap in it, each with a command that fills it.

Each command finds the account, its host and token as `dbtsl publish` does (see
`plugin.dbt_cloud_account`), from the project's config, loaded as the reading commands load it,
or, with no dbt profile, without one.
It prints text, or with `--json` one JSON document on stdout, and exits with an `Exit` code: the
document and codes are an interface, for scripts and agents. It never prompts. dbt Cloud checks
every field, and its errors are reported per field. Secrets come only from files and environment
variables, never arguments, go only in a login's create or update, and are never printed.

dbt Cloud answers its Semantic Layer routes 404 alike when the account's
`experimental-semantic-layer` flag is off, the token lacks a permission, or the account doesn't
exist; and, for up to an hour after the flag is switched on, from servers that don't see it yet,
before any handler runs, so without effect. A 404 is retried for `--retry-for` seconds.

A 502, 503 or 504, from a gateway whose backend is starting or briefly gone, is retried for a
short while too, but only for a GET, PUT or DELETE: those are safe to repeat, while a POST's may
already have created what it sent. Running a `create` again is safe either way, with `--if-missing`.
"""

from __future__ import annotations

import argparse
import functools
import json
import logging
import os
import re
import shlex
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import Any, cast

import click
from dbt.clients.yaml_helper import safe_load
from dbt.config.project import Project
from dbt.config.runtime import RuntimeConfig
from dbt_common.exceptions import DbtRuntimeError

from dbt_metricflow_sql import client, plugin
from dbt_metricflow_sql.client import MetricFlowError

logger = logging.getLogger(__name__)

CONFIG = "config"
# The `schema` of the JSON document every command prints. A field may be added in the same version.
SCHEMA = "dbtsl.config/v1"
# The dbt options `config`'s commands take: not `--profile`, which names a Semantic Layer profile.
DBT_OPTIONS = ("--target", "--project-dir", "--profiles-dir", "--vars")
# The fields of a BigQuery service account's keyfile that dbt Cloud requires, and keeps.
BIGQUERY_KEYFILE_FIELDS = (
    "private_key_id",
    "private_key",
    "client_email",
    "client_id",
    "auth_uri",
    "token_uri",
    "auth_provider_x509_cert_url",
    "client_x509_cert_url",
)
# An environment's name, as the Semantic Layer requires it, e.g. `prod` or `sales_2`.
_ENVIRONMENT_NAME = re.compile(r"[a-z][a-z0-9_]{0,62}")
_RESERVED_ENVIRONMENTS = frozenset({"system", "information_schema"})
# A suggested command's placeholder, e.g. `KEYFILE` in `--keyfile KEYFILE` or `project_id=PROJECT`.
_PLACEHOLDER = re.compile(r"\b[A-Z][A-Z_]{2,}\b")
_DIGITS = re.compile(r"[0-9]+")
_DEFAULT_RETRY_SECONDS = 120.0
_FIRST_RETRY_DELAY_SECONDS = 0.5
_MAX_RETRY_DELAY_SECONDS = 8.0
# A gateway's answers when its backend is starting, gone, or slow: worth a few retries.
_TRANSIENT_STATUSES = frozenset({502, 503, 504})
# Methods whose request can be repeated without effect, so retrying a transient failure is safe.
_IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "PUT", "DELETE"})
_TRANSIENT_RETRY_SECONDS = 30.0
_TIMEOUT_SECONDS = 30
_PAGE_SIZE = 100


class Exit(IntEnum):
    """`dbtsl config`'s exit codes."""

    OK = 0
    # Unexpected, e.g. a response that isn't the API's.
    ERROR = 1
    # Arguments, files or the project's config that can't be used: argparse's own code.
    USAGE = 2
    # `status` found gaps.
    NEEDS_ACTION = 3
    # The token is missing, rejected or forbidden.
    AUTH = 4
    # Unreachable, failing, or answering 404: e.g. the flag is off, or a permission missing.
    UNAVAILABLE = 5
    # No profile, login, group or service token has the name or id given.
    NOT_FOUND = 6
    # dbt Cloud or the Semantic Layer rejected the request, e.g. a field, or a name that's taken.
    REJECTED = 7


class ConfigError(Exception):
    """A failure, with a stable `code`. Its message, and its fields', never include a secret."""

    def __init__(
        self,
        code: str,
        message: str,
        exit_code: Exit,
        fields: Mapping[str, str] | None = None,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.exit_code = exit_code
        # Per field, by key path, e.g. `secrets.keyfile_json.client_id`.
        self.fields = dict(fields or {})
        # Whether the same command may succeed if run again.
        self.retryable = retryable

    def to_json(self) -> dict[str, Any]:
        document: dict[str, Any] = {
            "code": self.code,
            "message": self.message,
            "retryable": self.retryable,
        }
        if self.fields:
            document["fields"] = self.fields
        return document


@dataclass(frozen=True)
class _Result:
    """What a command found or did: `data` for `--json`, `lines` for people."""

    data: Any
    lines: Sequence[str]
    exit_code: Exit = Exit.OK


def add_parser(
    commands: argparse._SubParsersAction[argparse.ArgumentParser],
    add_dbt_options: Callable[[argparse.ArgumentParser, Sequence[str]], None],
) -> None:
    """Adds `config` and its commands, each with `DBT_OPTIONS`, as `add_dbt_options` adds them."""
    config = commands.add_parser(
        CONFIG,
        help="set up the dbt Cloud account's Semantic Layer: profiles, logins, mappings, grants",
        description=(
            "Sets up the dbt Cloud account's Semantic Layer. Start with `status`;"
            " `dbtsl docs dbt-platform-setup` has the recipe."
        ),
    )
    resources = config.add_subparsers(dest="resource", required=True, metavar="RESOURCE")

    def resource(name: str, summary: str) -> argparse._SubParsersAction[argparse.ArgumentParser]:
        parser = resources.add_parser(name, help=summary, description=summary)
        return parser.add_subparsers(dest="verb", required=True, metavar="VERB")

    def verb(
        verbs: argparse._SubParsersAction[argparse.ArgumentParser],
        name: str,
        summary: str,
        handler: Callable[[_Context], _Result],
    ) -> argparse.ArgumentParser:
        parser = verbs.add_parser(name, help=summary, description=summary)
        parser.set_defaults(handler=handler)
        parser.add_argument("--json", action="store_true", help="print one JSON document")
        parser.add_argument(
            "--retry-for",
            type=float,
            default=_DEFAULT_RETRY_SECONDS,
            metavar="SECONDS",
            help=f"how long to retry dbt Cloud's 404s (default: {_DEFAULT_RETRY_SECONDS:g})",
        )
        parser.add_argument("--account-host", metavar="HOST", help="default: dbt_cloud.yml's")
        parser.add_argument("--account-id", metavar="ID", help="default: dbt_cloud.yml's")
        add_dbt_options(parser, DBT_OPTIONS)
        return parser

    def if_missing(parser: argparse.ArgumentParser, key: str) -> None:
        parser.add_argument(
            "--if-missing",
            action="store_true",
            help=f"if one with the same {key} exists, return it instead of failing",
        )

    def in_profile(parser: argparse.ArgumentParser, required: bool = True) -> None:
        parser.add_argument("--profile", required=required, help="the profile, by name or id")

    profiles = resource("profiles", "the warehouse connections environments run as")
    verb(profiles, "list", "list the profiles", _list_profiles)
    verb(profiles, "get", "print a profile", _get_profile).add_argument("name")
    create = verb(profiles, "create", "create a profile", _create_profile)
    create.add_argument("name", help="a lowercase identifier, e.g. `prod`")
    source = create.add_mutually_exclusive_group(required=True)
    source.add_argument("--adapter-type", help="e.g. bigquery or snowflake")
    _add_from_environment(source, "connection, instead of `--adapter-type` and `--connection`")
    _add_pairs(create, "--connection", "a connection field, e.g. `project_id=my-project`")
    if_missing(create, "name")
    update = verb(profiles, "update", "rename a profile, or set connection fields", _update_profile)
    update.add_argument("name")
    update.add_argument("--name", dest="new_name", metavar="NEW", help="its new name")
    _add_pairs(update, "--connection", "a connection field to set; the others are kept")
    verb(profiles, "delete", "delete a profile", _delete_profile).add_argument("name")

    logins = resource("logins", "a profile's warehouse credentials")
    in_profile(verb(logins, "list", "list a profile's logins", _list_logins))
    get = verb(logins, "get", "print a login", _get_login)
    in_profile(get)
    get.add_argument("name")
    create = verb(
        logins,
        "create",
        "create a login, with its secret or a dbt environment's Semantic Layer credentials",
        _create_login,
    )
    _add_from_environment(
        create, "Semantic Layer credentials, instead of login details and a secret"
    )
    create.add_argument(
        "--semantic-layer-credentials",
        metavar="NAME",
        help="with `--from-environment`, the Semantic Layer credentials to copy, when there are several",
    )
    update = verb(
        logins, "update", "rename a login, set its fields, or replace its secret", _update_login
    )
    for parser in (create, update):
        in_profile(parser)
        parser.add_argument("name")
        _add_pairs(parser, "--login-detail", "a login field, e.g. Snowflake's `role=REPORTER`")
        _add_secret_options(parser)
    if_missing(create, "name, in the profile")
    update.add_argument("--name", dest="new_name", metavar="NEW", help="its new name")
    delete = verb(logins, "delete", "delete a login", _delete_login)
    in_profile(delete)
    delete.add_argument("name")

    mappings = resource("mappings", "which login a group's users run as")
    in_profile(verb(mappings, "list", "list the mappings", _list_mappings), required=False)
    create = verb(mappings, "create", "map a group to a login", _create_mapping)
    create.add_argument("--group", required=True, help="by name or id")
    create.add_argument(
        "--priority",
        type=int,
        required=True,
        help="unique in the account: a user runs as their highest mapping's login",
    )
    verb(mappings, "delete", "delete a mapping", _delete_mapping).add_argument("id", type=int)
    grants = resource("grants", "which login a service token runs as")
    in_profile(verb(grants, "list", "list the grants", _list_grants), required=False)
    grant = verb(grants, "create", "grant a service token a login", _create_grant)
    grant.add_argument("--service-token", required=True, help="by name or id")
    verb(grants, "delete", "delete a grant", _delete_grant).add_argument("id", type=int)
    for parser in (create, grant):
        parser.add_argument("--login", required=True, help="by name or id")
        in_profile(parser)
        if_missing(parser, "login, and group or service token")

    environments = resource("environments", "the Semantic Layer's environments")
    verb(environments, "list", "list the environments", _list_environments)
    verb(environments, "set-default", "make it the default", _set_default).add_argument("name")
    verb(
        environments, "delete", "delete it, and what's published to it", _delete_environment
    ).add_argument("name")
    link = verb(
        environments,
        "link",
        "make these dbt Cloud environments' jobs publish to it",
        _link_jobs,
    )
    link.add_argument("name")
    link.add_argument(
        "--dbt-environment",
        dest="dbt_environments",
        type=int,
        action="append",
        required=True,
        metavar="ID",
        help="a dbt Cloud environment's id; repeat for several. Each moves off any"
        " other environment it's linked to",
    )
    unlink = verb(
        environments,
        "unlink",
        "stop these dbt Cloud environments' jobs, or all, publishing to it",
        _unlink_jobs,
    )
    unlink.add_argument("name")
    unlink.add_argument(
        "--dbt-environment",
        dest="dbt_environments",
        type=int,
        action="append",
        metavar="ID",
        help="a dbt Cloud environment's id; repeat for several. Without one, unlinks every one",
    )

    status = verb(resources, "status", "print the setup, and every gap in it", _status)
    status.add_argument(
        "--profile",
        help="the project's (default: the `metricflow_publish_profile` var, else the target's name)",
    )


def _add_from_environment(
    parser: argparse.ArgumentParser | argparse._MutuallyExclusiveGroup, copied: str
) -> None:
    parser.add_argument(
        "--from-environment",
        type=int,
        metavar="ID",
        help=f"a dbt environment's id, to copy its {copied}",
    )


def _add_pairs(parser: argparse.ArgumentParser, flag: str, summary: str) -> None:
    parser.add_argument(
        flag, type=_pair, action="append", default=[], metavar="KEY=VALUE", help=summary
    )


def _add_secret_options(parser: argparse.ArgumentParser) -> None:
    secret = parser.add_mutually_exclusive_group()
    secret.add_argument("--keyfile", type=Path, metavar="PATH", help="BigQuery: a JSON keyfile")
    secret.add_argument(
        "--private-key-file", type=Path, metavar="PATH", help="Snowflake: a key pair's PEM"
    )
    secret.add_argument("--password-env", metavar="VAR", help="a variable holding the password")
    secret.add_argument(
        "--secret-env",
        type=_pair,
        action="append",
        metavar="KEY=VAR",
        help="a secret field from a variable, e.g. Databricks' `token=DATABRICKS_TOKEN`",
    )
    parser.add_argument(
        "--private-key-passphrase-env", metavar="VAR", help="a variable holding its passphrase"
    )


def _pair(text: str) -> tuple[str, Any]:
    """
    `KEY=VALUE` as `(key, value)`: a JSON number, boolean or string as one, e.g. `port=5432`
    as 5432 and `account="123"` as "123"; anything else, e.g. `project_id=my-project`, as text.
    """
    key, separator, value = text.partition("=")
    if not separator or not key.strip():
        # Without the text, which could be a misplaced secret.
        raise argparse.ArgumentTypeError("expected KEY=VALUE, e.g. project_id=my-project")
    try:
        parsed = json.loads(value)
    except ValueError:
        parsed = value
    return key.strip(), parsed if type(parsed) in (int, float, bool, str) else value


@dataclass(frozen=True)
class _Context:
    args: argparse.Namespace
    api: _Api
    account: plugin.DbtCloudAccount
    # The project's profile, as a publish names it, and where its name came from: `--profile`
    # (for `status`), the var, or the target.
    profile: str
    profile_source: str
    # The environment the project publishes to; blank for the default, None if unknown, as a
    # project without a target and the var has.
    environment: str | None
    dbt_args: tuple[str, ...]


def run(args: argparse.Namespace, load_config: Callable[[Sequence[str]], Project]) -> int:
    """
    Runs the `config` command `args` names, loading the project's config with `load_config`: with
    its profile's, or without, then without a target.
    """
    command = " ".join(part for part in (args.resource, vars(args).get("verb")) if part)
    document: dict[str, Any] = {"schema": SCHEMA, "command": command, "ok": True, "account": None}
    lines: Sequence[str] = ()
    try:
        context = _context(args, load_config)
        document["account"] = {
            "id": context.account.account_id,
            "api_url": context.account.api_url,
            "token_source": context.account.token_source,
            "semantic_layer_url": context.account.semantic_layer_url,
        }
        result = cast("_Result", args.handler(context))
        document["result"], lines, exit_code = result.data, result.lines, result.exit_code
    except ConfigError as error:
        document.update(ok=False, error=error.to_json())
        exit_code = error.exit_code
    if args.json:
        print(json.dumps(document, indent=2))
        return int(exit_code)
    for line in lines:
        print(line)
    if "error" in document:
        print(f"MetricFlow: {document['error']['message']}", file=sys.stderr)
        for path, message in document["error"].get("fields", {}).items():
            print(f"  {path}: {message}", file=sys.stderr)
    return int(exit_code)


def _context(args: argparse.Namespace, load_config: Callable[[Sequence[str]], Project]) -> _Context:
    try:
        config = load_config(args.dbt_args)
        account = plugin.dbt_cloud_account(config, args.account_host, args.account_id)
        profile_var = plugin.publish_profile(config)
        environment = plugin.publish_environment(config)
    except click.ClickException as error:
        # dbt's own option's, e.g. `--vars` that isn't YAML.
        raise ConfigError("dbt_config_invalid", error.format_message(), Exit.USAGE) from None
    except DbtRuntimeError as error:
        # The project's or profile's, e.g. a missing target.
        raise ConfigError("dbt_config_invalid", str(error).strip(), Exit.USAGE) from None
    except MetricFlowError as error:
        raise ConfigError("account_unresolved", str(error), Exit.AUTH) from None
    profile, source = "", "target"
    if isinstance(config, RuntimeConfig):
        profile = str(config.target_name)
    if args.resource == "status" and args.profile:
        profile, source = args.profile, "--profile"
    elif profile_var:
        profile, source = profile_var, f"var:{plugin.PROFILE_VAR}"
    elif not profile and args.resource == "status":
        raise ConfigError(
            "profile_unknown",
            "without a dbt profile there's no target to name the project's profile: pass"
            f" `--profile`, or set the `{plugin.PROFILE_VAR}` var",
            Exit.USAGE,
        )
    return _Context(
        args=args,
        api=_Api(account, max(0.0, args.retry_for)),
        account=account,
        profile=profile,
        profile_source=source,
        environment=environment,
        dbt_args=tuple(args.dbt_args),
    )


@dataclass(frozen=True)
class _Api:
    """dbt Cloud's routes for an account, and the Semantic Layer's environments."""

    account: plugin.DbtCloudAccount
    retry_for: float

    def call(self, method: str, path: str, body: Mapping[str, Any] | None = None) -> Any:
        """
        The `data` of dbt Cloud's answer to `method` on the account's private route `path`, e.g.
        `sl-profiles/`, or public one, e.g. `v3/groups/`.
        """
        api, _, rest = path.partition("/") if path.startswith("v3/") else ("private", "", path)
        url = f"{self.account.api_url}/api/{api}/accounts/{self.account.account_id}/{rest}"
        # Only the private routes are behind the flag that some servers see late.
        retry_for = self.retry_for if api == "private" else 0.0
        not_found = f"{method} {urllib.parse.urlsplit(url).path}: dbt Cloud answered 404"
        if api == "private":
            not_found += (
                f" (not found) for {retry_for:g}s. It does when the account's"
                " `experimental-semantic-layer` flag is off, or was switched on within the last"
                " hour, which some of its servers see late; when the token lacks a permission"
                " (`account_credentials_read` for profiles and logins,"
                " `account_credential_group_mappings_read` for mappings,"
                " `account_credential_token_grants_read` for grants; their `_write` ones to change"
                " them); and when the account, or what the path names, doesn't exist. Running it"
                " again is safe"
            )
        error = ConfigError("not_found", not_found, Exit.UNAVAILABLE, retryable=api == "private")
        payload = self._call(method, url, self.account.api_headers, body, error, retry_for)
        return payload.get("data") if type(payload) is dict else None

    def items(self, path: str) -> list[dict[str, Any]]:
        """Every item of the list route `path`, page by page, until a page has nothing new."""
        items: list[dict[str, Any]] = []
        seen: set[Any] = set()
        while True:
            page = self.call("GET", f"{path}?limit={_PAGE_SIZE}&offset={len(items)}")
            if type(page) is not list:
                raise ConfigError("unexpected_response", f"{path} isn't a list", Exit.ERROR)
            new = [item for item in page if item.get("id") not in seen]
            if not new:
                return items
            items.extend(new)
            seen.update(item.get("id") for item in new)

    def environments(
        self,
        method: str = "GET",
        name: str | None = None,
        path: str = "",
        body: Mapping[str, Any] | None = None,
    ) -> Any:
        """
        The Semantic Layer's answer to `method` on `/api/v1/environments`, or the environment
        `name`'s, and `path`, sending `body`. A 404 isn't retried: only dbt Cloud's servers see its
        flag late.
        """
        base = self.account.semantic_layer_url.rstrip("/")
        url = f"{base}/api/v1/environments"
        host = urllib.parse.urlsplit(base).netloc
        api = f"the Semantic Layer at {host} doesn't serve its environments API"
        error = ConfigError("environments_unavailable", f"{api} (404)", Exit.UNAVAILABLE)
        if name is not None:
            url += f"/{urllib.parse.quote(name, safe='')}{path}"
            message = f"no environment `{name}`, or {api} (404)"
            error = ConfigError("environment_not_found", message, Exit.NOT_FOUND)
        return self._call(method, url, self.account.semantic_layer_headers, body, error, 0.0)

    @staticmethod
    def _call(
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: Mapping[str, Any] | None,
        not_found: ConfigError,
        retry_for: float,
    ) -> Any:
        """
        The JSON answer, retrying a 404 until `retry_for` runs out, then raising `not_found`, and
        an idempotent request's transient failure for `_TRANSIENT_RETRY_SECONDS`.
        """
        what = f"{method} {urllib.parse.urlsplit(url).path}"
        data = None if body is None else json.dumps(body).encode()
        request_headers = {**headers, "Accept": "application/json"}
        if data is not None:
            request_headers["Content-Type"] = "application/json"
        start = time.monotonic()
        deadline = start + retry_for
        transient_deadline = start + _TRANSIENT_RETRY_SECONDS
        delay = _FIRST_RETRY_DELAY_SECONDS
        while True:
            request = urllib.request.Request(url, data=data, headers=request_headers, method=method)
            status, payload = _send(request)
            if 200 <= status < 300:
                return payload
            if (
                status in _TRANSIENT_STATUSES
                and method in _IDEMPOTENT_METHODS
                and time.monotonic() + delay <= transient_deadline
            ):
                print(
                    f"MetricFlow: {what} answered {status}; retrying in {delay:g}s", file=sys.stderr
                )
                time.sleep(delay)
                delay = min(delay * 2, _MAX_RETRY_DELAY_SECONDS)
                continue
            if status == 404 and time.monotonic() + delay > deadline:
                raise not_found
            if status != 404:
                raise _http_error(status, payload, what)
            print(f"MetricFlow: {what} answered 404; retrying in {delay:g}s", file=sys.stderr)
            time.sleep(delay)
            delay = min(delay * 2, _MAX_RETRY_DELAY_SECONDS)


def _send(request: urllib.request.Request) -> tuple[int, Any]:
    """A request's status and JSON body, if any, following no redirect, as `client`'s opener."""
    try:
        with client._OPENER.open(request, timeout=_TIMEOUT_SECONDS) as response:  # noqa: SLF001
            return int(response.status), _json(response.read())
    except urllib.error.HTTPError as error:
        return error.code, _json(error.read())
    # Refused, DNS, timeouts.
    except OSError as error:
        host = urllib.parse.urlsplit(request.full_url).netloc
        raise ConfigError(
            "unreachable", f"{host} is unreachable: {error}", Exit.UNAVAILABLE, retryable=True
        ) from None


def _json(content: bytes) -> Any:
    try:
        return json.loads(content) if content else None
    except ValueError:
        return None


def _http_error(status: int, payload: Any, what: str) -> ConfigError:
    # dbt Cloud's `status.user_message`, or the Semantic Layer's `message`; never dbt Cloud's
    # developer message, which may quote the request.
    body: dict[str, Any] = payload if type(payload) is dict else {}
    envelope: dict[str, Any] = body["status"] if type(body.get("status")) is dict else {}
    message = str(envelope.get("user_message") or body.get("message") or "no message")
    if status == 401:
        return ConfigError("token_invalid", f"{what}: the token was rejected", Exit.AUTH)
    if status == 403:
        return ConfigError("forbidden", f"{what}: forbidden: {message}", Exit.AUTH)
    if 400 <= status < 500:
        fields = _field_errors(body.get("data"))
        return ConfigError(
            "rejected", f"{what}: rejected ({status}): {message}", Exit.REJECTED, fields
        )
    if 300 <= status < 400:
        return ConfigError("redirected", f"{what}: redirected ({status})", Exit.UNAVAILABLE)
    return ConfigError(
        "server_error", f"{what}: failed ({status}): {message}", Exit.UNAVAILABLE, retryable=True
    )


def _field_errors(data: Any, prefix: str = "") -> dict[str, str]:
    """dbt Cloud's errors per field, flattened, e.g. `{"secrets": {"password": m}}` to `secrets.password`."""
    if type(data) is not dict:
        return {}
    errors: dict[str, str] = {}
    for key, value in data.items():
        if type(value) is dict:
            errors.update(_field_errors(value, f"{prefix}{key}."))
        elif type(value) is str:
            errors[f"{prefix}{key}"] = value
        elif type(value) is list:
            errors[f"{prefix}{key}"] = " ".join(str(item) for item in value)
    return errors


def _find(items: Sequence[dict[str, Any]], ref: str, kind: str) -> dict[str, Any]:
    """The item `ref` names: the one with that id, if it's digits and one has, else that name."""
    by_id = [item for item in items if _DIGITS.fullmatch(ref) and str(item.get("id")) == ref]
    matches = by_id or [item for item in items if item.get("name") == ref]
    if not matches:
        raise ConfigError("not_found", f"no {kind} `{ref}`", Exit.NOT_FOUND)
    if len(matches) > 1:
        raise ConfigError("ambiguous", f"several {kind}s are named `{ref}`: use its id", Exit.USAGE)
    return matches[0]


def _profile(context: _Context, ref: str) -> dict[str, Any]:
    return _find(context.api.items("sl-profiles/"), ref, "profile")


def _login(context: _Context, profile: dict[str, Any], ref: str) -> dict[str, Any]:
    logins = context.api.items(f"sl-profiles/{profile['id']}/logins/")
    return _find(logins, ref, f"login of profile `{profile['name']}`")


def _account_item_id(context: _Context, ref: str, route: str, kind: str) -> int:
    """A group's or service token's id: `ref` if it's digits, else the one named `ref`'s."""
    if _DIGITS.fullmatch(ref):
        return int(ref)
    return int(_find(context.api.items(f"v3/{route}/"), ref, kind)["id"])


def _table(items: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> list[str]:
    """`items` as rows under `columns`, aligned, a dict's or list's value as JSON."""

    def cell(value: Any) -> str:
        return json.dumps(value) if type(value) in (dict, list) else str(value)

    rows = [list(columns), *([cell(item.get(column)) for column in columns] for item in items)]
    widths = [max(len(row[index]) for row in rows) for index in range(len(columns))]
    lines = ["  ".join(row[i].ljust(widths[i]) for i in range(len(row))).rstrip() for row in rows]
    return [*lines, f"({len(items)} {'item' if len(items) == 1 else 'items'})"]


def _one(kind: str, item: Mapping[str, Any], created: bool | None = None) -> _Result:
    """One item, and with `created`, whether it was or already existed."""
    data = dict(item) if created is None else {**item, "created": created}
    prefix = "" if created is None else ("created " if created else "exists: ")
    return _Result(data, [f"{prefix}{kind} {json.dumps(dict(item), indent=2)}"])


def _deleted(kind: str, name: str) -> _Result:
    return _Result({"deleted": name}, [f"deleted {kind} {name}"])


def _list_profiles(context: _Context) -> _Result:
    profiles = context.api.items("sl-profiles/")
    return _Result(profiles, _table(profiles, ("id", "name", "adapter_type", "connection_details")))


def _get_profile(context: _Context) -> _Result:
    return _one("profile", _profile(context, context.args.name))


def _create_profile(context: _Context) -> _Result:
    args = context.args
    if args.from_environment is not None and args.connection:
        raise _options_conflict("`--connection`")
    if args.if_missing:
        existing = [p for p in context.api.items("sl-profiles/") if p.get("name") == args.name]
        if existing:
            return _one("profile", existing[0], created=False)
    body: dict[str, Any] = {"name": args.name}
    if args.from_environment is not None:
        body["from_environment_id"] = args.from_environment
    else:
        body["adapter_type"] = args.adapter_type
        body["connection_details"] = dict(args.connection)
    return _one("profile", context.api.call("POST", "sl-profiles/", body), created=True)


def _update_profile(context: _Context) -> _Result:
    args = context.args
    profile = _profile(context, args.name)
    body: dict[str, Any] = {}
    if args.new_name:
        body["name"] = args.new_name
    if args.connection:
        # dbt Cloud replaces them all, so the others are sent as they are.
        current = profile.get("connection_details") or {}
        body["connection_details"] = {**current, **dict(args.connection)}
    if not body:
        raise ConfigError("nothing_to_update", "give `--name` or `--connection`", Exit.USAGE)
    return _one("profile", context.api.call("PATCH", f"sl-profiles/{profile['id']}/", body))


def _delete_profile(context: _Context) -> _Result:
    profile = _profile(context, context.args.name)
    context.api.call("DELETE", f"sl-profiles/{profile['id']}/")
    return _deleted("profile", str(profile["name"]))


def _list_logins(context: _Context) -> _Result:
    profile = _profile(context, context.args.profile)
    logins = context.api.items(f"sl-profiles/{profile['id']}/logins/")
    return _Result(logins, _table(logins, ("id", "name", "login_details")))


def _get_login(context: _Context) -> _Result:
    profile = _profile(context, context.args.profile)
    return _one("login", _login(context, profile, context.args.name))


def _create_login(context: _Context) -> _Result:
    args = context.args
    if args.from_environment is not None:
        given = [flag for flag, value in _login_flags(args) if value]
        if given:
            raise _options_conflict(", ".join(f"`{flag}`" for flag in given))
    elif args.semantic_layer_credentials is not None:
        raise ConfigError(
            "options_conflict",
            "`--semantic-layer-credentials` picks what `--from-environment` copies, so give both",
            Exit.USAGE,
        )
    profile = _profile(context, args.profile)
    path = f"sl-profiles/{profile['id']}/logins/"
    if args.if_missing:
        existing = [login for login in context.api.items(path) if login.get("name") == args.name]
        if existing:
            return _one("login", existing[0], created=False)
    if args.from_environment is not None:
        body: dict[str, Any] = {"name": args.name, "from_environment_id": args.from_environment}
        if args.semantic_layer_credentials is not None:
            body["semantic_layer_credentials_name"] = args.semantic_layer_credentials
        return _one("login", context.api.call("POST", path, body), created=True)
    secrets, details = _secrets(args, str(profile.get("adapter_type")))
    if secrets is None:
        raise ConfigError(
            "secret_required",
            "a login needs its secret: `--keyfile`, `--private-key-file`, `--password-env` or"
            " `--secret-env`; or `--from-environment` to copy a dbt environment's Semantic Layer"
            " credentials",
            Exit.USAGE,
        )
    body = {"name": args.name, "login_details": details, "secrets": secrets}
    return _one("login", context.api.call("POST", path, body), created=True)


def _login_flags(args: argparse.Namespace) -> list[tuple[str, Any]]:
    """The login's own fields and secret options, as given."""
    return [
        ("--login-detail", args.login_detail),
        ("--keyfile", args.keyfile),
        ("--private-key-file", args.private_key_file),
        ("--password-env", args.password_env),
        ("--secret-env", args.secret_env),
        ("--private-key-passphrase-env", args.private_key_passphrase_env),
    ]


def _options_conflict(flags: str) -> ConfigError:
    return ConfigError(
        "options_conflict",
        f"`--from-environment` copies the dbt environment's, so give it without {flags}",
        Exit.USAGE,
    )


def _update_login(context: _Context) -> _Result:
    args = context.args
    profile = _profile(context, args.profile)
    login = _login(context, profile, args.name)
    secrets, details = _secrets(args, str(profile.get("adapter_type")), login.get("login_details"))
    body: dict[str, Any] = {}
    if args.new_name:
        body["name"] = args.new_name
    if args.login_detail or secrets is not None:
        body["login_details"] = details
    if secrets is not None:
        body["secrets"] = secrets
    if not body:
        raise ConfigError(
            "nothing_to_update", "give `--name`, `--login-detail` or a secret", Exit.USAGE
        )
    path = f"sl-profiles/{profile['id']}/logins/{login['id']}/"
    return _one("login", context.api.call("PATCH", path, body))


def _delete_login(context: _Context) -> _Result:
    profile = _profile(context, context.args.profile)
    login = _login(context, profile, context.args.name)
    context.api.call("DELETE", f"sl-profiles/{profile['id']}/logins/{login['id']}/")
    return _deleted("login", f"{profile['name']}/{login['name']}")


def _secrets(
    args: argparse.Namespace, adapter: str, current: Any = None
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """
    The secrets the options name, read from their files and variables, if any; and the login's
    fields: `current`'s, then what the secret implies, e.g. Snowflake's `auth_type`, then the
    `--login-detail`s. dbt Cloud checks them.
    """
    details = dict(current) if type(current) is dict else {}
    secrets: dict[str, Any] | None = None
    implied: dict[str, str] = {}
    if args.keyfile is not None:
        secrets = {"keyfile_json": _read_keyfile(args.keyfile)}
        implied = {"method": "service-account-json"}
    elif args.private_key_file is not None:
        key = _read_file(args.private_key_file)
        if "-----BEGIN" not in key or "PRIVATE KEY-----" not in key:
            raise ConfigError(
                "secret_invalid", f"{args.private_key_file} isn't a PEM private key", Exit.USAGE
            )
        secrets = {"private_key": key}
        if args.private_key_passphrase_env:
            secrets["private_key_passphrase"] = _read_env(args.private_key_passphrase_env)
        implied = {"auth_type": "keypair"}
    elif args.password_env is not None:
        secrets = {"password": _read_env(args.password_env)}
        implied = {"auth_type": "password"}
    elif args.secret_env:
        secrets = {key: _read_env(str(variable)) for key, variable in args.secret_env}
    # Only Snowflake's logins name how they authenticate, and BigQuery's with a keyfile.
    if adapter == "snowflake" or "method" in implied:
        details.update(implied)
    details.update(dict(args.login_detail))
    return secrets, details


def _read_keyfile(path: Path) -> dict[str, Any]:
    """A service account's keyfile: the fields dbt Cloud keeps, each checked to be there."""
    try:
        keyfile = json.loads(_read_file(path))
    except ValueError:
        # Without the parser's message, which quotes the file.
        raise ConfigError("secret_invalid", f"{path} isn't JSON", Exit.USAGE) from None
    keyfile = keyfile if type(keyfile) is dict else {}
    missing = [
        name
        for name in BIGQUERY_KEYFILE_FIELDS
        if type(keyfile.get(name)) is not str or not keyfile[name].strip()
    ]
    if missing:
        raise ConfigError(
            "secret_invalid",
            f"{path} isn't a service account's keyfile: it lacks {', '.join(missing)}",
            Exit.USAGE,
            fields={f"secrets.keyfile_json.{name}": "This field is required." for name in missing},
        )
    return {name: keyfile[name] for name in BIGQUERY_KEYFILE_FIELDS}


def _read_file(path: Path) -> str:
    try:
        return path.expanduser().read_text()
    except OSError as error:
        message = f"reading {path} failed: {error.strerror}"
        raise ConfigError("file_unreadable", message, Exit.USAGE) from None


def _read_env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value.strip():
        raise ConfigError("secret_missing", f"the variable `{name}` isn't set", Exit.USAGE)
    return value


def _list_links(context: _Context, route: str, columns: Sequence[str]) -> _Result:
    """The mappings or grants at `route`, with `--profile`, of its logins only."""
    items = context.api.items(route)
    if context.args.profile:
        profile = _profile(context, context.args.profile)
        logins = {
            login.get("id") for login in context.api.items(f"sl-profiles/{profile['id']}/logins/")
        }
        items = [item for item in items if item.get("login_id") in logins]
    return _Result(items, _table(items, columns))


def _create_link(
    context: _Context, route: str, kind: str, key: str, body: dict[str, Any]
) -> _Result:
    """Creates a mapping or grant; with `--if-missing`, unless one has `body`'s `key` and login."""
    login = _login(context, _profile(context, context.args.profile), context.args.login)
    body = {**body, "login_id": login["id"]}
    if context.args.if_missing:
        for item in context.api.items(route):
            if item.get(key) == body[key] and item.get("login_id") == login["id"]:
                return _one(kind, item, created=False)
    return _one(kind, context.api.call("POST", route, body), created=True)


def _list_mappings(context: _Context) -> _Result:
    columns = ("id", "group_id", "login_id", "priority")
    return _list_links(context, "sl-login-group-mappings/", columns)


def _create_mapping(context: _Context) -> _Result:
    group = _account_item_id(context, context.args.group, "groups", "group")
    body = {"group_id": group, "priority": context.args.priority}
    return _create_link(context, "sl-login-group-mappings/", "mapping", "group_id", body)


def _delete_mapping(context: _Context) -> _Result:
    context.api.call("DELETE", f"sl-login-group-mappings/{context.args.id}/")
    return _deleted("mapping", str(context.args.id))


def _list_grants(context: _Context) -> _Result:
    return _list_links(context, "sl-service-token-grants/", ("id", "service_token_id", "login_id"))


def _create_grant(context: _Context) -> _Result:
    ref = context.args.service_token
    body = {"service_token_id": _account_item_id(context, ref, "service-tokens", "service token")}
    return _create_link(context, "sl-service-token-grants/", "grant", "service_token_id", body)


def _delete_grant(context: _Context) -> _Result:
    context.api.call("DELETE", f"sl-service-token-grants/{context.args.id}/")
    return _deleted("grant", str(context.args.id))


def _environment_items(context: _Context) -> list[dict[str, Any]]:
    payload = context.api.environments()
    environments = payload.get("environments") if type(payload) is dict else None
    if type(environments) is not list:
        raise ConfigError("unexpected_response", "the environments aren't a list", Exit.ERROR)
    return environments


def _list_environments(context: _Context) -> _Result:
    environments = _environment_items(context)
    columns = ("name", "profile", "default", "dialect", "dbt_environment_ids")
    return _Result(environments, _table(environments, columns))


def _set_default(context: _Context) -> _Result:
    return _one("environment", context.api.environments("PUT", context.args.name, "/default") or {})


def _delete_environment(context: _Context) -> _Result:
    context.api.environments("DELETE", context.args.name)
    return _deleted("environment", context.args.name)


def _link_jobs(context: _Context) -> _Result:
    return _change_job_links(context, "PUT", context.args.dbt_environments)


def _unlink_jobs(context: _Context) -> _Result:
    return _change_job_links(context, "DELETE", context.args.dbt_environments or [None])


def _change_job_links(
    context: _Context, method: str, dbt_environment_ids: list[int | None]
) -> _Result:
    """One request per dbt environment, or for every one with None; the environment as the last left it."""
    environment: Any = None
    for dbt_environment_id in dict.fromkeys(dbt_environment_ids):
        path = "/jobs" if dbt_environment_id is None else f"/jobs/{dbt_environment_id}"
        environment = context.api.environments(method, context.args.name, path)
    return _one("environment", environment or {})


@dataclass(frozen=True)
class _Gap:
    """Something `status` found missing, and a command filling it, if there's one."""

    code: str
    message: str
    command: tuple[str, ...] | None = None

    def to_json(self) -> dict[str, Any]:
        command = None if self.command is None else list(self.command)
        placeholders = sorted({p for arg in command or () for p in _PLACEHOLDER.findall(arg)})
        return {
            "code": self.code,
            "message": self.message,
            "command": command,
            "placeholders": placeholders,
        }


# Per adapter, `profiles create`'s and `logins create`'s arguments, UPPERCASE ones placeholders.
_CONNECTION_EXAMPLES = {
    "bigquery": ("--connection", "project_id=PROJECT_ID"),
    "snowflake": ("--connection", "account=ACCOUNT", "--connection", "database=DATABASE",
                  "--connection", "warehouse=WAREHOUSE"),
}  # fmt: skip
_SECRET_EXAMPLES = {
    "bigquery": ("--keyfile", "KEYFILE"),
    "snowflake": ("--private-key-file", "PRIVATE_KEY_FILE", "--login-detail", "user=USER",
                  "--login-detail", "role=ROLE"),
}  # fmt: skip


def _status(context: _Context) -> _Result:
    """Everything set up, read-only, as far as the token can see, and every gap in it."""
    api, name = context.api, context.profile
    gaps: list[_Gap] = []

    def config(*args: str) -> tuple[str, ...]:
        return ("dbtsl", "config", *args, *context.dbt_args)

    def fetch(read: Callable[[], list[dict[str, Any]]], what: str) -> list[dict[str, Any]] | None:
        """What `read` reads, or None, its failure a gap: the rest is still reported."""
        try:
            return read()
        except ConfigError as error:
            gaps.append(_Gap(error.code, f"reading {what} failed: {error.message}"))
            return None

    # Without the profiles nothing else can be read, so their failure is the command's.
    profiles = api.items("sl-profiles/")
    logins = {
        str(p["name"]): fetch(
            functools.partial(api.items, f"sl-profiles/{p['id']}/logins/"),
            f"`{p['name']}`'s logins",
        )
        for p in profiles
    }
    mappings = fetch(lambda: api.items("sl-login-group-mappings/"), "the mappings")
    grants = fetch(lambda: api.items("sl-service-token-grants/"), "the grants")
    environments = fetch(lambda: _environment_items(context), "the environments")

    adapters = {str(p["name"]): str(p.get("adapter_type")) for p in profiles}
    if name not in adapters:
        connection = ("--connection", "KEY=VALUE")
        gaps.append(
            _Gap(
                "profile_missing",
                f"no profile `{name}`, the project's (from {context.profile_source}): create"
                " it, or copy a dbt environment's connection with `--from-environment ID`"
                " instead of `--adapter-type` and `--connection`",
                config("profiles", "create", name, "--adapter-type", "ADAPTER_TYPE", *connection),
            )
        )
    links = (mappings or []) + (grants or [])
    for profile, profile_logins in logins.items():
        if profile_logins == []:
            secret = _SECRET_EXAMPLES.get(adapters[profile], ("--password-env", "PASSWORD_VAR"))
            gaps.append(
                _Gap(
                    "login_missing",
                    f"profile `{profile}` has no login: create one, or copy a dbt"
                    " environment's Semantic Layer credentials with `--from-environment ID`"
                    " instead of a secret and login details",
                    config("logins", "create", "--profile", profile, "LOGIN", *secret),
                )
            )
        for login in profile_logins or ():
            if mappings is None or grants is None:
                break
            if not any(link.get("login_id") == login.get("id") for link in links):
                login_name = str(login.get("name"))
                gaps.append(
                    _Gap(
                        "login_unused",
                        f"no group is mapped to, and no service token granted, the login"
                        f" `{profile}/{login_name}`, so nobody runs as it",
                        config("mappings", "create", "--profile", profile, "--login", login_name,
                               "--group", "GROUP", "--priority", "PRIORITY"),
                    )
                )  # fmt: skip
    if environments is not None:
        gaps.extend(_environment_gaps(context, environments, config))
    data = {
        "ready": not gaps,
        "profile": {"name": name, "source": context.profile_source},
        "environment": context.environment,
        "profiles": [{**p, "logins": logins[str(p["name"])]} for p in profiles],
        "mappings": mappings,
        "grants": grants,
        "environments": environments,
        "gaps": [gap.to_json() for gap in gaps],
    }
    return _Result(data, _status_lines(context, data, gaps), Exit.NEEDS_ACTION if gaps else Exit.OK)


def _status_lines(context: _Context, data: Mapping[str, Any], gaps: Sequence[_Gap]) -> list[str]:
    account = context.account
    lines = [f"dbt Cloud account {account.account_id} at {account.api_url}"]
    for profile in data["profiles"]:
        names = ", ".join(str(login.get("name")) for login in profile["logins"] or ()) or "none"
        lines.append(f"  profile {profile['name']} ({profile.get('adapter_type')}): logins {names}")
    environments = ", ".join(
        f"{e.get('name')} on {e.get('profile')}" + (" (default)" if e.get("default") else "")
        for e in data["environments"] or ()
    )
    lines.append(
        f"  {len(data['mappings'] or [])} mappings, {len(data['grants'] or [])} grants,"
        f" environments: {environments or 'none'}"
    )
    lines.append("Ready." if not gaps else f"{len(gaps)} gap(s):")
    for gap in gaps:
        lines.append(f"- {gap.message}")
        if gap.command is not None:
            lines.append(f"    {shlex.join(gap.command)}")
    return lines


def _environment_gaps(
    context: _Context,
    environments: Sequence[Mapping[str, Any]],
    config: Callable[..., tuple[str, ...]],
) -> list[_Gap]:
    gaps: list[_Gap] = []
    environment, name = context.environment, context.profile
    if environment and (
        _ENVIRONMENT_NAME.fullmatch(environment) is None or environment in _RESERVED_ENVIRONMENTS
    ):
        gaps.append(
            _Gap(
                "environment_name_invalid",
                f"the project's environment `{environment}` isn't a lowercase identifier of at"
                f" most 63 characters: set the `{plugin.ENVIRONMENT_VAR}` var",
            )
        )
    found = [
        e
        for e in environments
        if (e.get("name") == environment if environment else e.get("default") is True)
    ]
    if environment is None:
        gaps.append(
            _Gap(
                "environment_unknown",
                "without a dbt profile there's no target to name the project's environment: set"
                f" the `{plugin.ENVIRONMENT_VAR}` var",
            )
        )
    elif not found:
        publish = ("dbtsl", "publish", *_with_var(context.dbt_args, plugin.PROFILE_VAR, name))
        described = f"`{environment}`" if environment else "default"
        gaps.append(
            _Gap(
                "environment_missing", f"no {described} environment: publishing creates it", publish
            )
        )
    elif context.profile_source != "target" and found[0].get("profile") != name:
        gaps.append(
            _Gap(
                "environment_profile_mismatch",
                f"the environment `{found[0].get('name')}` runs as `{found[0].get('profile')}`,"
                f" not `{name}`; an environment's profile can't change",
            )
        )
    if environments and not any(e.get("default") is True for e in environments):
        gaps.append(
            _Gap(
                "default_environment_missing",
                "no environment is the default, which a query naming none reads",
                config("environments", "set-default", str(environments[0].get("name"))),
            )
        )
    return gaps


def _with_var(dbt_args: Sequence[str], name: str, value: str) -> tuple[str, ...]:
    """
    `dbt_args` with the var `name` set to `value`: in the last `--vars`, as dbt reads only it,
    e.g. `--vars '{a: 1}'` becoming `--vars '{"a": 1, "name": "value"}'`, else in a new one.
    """
    args = list(dbt_args)
    index = max((i for i, arg in enumerate(args[:-1]) if arg == "--vars"), default=None)
    if index is None:
        return (*args, "--vars", json.dumps({name: value}))
    # dbt has loaded the project with them, so they're a YAML mapping.
    args[index + 1] = json.dumps({**(safe_load(args[index + 1]) or {}), name: value})
    return tuple(args)
