"""Builds dbt projects' semantics into MetricFlow, and models written in MetricFlow SQL.

- Parse: the semantics the project's YAML declares become a bundle in `target/metricflow/` (see
  `dbt_metricflow_sql.semantics`), validated against the fragment JSON Schema.
- Compile: the first time a model configured with `metricflow=true` compiles, the plugin starts
  the MetricFlow server, metricflow-sql-sidecar's `metricflow-serve` (the `sidecar` extra) unless
  the `metricflow_server` var names another command, over the bundle (see
  `dbt_metricflow_sql.server`), and stops it when the dbt command completes. dbt renders each
  such model's Jinja as usual; the rendered semantic SQL, in the warehouse's own dialect, is then
  sent to the server's `/v1/compile` and replaced with the warehouse SQL it returns. Any
  materialization works, since it only sees the result:

      {{ config(materialized='table', metricflow=true) }}
      SELECT AGG(revenue) AS revenue FROM sales

  The semantic catalog is the project's, so the SQL names tables without one.

  dbt can't see what that SQL reads, so as dbt builds its graph, every such model compiles
  first, and the dbt nodes that build the tables its warehouse SQL reads become its
  dependencies: it builds after them, and selectors such as `+model` include them.
- Publish: `dbt run` and `dbt build` end by publishing the project's bundle to a MetricFlow
  server, after dbt's own `on-run-end` hooks and whether or not the run's nodes succeeded, if the
  `metricflow_publish` var is true, or else the `metricflow_publish_url` var is set; then a failed
  publish fails the run. With neither, and `metricflow_publish` not false, they publish
  automatically if the project declares semantics and `~/.dbt/dbt_cloud.yml` has the project
  `dbt-cloud: project-id` in `dbt_project.yml` names; then a failed publish only warns. The server is the one at `metricflow_publish_url`, else the dbt Cloud
  account's Semantic Layer, from the project's entry in `~/.dbt/dbt_cloud.yml`. The token is
  `DBT_CLOUD_TOKEN`, else, for the Semantic Layer only, that entry's. With the environment to
  publish to, the `metricflow_publish_env` var, else the target's schema, and the dbt Cloud profile
  it runs as if the publish creates it, the `metricflow_publish_profile` var, it goes with each
  request to the server, as a bearer token, `X-Dbt-Catalog` and `X-Dbt-Profile`; never with the
  upload. The token goes only to an `https://` URL, or an `http://` one on this machine.

  In a dbt Cloud deployment job, which needs no configuration: a run there publishes
  automatically to MetricFlow v2 at `MFS_V2_HOST`, with the token `SL_HMAC_AUTH_TOKEN`, both of
  which dbt Cloud gives the run, and to the environment the run's dbt environment is linked to
  (`dbtsl config environments link`), sending neither `X-Dbt-Catalog` nor `X-Dbt-Profile`: who
  can run a job doesn't choose what it overwrites. It publishes only if every node succeeded, and
  never for a pull request's CI run (`DBT_CLOUD_PR_ID`). The `metricflow_publish_url` var still
  takes precedence, and `metricflow_publish` false still switches it off.

  In dbt Cloud's CLI, a developer's run publishes as them, with no configuration either: to v2 at
  `MFS_V2_HOST`, with the run's token and their identity JWT, `DBT_IDENTITY_JWT`, which dbt Cloud
  gives the run, and to the environment and profile a local publish would name. It publishes
  right after the run's parse, before any node builds, as the JWT lasts minutes.
"""

from __future__ import annotations

import atexit
import copy
import ipaddress
import logging
import os
import re
import shlex
import threading
import time
import urllib.parse
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from importlib import metadata
from pathlib import Path
from typing import Any, TypeVar

from dbt.adapters.factory import get_adapter, get_adapter_by_type
from dbt.artifacts.resources.base import FileHash
from dbt.artifacts.resources.types import NodeType
from dbt.artifacts.schemas.results import RunStatus
from dbt.artifacts.schemas.run import RunResult
from dbt.clients.jinja import get_rendered
from dbt.clients.yaml_helper import safe_load
from dbt.compilation import Compiler
from dbt.config.project import Project
from dbt.config.runtime import RuntimeConfig, UnsetProfile
from dbt.context.configured import FQNLookup, generate_macro_context
from dbt.context.target import TargetContext
from dbt.contracts.graph.manifest import Manifest
from dbt.contracts.graph.nodes import HookNode, ManifestSQLNode
from dbt.flags import get_flags
from dbt.graph.graph import Graph
from dbt.plugins.contracts import PluginArtifacts
from dbt.plugins.manager import dbt_hook, dbtPlugin
from dbt.task.run import RunTask
from dbt_common.events.base_types import EventLevel, EventMsg
from dbt_common.events.event_manager_client import add_callback_to_manager
from dbt_common.events.functions import fire_event
from dbt_common.events.types import Note
from dbt_common.exceptions import CompilationError, DbtRuntimeError
from dbt_common.invocation import get_invocation_id

from dbt_metricflow_sql import client
from dbt_metricflow_sql.client import Compiled, MetricFlowError, Published
from dbt_metricflow_sql.dependencies import RelationIndex
from dbt_metricflow_sql.semantics import (
    Files,
    LegacyConverter,
    SemanticsError,
    build_bundle,
    declare_keys,
    skip_rendering_dataset_fields,
    write_bundle,
    zip_bundle,
)
from dbt_metricflow_sql.server import ServerProcess, convert_legacy

logger = logging.getLogger(__name__)

# The config making a model's SQL MetricFlow's.
MODEL_CONFIG = "metricflow"
# The var switching publishing on or off. Unset, a run publishes if `PUBLISH_URL_VAR` is set,
# and else automatically, if it can (see `_publish_target`).
PUBLISH_VAR = "metricflow_publish"
# The var naming the server that `dbt run` and `dbt build` publish the bundle to. Unset, a publish
# goes to the dbt Cloud account's Semantic Layer, from `DBT_CLOUD_CONFIG`.
PUBLISH_URL_VAR = "metricflow_publish_url"
# The dbt Cloud CLI's and Fusion's configuration: each project's account host and token.
DBT_CLOUD_CONFIG = Path.home() / ".dbt" / "dbt_cloud.yml"
# The project in `DBT_CLOUD_CONFIG` whose host and token a publish uses: `dbt_project.yml`'s
# `dbt-cloud: project-id`, else the file's active project.
PROJECT_ID_KEY = "project-id"
# The hosts of dbt Cloud's multi-tenant regions, whose Semantic Layer is `semantic-layer.<host>`.
# Any other host has an account prefix: `<prefix>.<region>.dbt.com` is the Semantic Layer
# `<prefix>.semantic-layer.<region>.dbt.com`.
_MULTI_TENANT_HOSTS = frozenset({"cloud.getdbt.com", "emea.dbt.com", "au.dbt.com"})
_HOST = re.compile(r"[a-z0-9-]+(\.[a-z0-9-]+)+")
_TRUE = frozenset({"true", "yes", "1"})
_FALSE = frozenset({"false", "no", "0"})
# The environment variable holding the bearer token a publish sends the server, as dbt-core's
# artifact upload and Fusion read it. Not a var: vars reach dbt's artifacts, e.g. `manifest.json`.
PUBLISH_TOKEN_ENV = "DBT_CLOUD_TOKEN"
# The var naming the MetricFlow environment a publish is to, e.g. `prod` or `alice/feature-x`,
# which is also the catalog to query it as. Unset, it's the target's schema, which each developer
# already has one of; set but blank, the server publishes to its default one.
ENVIRONMENT_VAR = "metricflow_publish_env"
# The var naming the dbt Cloud profile, a warehouse connection and credential, that the
# environment runs as if the publish creates it.
PROFILE_VAR = "metricflow_publish_profile"
# Transitional: the dbt Cloud project a publish is for, which servers that don't yet resolve
# environments by name publish to the Semantic Layer configuration of, ignoring the catalog. From
# the environment variable, which dbt Cloud's job runs set, else `dbt_project.yml`'s `dbt-cloud:`
# block: Fusion's precedence. Remove once every server resolves environments by name.
PROJECT_ID_ENV = "DBT_CLOUD_PROJECT_ID"
PROJECT_HEADER = "X-Dbt-Project-Id"
# What dbt Cloud gives each job run: its id; the token signing the run's environment, which
# MetricFlow v2 accepts from a deployment job; v2's in-cluster address, where v2 is deployed;
# and, for a pull request's CI run, the pull request.
JOB_RUN_ENV = "DBT_CLOUD_RUN_ID"
JOB_TOKEN_ENV = "SL_HMAC_AUTH_TOKEN"
JOB_URL_ENV = "MFS_V2_HOST"
JOB_PULL_REQUEST_ENV = "DBT_CLOUD_PR_ID"
# What dbt Cloud's CLI gives each run, besides the token and v2's address: that it's the CLI's,
# and its user's identity JWT, which dbt Cloud signed, sent as `IDENTITY_HEADER`.
CLOUD_CLI_CONTEXT_ENV = "DBT_CLOUD_CONTEXT"
CLOUD_CLI_CONTEXT = "cloud-cli"
IDENTITY_JWT_ENV = "DBT_IDENTITY_JWT"
IDENTITY_HEADER = "X-Dbt-Identity"
# Any character but printable ASCII, e.g. the newline in "tok_\nsecret". `http.client`
# rejects one itself, but with an error that echoes the value, which may be a token.
_UNSAFE_HEADER_CHARACTER = re.compile(r"[^\x20-\x7e]")
PUBLISH_COMMANDS = ("run", "build")
SERVER_VAR = "metricflow_server"
# Whether the project's legacy MetricFlow semantics are converted into its bundle: unless it's
# false. Unset, a conversion that fails only warns.
CONVERT_LEGACY_VAR = "metricflow_convert_legacy"
# The bundle's directory, and the server's log, under the target path.
BUNDLE_DIRECTORY = "metricflow"
SERVER_LOG = "metricflow-server.log"
# Where the server command's `convert-legacy` reads the legacy semantic manifest, and writes its
# fragment, in the target path.
LEGACY_DIRECTORY = "metricflow-legacy"

# The unwrapped methods: dbt constructs plugins on every invocation, so wrapping whatever is
# currently installed would stack wrappers.
_original_compile_code: Callable[..., ManifestSQLNode] = Compiler._compile_code  # noqa: SLF001
_original_compile_graph: Callable[..., Graph] = Compiler.compile
_original_after_run: Callable[..., None] = RunTask.after_run


class MetricflowManager:
    """The bundle and server of one dbt invocation, each built or started once."""

    def __init__(self) -> None:
        # Reentrant: starting the server builds the bundle under the same lock.
        self._lock = threading.RLock()
        self._manifest: Manifest | None = None
        self._files: Files = {}
        # The server, once something needs it; or what kept it from starting.
        self._server: ServerProcess | None = None
        self._start_failure: MetricFlowError | SemanticsError | None = None
        # Compilations by dialect, input dialect and semantic SQL, so a model compiles once, as dbt builds its
        # graph, however many times dbt compiles it.
        self._compiled: dict[tuple[str, str | None, str], Compiled] = {}
        # The physical tables each model's compiled SQL reads, by unique id.
        self.tables: dict[str, tuple[tuple[str, ...], ...]] = {}

    def bundle(self, manifest: Manifest, config: RuntimeConfig) -> Files:
        """The bundle of `manifest`, written to the target path on first use."""
        with self._lock:
            if self._manifest is not manifest:
                converts = _converts_legacy(config)
                self._files = build_bundle(
                    manifest,
                    config,
                    convert_legacy=None if converts is False else _legacy_converter(config),
                    legacy_failure_warns=converts is None,
                )
                write_bundle(self._files, _target(config) / BUNDLE_DIRECTORY)
                self._manifest = manifest
            return self._files

    def publish(
        self,
        manifest: Manifest,
        config: RuntimeConfig,
        url: str,
        headers: Mapping[str, str],
    ) -> Published:
        """
        Publishes the bundle of `manifest` to the MetricFlow server at `url`, as a version of the
        bundle named for the project. `headers` go to the server, and never to the upload.
        """
        files = self.bundle(manifest, config)
        if not files:
            raise MetricFlowError("the project declares no semantics to publish")
        return client.publish_bundle(url, config.project_name, zip_bundle(files), headers)

    def url(self, manifest: Manifest, config: RuntimeConfig) -> str:
        """Where the server listens, starting it over the bundle on first use."""
        with self._lock:
            if self._server is None and self._start_failure is None:
                try:
                    self.bundle(manifest, config)

                    def start() -> ServerProcess:
                        command, env = _server_command(config)
                        return ServerProcess(
                            command,
                            _target(config) / BUNDLE_DIRECTORY,
                            catalog=config.project_name,
                            log=_target(config) / SERVER_LOG,
                            cwd=Path(config.project_root),
                            env=env,
                        )

                    self._server = _repairing(config, start)
                    fire_event(Note(msg=f"MetricFlow: started the server at {self._server.url}"))
                except (MetricFlowError, SemanticsError) as error:
                    self._start_failure = error
            server, failure = self._server, self._start_failure
        # Every model that needs the server fails with what kept it from starting.
        if server is None:
            raise MetricFlowError(f"starting the server failed: {failure}") from failure
        return server.url

    def compile(
        self,
        manifest: Manifest,
        config: RuntimeConfig,
        sql: str,
        input_dialect: str | None = None,
    ) -> Compiled:
        """Compiles `sql`, in `input_dialect` if given, else the warehouse's, to the warehouse's."""
        url = self.url(manifest, config)
        # dbt's adapter types are sqlglot's dialect names: bigquery, duckdb, snowflake, ...
        key = (config.credentials.type, input_dialect, sql)
        with self._lock:
            compiled = self._compiled.get(key)
        # Outside the lock, so models compile concurrently on dbt's threads.
        if compiled is None:
            compiled = client.compile_sql(url, sql, config.credentials.type, input_dialect)
            with self._lock:
                self._compiled[key] = compiled
        return compiled

    def stop(self) -> None:
        with self._lock:
            server, self._server = self._server, None
        if server is not None:
            server.stop()


_manager = MetricflowManager()


class MetricFlowPlugin(dbtPlugin):
    def initialize(self) -> None:  # noqa: PLR6301
        global _manager  # noqa: PLW0603
        # A server an earlier invocation left, e.g. one whose command didn't complete.
        _manager.stop()
        _manager = MetricflowManager()
        Compiler._compile_code = _compile_code  # noqa: SLF001
        Compiler.compile = _compile_graph
        RunTask.after_run = _after_run
        declare_keys(model_configs=(MODEL_CONFIG,))
        skip_rendering_dataset_fields()
        # dbt resets its event callbacks as each invocation starts, before plugins initialize.
        add_callback_to_manager(_stop_on_command_completed)

    @dbt_hook  # ty: ignore[dynamic-function-decorator-return]
    def get_manifest_artifacts(self, manifest: Manifest) -> PluginArtifacts:  # noqa: PLR6301
        # Written itself, as a directory rather than one artifact; the adapter's config is the
        # invocation's.
        config = get_adapter_by_type(manifest.metadata.adapter_type).config
        _manager.bundle(manifest, config)
        if _publishes_at_parse(config):
            publishing = _publishing(config)
            assert publishing is not None, "`_publishes_at_parse` checked it"
            outcome = publish(manifest, config, publishing)
            # A required publish that failed fails the command, as it would at the run's end.
            if outcome is not None and not outcome.succeeded:
                raise MetricFlowError(outcome.message)
        return {}


def _publishes_at_parse(config: RuntimeConfig) -> bool:
    """
    Whether `dbt run` or `dbt build` publishes as soon as it parses, rather than as it ends: in dbt
    Cloud's CLI, whose user's identity JWT outlives few builds. A publish that can't start says why
    as the run ends.
    """
    if get_flags().WHICH not in PUBLISH_COMMANDS:
        return False
    try:
        publishing = _publishing(config)
        url = _rendered_var(config, PUBLISH_URL_VAR)
    except MetricFlowError:
        return False
    # As `_publish_target` chooses, without reading `DBT_CLOUD_CONFIG`.
    return (
        publishing is not None
        and url is None
        and _job_target() is None
        and _cloud_cli_target() is not None
    )


def _stop_on_command_completed(event: EventMsg) -> None:
    if event.info.name == "CommandCompleted":
        _manager.stop()


# The process exits without completing a command, e.g. on an error before dbt's postflight.
# A lambda, as `initialize` replaces the manager.
atexit.register(lambda: _manager.stop())  # noqa: PLW0108


def _target(config: RuntimeConfig) -> Path:
    return Path(config.project_target_path)


def _server_command(config: RuntimeConfig) -> tuple[list[str], dict[str, str] | None]:
    """
    The root project's `metricflow_server` var: a command, as a list of arguments or a string to
    split as a shell would. Rendered as a model's `var()` would be, so Jinja such as `env_var()`
    in it applies. Without it, metricflow-sql-sidecar's `metricflow-serve`, which the `sidecar`
    extra installs: a project without MetricFlow models never runs a server, so needn't install it.
    With the command, the environment to run it in: None, this process's, for the var's.
    """
    command = _configured_server(config)
    if command:
        return command, None
    try:
        from metricflow_sql_sidecar import server_command  # noqa: PLC0415 - an optional extra

        # On Linux, its payload, not its executable: the executable's launcher needs /proc there,
        # which some sandboxed environments don't mount.
        sidecar = server_command()
        return sidecar.argv, sidecar.env
    except (ImportError, FileNotFoundError) as e:
        raise MetricFlowError(
            f"{e}: install dbt-metricflow-sql[sidecar], or set the `{SERVER_VAR}` var to the "
            "command that runs the MetricFlow server"
        ) from e
    except (OSError, ValueError) as e:
        raise MetricFlowError(
            f"unpacking metricflow-sql-sidecar's server failed: {e}; reinstall "
            f"dbt-metricflow-sql[sidecar], or set the `{SERVER_VAR}` var to the command that runs "
            "the MetricFlow server"
        ) from e


_T = TypeVar("_T")


def _repairing(config: RuntimeConfig, run: Callable[[], _T]) -> _T:
    """
    `run`, and once more if it fails and metricflow-sql-sidecar finds its install damaged and
    unpacks it again. Not for the `metricflow_server` var's command, which this doesn't install.
    """
    try:
        return run()
    except MetricFlowError:
        if _configured_server(config) or not _repaired_sidecar():
            raise
    return run()


def _repaired_sidecar() -> bool:
    """Whether metricflow-sql-sidecar found its install damaged, and unpacked it again."""
    try:
        from metricflow_sql_sidecar import repair_server  # noqa: PLC0415 - an optional extra

        return repair_server()
    except (ImportError, FileNotFoundError):
        return False  # no sidecar to repair
    except (OSError, ValueError) as error:
        fire_event(
            Note(msg=f"MetricFlow: couldn't check metricflow-sql-sidecar's install: {error}")
        )
        return False


def _configured_server(config: RuntimeConfig) -> list[str]:
    """The `metricflow_server` var's command, as `_server_command` reads it; empty without it."""
    context = generate_macro_context(config)
    value = context["var"](SERVER_VAR, None)
    if type(value) is list:
        return [str(get_rendered(str(argument), context)) for argument in value]
    if value is not None:
        return shlex.split(str(get_rendered(str(value), context)))
    return []


def _var(config: Project, name: str) -> str | None:
    """
    The root project's var `name`, rendered as a model's `var()` would be, so Jinja such as
    `env_var()` and `target` in it applies, and stripped; None if it's not set. A project loaded
    without a profile has no target: dbt renders `dbt_project.yml` then with `target`'s fields
    blank, and so does this.
    """
    if isinstance(config, RuntimeConfig):
        context = generate_macro_context(config)
        value = context["var"](name, None)
    else:
        cli_vars = get_flags().VARS
        target = UnsetProfile().to_target_dict()
        context = TargetContext(target, cli_vars).to_dict()
        # As `var()`'s precedence: the command line's, then the project's.
        project_vars = config.vars.vars_for(FQNLookup(config.project_name), "")
        value = cli_vars[name] if name in cli_vars else project_vars.get(name)
    if value is None:
        return None
    return str(get_rendered(str(value), context)).strip()


def _rendered_var(config: Project, name: str) -> str | None:
    """The var `name` (see `_var`); None if it's not set, or renders to nothing."""
    return _var(config, name) or None


@dataclass(frozen=True)
class _PublishTarget:
    url: str
    # The token `DBT_CLOUD_CONFIG` holds for `url`'s account, sent only to `url`.
    token: str | None = field(default=None, repr=False)
    # A dbt Cloud job run's own: v2's address and the run's token, from dbt Cloud (see `_job_target`).
    job: bool = False
    # A dbt Cloud CLI run's user's identity JWT, sent beside the run's token (see `_cloud_cli_target`).
    identity: str | None = field(default=None, repr=False)


def _cloud_cli_target() -> _PublishTarget | None:
    """
    Where a dbt Cloud CLI run publishes, as its user: MetricFlow v2 at `JOB_URL_ENV`, with the
    run's token and the user's identity JWT. None outside one, or where it has no v2 address.
    """
    if os.environ.get(CLOUD_CLI_CONTEXT_ENV, "").strip() != CLOUD_CLI_CONTEXT:
        return None
    url = os.environ.get(JOB_URL_ENV, "").strip()
    token = os.environ.get(JOB_TOKEN_ENV, "").strip()
    identity = os.environ.get(IDENTITY_JWT_ENV, "").strip()
    if not (url and token and identity):
        return None
    return _PublishTarget(url, token, identity=identity)


def _job_target() -> _PublishTarget | None:
    """
    Where a dbt Cloud deployment job's run publishes: MetricFlow v2 at `JOB_URL_ENV`, with the
    run's token, `JOB_TOKEN_ENV`. None outside a job run, in a pull request's CI run, or where dbt
    Cloud gives the run no v2 address.
    """
    url = os.environ.get(JOB_URL_ENV, "").strip()
    token = os.environ.get(JOB_TOKEN_ENV, "").strip()
    if not (url and token and os.environ.get(JOB_RUN_ENV, "").strip()):
        return None
    if os.environ.get(JOB_PULL_REQUEST_ENV, "").strip():
        return None
    return _PublishTarget(url, token, job=True)


class _Publishing:
    """Whether a run publishes: required, so a failed publish fails the run, or automatic."""

    REQUIRED = "required"
    AUTOMATIC = "automatic"


def _converts_legacy(config: RuntimeConfig) -> bool | None:
    """
    The `CONVERT_LEGACY_VAR` var, None if it's not set. Raises `MetricFlowError` for one that
    isn't a boolean.
    """
    switch = _rendered_var(config, CONVERT_LEGACY_VAR)
    if switch is None:
        return None
    if switch.lower() in _FALSE:
        return False
    if switch.lower() in _TRUE:
        return True
    raise MetricFlowError(f"the `{CONVERT_LEGACY_VAR}` var must be true or false")


def _legacy_converter(config: RuntimeConfig) -> LegacyConverter:
    """
    The server command's `convert-legacy`, run on the project's legacy semantic manifest in
    `target/`, and cached there. Parse needs the server command only for a project with legacy
    semantics, and only when they've changed: the sidecar is unpacked only then.
    """

    def convert(
        manifest: dict[str, Any], check: Callable[[dict[str, Any]], None]
    ) -> tuple[dict[str, Any], list[str]]:
        # What the conversion depends on besides its input. The sidecar's version stands for its
        # command.
        identity = {
            "command": _configured_server(config),
            "versions": {name: _version(name) for name in _CONVERTER_DISTRIBUTIONS},
        }
        return _repairing(
            config,
            lambda: convert_legacy(
                lambda: _server_command(config),
                identity,
                manifest,
                _target(config) / LEGACY_DIRECTORY,
                bundle=config.project_name,
                dialect=config.credentials.type,
                cwd=Path(config.project_root),
                check=check,
            ),
        )

    return convert


# The distributions whose versions are part of a legacy conversion's cache key.
_CONVERTER_DISTRIBUTIONS = ("metricflow-sql", "metricflow-sql-sidecar")


def _version(distribution: str) -> str | None:
    """`distribution`'s installed version, None if it isn't installed."""
    try:
        return metadata.version(distribution)
    except metadata.PackageNotFoundError:
        return None


def _publishing(config: RuntimeConfig) -> str | None:
    """
    How a run publishes (see `_Publishing`), or None if it doesn't: `PUBLISH_VAR` true, or unset
    with `PUBLISH_URL_VAR` set, requires it; false switches it off; unset with no URL, it's
    automatic. Raises `MetricFlowError` for a switch that isn't a boolean.
    """
    switch = _rendered_var(config, PUBLISH_VAR)
    if switch is None:
        if _rendered_var(config, PUBLISH_URL_VAR) is not None:
            return _Publishing.REQUIRED
        return _Publishing.AUTOMATIC
    if switch.lower() in _TRUE:
        return _Publishing.REQUIRED
    if switch.lower() in _FALSE:
        return None
    raise MetricFlowError(f"the `{PUBLISH_VAR}` var must be true or false")


def _publish_target(config: Project, publishing: str) -> _PublishTarget | None:
    """
    Where a run publishes: the server `PUBLISH_URL_VAR` names, else the dbt Cloud account's
    Semantic Layer (see `_dbt_cloud_target`). An automatic publish goes only to the Semantic Layer
    of the project `dbt_project.yml` names, and None if `DBT_CLOUD_CONFIG` doesn't exist or `dbt_project.yml` names
    no project: the file's active project may be another account's. Raises `MetricFlowError` for
    a Semantic Layer it can't find.
    """
    url = _rendered_var(config, PUBLISH_URL_VAR)
    if url is not None:
        return _PublishTarget(url)
    job = _job_target() or _cloud_cli_target()
    if job is not None:
        return job
    if publishing == _Publishing.AUTOMATIC and (
        not (config.dbt_cloud or {}).get(PROJECT_ID_KEY) or not DBT_CLOUD_CONFIG.is_file()
    ):
        return None
    return _dbt_cloud_target(config)


def _dbt_cloud_target(config: Project) -> _PublishTarget:
    """
    The Semantic Layer of the dbt Cloud account of the project's entry in `DBT_CLOUD_CONFIG` (see
    `_dbt_cloud_entry`), with the entry's token.
    """
    entry = _dbt_cloud_entry(config)
    host = str(entry.get("account-host") or "")
    token = str(entry.get("token-value") or "").strip() or None
    return _PublishTarget(_semantic_layer_url(host), token)


def _dbt_cloud_entry(
    config: Project, needs: str = f"publishing needs the `{PUBLISH_URL_VAR}` var"
) -> dict[str, Any]:
    """
    The project's entry in `DBT_CLOUD_CONFIG`: `dbt_project.yml`'s `dbt-cloud: project-id`, else
    the file's active project. Raises `MetricFlowError` naming what's missing: without the file,
    `needs`, what would do instead, and how to get it. Never echoes the file, which holds tokens:
    YAML's errors quote the line they're on.
    """
    path = DBT_CLOUD_CONFIG
    try:
        document = safe_load(path.read_text())
    except FileNotFoundError:
        raise MetricFlowError(
            f"{needs}, or {path}. Download it from the dbt platform, in your profile settings"
            f" under CLI, and save it as {path}"
        ) from None
    # Any error from the YAML parser, whose messages quote the file.
    except Exception as e:
        raise MetricFlowError(f"reading {path} failed ({type(e).__name__})") from None
    if not isinstance(document, dict):
        raise MetricFlowError(f"{path} has no projects")
    context = document.get("context")
    active = context.get("active-project") if isinstance(context, dict) else None
    project_id = (config.dbt_cloud or {}).get(PROJECT_ID_KEY) or active
    if project_id is None:
        raise MetricFlowError(
            f"set `dbt-cloud: {PROJECT_ID_KEY}` in `dbt_project.yml`, or an active project in {path}"
        )
    projects = document.get("projects")
    entries = [
        entry
        for entry in (projects if isinstance(projects, list) else [])
        if isinstance(entry, dict)
        and str(entry.get(PROJECT_ID_KEY, "")).strip() == str(project_id).strip()
    ]
    if not entries:
        raise MetricFlowError(f"{path} has no project {str(project_id).strip()}")
    entry: dict[str, Any] = entries[0]
    return entry


def _semantic_layer_url(account_host: str) -> str:
    """The URL of the Semantic Layer of the dbt Cloud account at `account_host`."""
    return f"https://{_semantic_layer_host(account_host)}"


def _semantic_layer_host(account_host: str) -> str:
    """
    The Semantic Layer's host for the dbt Cloud account at `account_host`, e.g.
    `ab123.semantic-layer.us1.dbt.com` for `ab123.us1.dbt.com`. Raises `MetricFlowError` for a
    `account_host` that isn't a host name.
    """
    host = account_host.strip().lower().removeprefix("https://").rstrip("/")
    if _HOST.fullmatch(host) is None:
        raise MetricFlowError(f"dbt Cloud's account host `{account_host}` isn't a host name")
    if host in _MULTI_TENANT_HOSTS:
        return f"semantic-layer.{host}"
    prefix, _, region = host.partition(".")
    return f"{prefix}.semantic-layer.{region}"


def _check_header_value(setting: str, value: str) -> None:
    """
    Raises `MetricFlowError` naming `setting`, e.g. an environment variable, if `value` can't be
    a header's. Never echoes `value`, which may be a credential.
    """
    if _UNSAFE_HEADER_CHARACTER.search(value):
        raise MetricFlowError(
            f"{setting} must be printable ASCII, with no newline or other control character"
        )


def _may_receive_token(url: str) -> bool:
    """
    Whether the server at `url` may be sent the token: over `https://`, or over `http://` to this
    machine, i.e. `localhost` or a loopback IP such as `127.0.0.1` or `[::1]`. A name is never
    resolved, since a resolver could point any name at loopback. The token is often set in CI for
    other dbt tools, so a mistyped or `http://` URL mustn't receive it.
    """
    parts = urllib.parse.urlsplit(url)
    if parts.scheme == "https":
        return True
    if parts.scheme != "http" or parts.hostname is None:
        return False
    if parts.hostname == "localhost":
        return True
    try:
        return ipaddress.ip_address(parts.hostname).is_loopback
    except ValueError:
        return False


def _project_id(config: Project) -> str | None:
    """
    The dbt Cloud project's id: `PROJECT_ID_ENV`, else `dbt-cloud: project-id` in `dbt_project.yml`,
    which dbt has rendered, so `env_var()` works in it. None if neither is set. Raises
    `MetricFlowError` unless it's a positive integer, as YAML's `160` or `"160"`.
    """
    setting = f"the `{PROJECT_ID_ENV}` environment variable"
    value = os.environ.get(PROJECT_ID_ENV, "").strip()
    if not value:
        setting = f"`dbt-cloud: {PROJECT_ID_KEY}` in `dbt_project.yml`"
        value = str((config.dbt_cloud or {}).get(PROJECT_ID_KEY) or "").strip()
    if not value:
        return None
    # ASCII digits only: `str.isdigit` also accepts e.g. "²".
    if not re.fullmatch(r"[0-9]+", value) or int(value) == 0:
        raise MetricFlowError(f"{setting} must be a dbt Cloud project's id, a positive integer")
    return str(int(value))


def _token_headers(target: _PublishTarget) -> dict[str, str]:
    """
    The bearer token to send `target`: `PUBLISH_TOKEN_ENV`, else the target's own; none if neither
    is set, as a server without authentication needs none. Raises `MetricFlowError` for a token
    that can't be a header's, or with a URL that mustn't receive it.
    """
    url = target.url
    if target.job or target.identity is not None:
        # dbt Cloud's own token, to dbt Cloud's own in-cluster address: both came from the run's
        # environment, so plain `http://` is as dbt Cloud reaches its other in-cluster services.
        assert target.token is not None
        _check_header_value(f"the `{JOB_TOKEN_ENV}` environment variable", target.token)
        headers = {"Authorization": f"Bearer {target.token}"}
        if target.identity is not None:
            _check_header_value(f"the `{IDENTITY_JWT_ENV}` environment variable", target.identity)
            headers[IDENTITY_HEADER] = target.identity
        return headers
    token, setting = os.environ.get(PUBLISH_TOKEN_ENV, "").strip(), PUBLISH_TOKEN_ENV
    if not token and target.token:
        token, setting = target.token, f"the token in {DBT_CLOUD_CONFIG}"
    if not token:
        return {}
    _check_header_value(
        setting
        if setting != PUBLISH_TOKEN_ENV
        else f"the `{PUBLISH_TOKEN_ENV}` environment variable",
        token,
    )
    if not _may_receive_token(url):
        raise MetricFlowError(
            f"`{PUBLISH_TOKEN_ENV}` is set, so the server's URL must be `https://`, or `http://`"
            " to `localhost` or a loopback IP, e.g. `http://127.0.0.1:8080`; nothing was sent"
        )
    return {"Authorization": f"Bearer {token}"}


def _environment(config: Project) -> str | None:
    """
    The MetricFlow environment the project publishes to and is queried in: the
    `metricflow_publish_env` var, else the target's schema. Blank for the server's default; None
    for a project loaded without a profile and the var, as it has no target.
    """
    environment = _var(config, ENVIRONMENT_VAR)
    if environment is None:
        if not isinstance(config, RuntimeConfig):
            return None
        # dbt writes each developer's models to their own schema, so it names their environment.
        environment = str(config.credentials.schema or "").strip()
    return environment


def _checked_headers(settings: tuple[tuple[str, str, str | None], ...]) -> dict[str, str]:
    """The headers `(setting, header, value)` with a value, checked to be header values."""
    headers: dict[str, str] = {}
    for setting, header, value in settings:
        if value:
            _check_header_value(setting, value)
            headers[header] = value
    return headers


def _publish_headers(config: RuntimeConfig, target: _PublishTarget) -> dict[str, str]:
    """
    The headers a publish to `target` sends the server:
    - a bearer token (see `_token_headers`);
    - the environment to publish to (see `_environment`);
    - the profile it runs as if the publish creates it, the `metricflow_publish_profile` var;
    - transitionally, the dbt Cloud project (see `_project_id`), for servers that still need it.
    Each is sent only if set and not blank: one without the environment publishes to its
    default. Raises `MetricFlowError` for a value that can't be a header's, and for a token with a
    URL that mustn't receive it.
    """
    headers = _token_headers(target)
    if target.job:
        # The server publishes a job to the environment its dbt environment is linked to.
        return headers
    headers.update(
        _checked_headers(
            (
                (f"the `{ENVIRONMENT_VAR}` var", client.CATALOG_HEADER, _environment(config)),
                (
                    f"the `{PROFILE_VAR}` var",
                    client.PROFILE_HEADER,
                    _rendered_var(config, PROFILE_VAR),
                ),
            ),
        )
    )
    project_id = _project_id(config)
    if project_id is not None:
        headers[PROJECT_HEADER] = project_id
    return headers


@dataclass(frozen=True)
class SemanticLayer:
    """A MetricFlow server to read the project's environment on: query, compile and search it."""

    url: str
    # The token, and the catalog naming the environment, if any.
    headers: Mapping[str, str] = field(repr=False)
    # The dialect queries' semantic SQL is written in: the target warehouse's, e.g. `bigquery`, as
    # a MetricFlow model's is, so a query reads the same here as with `--local`.
    input_dialect: str | None = None


def semantic_layer(config: Project) -> SemanticLayer:
    """
    The server the project publishes to (see `_publish_target`), whatever the `metricflow_publish`
    var says, with the headers reading the environment it publishes to there: the token (see
    `_token_headers`), and the environment (see `_environment`) as the Trino catalog; queries are
    read in the target's dialect. A project loaded without a profile, as dbt Cloud's CLI's users
    have none, has no target: then the server's default environment, unless the var names one, and
    the server's default dialect. Raises `MetricFlowError` for a server it can't find, or a header
    it can't send.
    """
    target = _publish_target(config, _Publishing.REQUIRED)
    assert target is not None, "a required publish always has a target"
    headers = _token_headers(target)
    headers.update(
        _checked_headers(
            ((f"the `{ENVIRONMENT_VAR}` var", client.TRINO_CATALOG_HEADER, _environment(config)),),
        )
    )
    # dbt's adapter types are sqlglot's dialect names: bigquery, duckdb, snowflake, ...
    dialect = config.credentials.type if isinstance(config, RuntimeConfig) else None
    return SemanticLayer(url=target.url, headers=headers, input_dialect=dialect)


@dataclass(frozen=True)
class DbtCloudAccount:
    """The dbt Cloud account the project publishes to, for `dbtsl config` to set up."""

    # dbt Cloud's API, e.g. `https://ab123.us1.dbt.com`.
    api_url: str
    account_id: int
    # The headers authenticating to `api_url`: the bearer token.
    api_headers: Mapping[str, str] = field(repr=False)
    # Where the token came from, e.g. `DBT_CLOUD_TOKEN`; never the token itself.
    token_source: str
    # The server the project publishes to (see `_publish_target`), and the headers authenticating
    # to it, as a publish sends them.
    semantic_layer_url: str
    semantic_layer_headers: Mapping[str, str] = field(repr=False)


def dbt_cloud_account(
    config: Project, account_host: str | None = None, account_id: str | None = None
) -> DbtCloudAccount:
    """
    The dbt Cloud account of the project's entry in `DBT_CLOUD_CONFIG` (see `_dbt_cloud_entry`),
    or of `account_host` and `account_id` where they're given, then not needing the file. The
    token is `PUBLISH_TOKEN_ENV`, else the entry's. A host may name its scheme: `http://` only for
    this machine's, e.g. a test's. Raises `MetricFlowError` naming what's missing.
    """
    entry: Mapping[str, Any] = {}
    if account_host is None or account_id is None:
        entry = _dbt_cloud_entry(
            config, needs="setting up dbt Cloud needs `--account-host` and `--account-id`"
        )
    host = (account_host or str(entry.get("account-host") or "")).strip().rstrip("/")
    if not host:
        raise MetricFlowError(f"{DBT_CLOUD_CONFIG}'s project has no `account-host`")
    raw_id = (account_id or str(entry.get("account-id") or "")).strip()
    # ASCII digits only, as `_project_id`'s.
    if not re.fullmatch(r"[0-9]+", raw_id) or int(raw_id) == 0:
        raise MetricFlowError("dbt Cloud's account id must be a positive integer")
    scheme, separator, _ = host.partition("://")
    api_url = host if separator and scheme in ("http", "https") else f"https://{host}"
    entry_token = str(entry.get("token-value") or "").strip() or None
    token_source = str(DBT_CLOUD_CONFIG)
    if os.environ.get(PUBLISH_TOKEN_ENV, "").strip():
        token_source = PUBLISH_TOKEN_ENV
    api_headers = _token_headers(_PublishTarget(api_url, entry_token))
    if not api_headers:
        raise MetricFlowError(
            f"setting up dbt Cloud needs a token: `{PUBLISH_TOKEN_ENV}`, or {DBT_CLOUD_CONFIG}'s"
        )
    # As a publish finds its server: the var's gets only `PUBLISH_TOKEN_ENV`.
    url = _rendered_var(config, PUBLISH_URL_VAR)
    target = _PublishTarget(url) if url else _PublishTarget(_semantic_layer_url(host), entry_token)
    return DbtCloudAccount(
        api_url=api_url,
        account_id=int(raw_id),
        api_headers=api_headers,
        token_source=token_source,
        semantic_layer_url=target.url,
        semantic_layer_headers=_token_headers(target),
    )


def dbt_cloud_project_id(config: Project) -> int | None:
    """
    The dbt Cloud project's id (see `_project_id`), else the active project of `DBT_CLOUD_CONFIG`,
    if there's the file; None if neither names one.
    """
    project_id = _project_id(config)
    if project_id is None and DBT_CLOUD_CONFIG.exists():
        project_id = str(_dbt_cloud_entry(config).get(PROJECT_ID_KEY) or "").strip()
        if not re.fullmatch(r"[0-9]+", project_id) or int(project_id) == 0:
            raise MetricFlowError(
                f"{DBT_CLOUD_CONFIG}'s `{PROJECT_ID_KEY}` must be a positive integer"
            )
    return None if project_id is None else int(project_id)


def publish_environment(config: Project) -> str | None:
    """The MetricFlow environment the project publishes to (see `_environment`)."""
    return _environment(config)


def publish_profile(config: Project) -> str | None:
    """The dbt Cloud profile a publish creates its environment on: the `PROFILE_VAR` var."""
    return _rendered_var(config, PROFILE_VAR)


def local_url(manifest: Manifest, config: RuntimeConfig) -> str:
    """
    The URL of the server the plugin runs over the project's bundle to compile its models,
    starting it on first use; it stops as the process exits. Raises `MetricFlowError` if it can't
    start.
    """
    return _manager.url(manifest, config)


def compile_locally(
    manifest: Manifest, config: RuntimeConfig, sql: str, input_dialect: str | None = None
) -> Compiled:
    """
    Compiles semantic SQL as a MetricFlow model's is, on the server `local_url` runs: read in
    `input_dialect` if given, else the warehouse's.
    """
    return _manager.compile(manifest, config, sql, input_dialect)


@dataclass(frozen=True)
class PublishOutcome:
    """A publish that was attempted: whether it succeeded, and what to report of it."""

    succeeded: bool
    message: str


def publish(
    manifest: Manifest,
    config: RuntimeConfig,
    publishing: str = _Publishing.REQUIRED,
    *,
    run_succeeded: bool | None = None,
) -> PublishOutcome | None:
    """
    Publishes the bundle of `manifest` (see `_publish_target` and `_publish_headers`), reporting a
    success as dbt events. None if there was nothing to publish automatically, or an automatic
    publish failed, which is reported as a warning. A dbt Cloud job's run publishes only if
    `run_succeeded`, so a failed run never replaces what the account queries.
    """
    target: _PublishTarget | None = None
    try:
        target = _publish_target(config, publishing)
        if target is None:
            return None
        if target.job and run_succeeded is False:
            fire_event(Note(msg="MetricFlow: not publishing, since the run didn't succeed"))
            return None
        # A project without semantics has nothing to publish automatically.
        if publishing == _Publishing.AUTOMATIC and not _manager.bundle(manifest, config):
            return None
        headers = _publish_headers(config, target)
        published = _manager.publish(manifest, config, target.url, headers)
    except (MetricFlowError, SemanticsError) as error:
        message = f"MetricFlow: {error}"
        if publishing != _Publishing.AUTOMATIC:
            return PublishOutcome(succeeded=False, message=message)
        # Only a warning: a run that didn't ask to publish, e.g. offline, mustn't fail.
        message += f"; set the `{PUBLISH_VAR}` var to false to stop publishing automatically"
        fire_event(Note(msg=message), level=EventLevel.WARN)
        return None
    outcome = "published" if published.changed else "already published"
    message = f"{outcome} `{published.name}` version {published.version}"
    if published.catalog is not None:
        message += f" to catalog `{published.catalog}`"
    fire_event(Note(msg=f"MetricFlow: {message}"))
    if target.job and run_succeeded is True:
        try:
            client.refresh_indexes(target.url, headers, get_invocation_id())
        except Exception as error:
            # The models and registry are already committed. A later build can refresh the indexes.
            fire_event(
                Note(msg=f"MetricFlow: could not request document index refresh: {error}"),
                level=EventLevel.WARN,
            )
    # A job's server is v2's in-cluster address, which no client can query at.
    if published.catalog is not None and not target.job:
        fire_event(
            Note(
                msg=f"MetricFlow: query it with a Trino client at {target.url}, catalog"
                f" `{published.catalog}`"
            )
        )
    return PublishOutcome(succeeded=True, message=message)


def _after_run(self: RunTask, adapter: Any, results: Any) -> None:
    """Ends a `dbt run` or `dbt build`, after dbt's own `on-run-end` hooks, with the publish."""
    _original_after_run(self, adapter, results)
    if get_flags().WHICH not in PUBLISH_COMMANDS:
        return
    if _publishes_at_parse(self.config):
        return
    assert self.manifest is not None, "set before a run"
    started = time.time()
    outcome: PublishOutcome | None
    try:
        publishing = _publishing(self.config)
    except MetricFlowError as error:
        outcome = PublishOutcome(succeeded=False, message=f"MetricFlow: {error}")
    else:
        if publishing is None:
            return
        outcome = publish(
            self.manifest,
            self.config,
            publishing,
            run_succeeded=bool(self.interpret_results(results)),
        )
    # dbt fails a run with any result that isn't a success, even a skipped one, so there's none
    # for an automatic publish that failed.
    if outcome is None:
        return
    status = RunStatus.Success if outcome.succeeded else RunStatus.Error
    # A result of its own, as an `on-run-end` hook has, so a failure fails the run, as one does.
    # dbt's end-of-run summary reports a failure, from the result's message.
    self.node_results.append(
        RunResult(
            status=status,
            thread_id="main",
            timing=[],
            message=outcome.message,
            adapter_response={},
            execution_time=time.time() - started,
            failures=0 if outcome.succeeded else 1,
            node=_publish_node(self.config),
        )
    )


def _publish_node(config: RuntimeConfig) -> HookNode:
    """The node the publish's result is of, named like a hook of the project."""
    name = "metricflow-publish"
    path = f"hooks/{name}.sql"
    return HookNode(
        database=config.credentials.database,
        schema=config.credentials.schema,
        name=name,
        resource_type=NodeType.Operation,
        package_name=config.project_name,
        path=path,
        original_file_path=path,
        unique_id=f"operation.{config.project_name}.{name}",
        fqn=[config.project_name, "hooks", name],
        alias=name,
        checksum=FileHash.from_contents(""),
    )


def _compile_code(
    self: Compiler,
    node: ManifestSQLNode,
    manifest: Manifest,
    extra_context: dict[str, Any] | None = None,
) -> ManifestSQLNode:
    node = _original_compile_code(self, node, manifest, extra_context)
    if node.config.get(MODEL_CONFIG):
        assert node.compiled_code is not None, "set by dbt's `_compile_code`"
        try:
            compiled = _manager.compile(manifest, self.config, node.compiled_code)
        except MetricFlowError as e:
            raise CompilationError(f"MetricFlow: {e}", node=node) from e
        node.compiled_code = compiled.sql
        _manager.tables[node.unique_id] = compiled.tables
    return node


def _compile_graph(self: Compiler, manifest: Manifest, *args: Any, **kwargs: Any) -> Graph:
    """dbt's graph of `manifest`, with MetricFlow models depending on the nodes they read."""
    _add_dependencies(self, manifest)
    return _original_compile_graph(self, manifest, *args, **kwargs)


def _add_dependencies(compiler: Compiler, manifest: Manifest) -> None:
    """
    Compiles every MetricFlow model, to add the nodes building the tables it reads to its
    dependencies. A model that fails to compile keeps the ones it declares, and fails again
    alone when it runs, rather than failing every command that builds the graph.
    """
    models = [
        node
        for node in manifest.nodes.values()
        if node.resource_type == NodeType.Model and node.config.get(MODEL_CONFIG)
    ]
    if not models:
        return
    # `_compile_code` writes the target path's `compiled/` directory.
    compiler.initialize()
    relations = RelationIndex(manifest)
    # Connections open lazily, so this only connects for models whose Jinja queries.
    with get_adapter(compiler.config).connection_named("metricflow"):
        for model in models:
            try:
                # A copy, as compiling sets fields, e.g. constraints' compiled `to`, that dbt
                # expects to set once, when the model runs.
                compiler._compile_code(copy.deepcopy(model), manifest, {})  # noqa: SLF001
            except DbtRuntimeError:
                continue
            tables = _manager.tables.get(model.unique_id, ())
            for unique_id in relations.nodes(tables):
                if unique_id != model.unique_id and unique_id not in model.depends_on.nodes:
                    model.depends_on.nodes.append(unique_id)
