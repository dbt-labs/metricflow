"""`dbtsl`: MetricFlow's commands for a dbt project, which dbt's own CLI can't be extended with.

- `dbtsl publish [dbt parse arguments]`: publishes the project's semantics, as `dbt run` and
  `dbt build` end by doing, without building anything. It parses the project with `dbt parse`,
  passing it every other argument, e.g. `--target prod`, `--project-dir` or `--vars`, and
  publishes the bundle of the manifest it parsed, to the server and environment the
  `metricflow_publish_*` vars name. Asked to, it publishes whatever the `metricflow_publish` var
  says, and fails if it can't.
- `dbtsl query SQL`: runs semantic SQL, printing its result as a table.
- `dbtsl explain SQL`: compiles semantic SQL, printing the warehouse SQL it compiles to.
- `dbtsl search QUERY`: searches the semantic layer's objects, wiki pages included.
- `dbtsl get-objects ID...`: prints the semantic layer's objects by id, as JSON.
- `dbtsl docs [PAGE]`: prints MetricFlow's docs, as Markdown, for AI agents: with no page, the
  pages it has; with `--all`, every page.
- `dbtsl eval-platform [--env NAME] [--eval NAME...] [--wait]`: runs the project's eval files, as
  they are in the checkout, on dbt platform, through the Semantic Layer's MetricFlow server, on the
  dbt environment linked to the environment, and prints the run's page; with `--wait`, also its
  results. The account and token are found as `dbtsl config` finds them. The run records what
  started it, `ci` when the `CI` variable is set and `person` otherwise, the checkout's commit, and
  the pull request `--pull-request` links to.
- `dbtsl config profiles|logins|mappings|grants|environments|status`: sets up the dbt Cloud
  account's Semantic Layer for the project to publish to (see `dbt_metricflow_sql.sl_config`).

Each of the last four reads the server and environment the project publishes to, with the same
vars and token, the environment naming the Trino catalog: it loads the project's and profile's
config, with the dbt arguments it's given, e.g. `--target prod`, without parsing the project, so
nothing else in the project, e.g. a model that doesn't parse, can fail it. Without a profile, as
dbt Cloud's CLI's users have none, it loads the project's config alone: it then reads the
server's default environment unless the `metricflow_publish_env` var names one, its SQL in the
server's default dialect unless `--dialect` names one. Queries run on the
server, over Trino's protocol, and so does `explain`, as `EXPLAIN <query>`, their SQL read in the
target's dialect, e.g. BigQuery's, as a MetricFlow model's is, or in the one `--dialect` names,
e.g. `--dialect trino`. With `--local`, it
parses the project, quietly, and reads its own semantics instead, on the server the plugin runs
to compile MetricFlow models; a query runs on the target's warehouse, through dbt's adapter. SQL
of `-` is read from stdin.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
import sys
import time
import urllib.parse
from collections.abc import Sequence
from dataclasses import dataclass
from importlib import resources
from typing import Any, Protocol, cast

import agate
import click
from dbt.adapters.factory import get_adapter_by_type
from dbt.cli.flags import Flags
from dbt.cli.main import cli, dbtRunner
from dbt.config.project import Project
from dbt.config.runtime import RuntimeConfig, UnsetProfile, load_project
from dbt.contracts.graph.manifest import Manifest
from dbt.events.logging import setup_event_logger
from dbt.exceptions import DbtProjectError
from dbt.flags import set_flags
from dbt.tracking import initialize_from_flags
from dbt_common.clients.system import get_env
from dbt_common.context import set_invocation_context
from dbt_common.exceptions import DbtRuntimeError

from dbt_metricflow_sql import client, eval_vars, plugin, sl_config
from dbt_metricflow_sql.client import MetricFlowError, QueryResult
from dbt_metricflow_sql.docs import DocsMissingError, DocsPage, read_docs, split_pages
from dbt_metricflow_sql.evals.project import EVALS_KEY, platform_evals
from dbt_metricflow_sql.semantics import SemanticsError

logger = logging.getLogger(__name__)

PUBLISH = "publish"
QUERY = "query"
EXPLAIN = "explain"
SEARCH = "search"
GET_OBJECTS = "get-objects"
DOCS = "docs"
EVAL = "eval"
EVAL_PLATFORM = "eval-platform"
# How often `eval-platform --wait` reads the run, how many failed reads in a row it accepts, and
# how long it waits by default.
_POLL_SECONDS = 10.0
_READ_ATTEMPTS = 3
_WAIT_SECONDS = 3600
# The dbt options the reading commands take, each with a value, as `dbt parse` takes them.
_DBT_OPTIONS = ("--target", "--profile", "--project-dir", "--profiles-dir", "--vars")
# The column of an `EXPLAIN <query>`'s result, as the server names it, holding the compiled SQL.
_EXPLAIN_COLUMN = "Compiled SQL"
# How wide a search hit's text is shown, in characters.
_SEARCH_TEXT_WIDTH = 80


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args, extra = parser.parse_known_args(argv)
    if args.command == PUBLISH:
        return _publish(extra)
    if extra:
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    if args.command == DOCS:
        return _docs(args.page, args.all)
    if args.command == EVAL:
        return _eval(args.dbt_args, args.select, args.exclude, args.agents)
    if args.command == EVAL_PLATFORM:
        return _eval_platform(args)
    if args.command == sl_config.CONFIG:
        return sl_config.run(args, _load_project_config)
    dbt_args = eval_vars.with_eval_vars(args.dbt_args)
    reader: _Reader | None = (
        _local_reader(dbt_args, args.dialect)
        if args.local
        else _remote_reader(dbt_args, args.dialect)
    )
    if reader is None:
        return 1
    try:
        if args.command == QUERY:
            result = reader.query(_sql(args.sql))
            _print_table(result.columns, result.rows, result.numeric)
        elif args.command == EXPLAIN:
            print(reader.explain(_sql(args.sql)))
        elif args.command == SEARCH:
            _print_hits(reader.search(" ".join(args.query), args.limit))
        else:
            objects = reader.get_objects(args.ids)
            print(json.dumps(objects, indent=2))
            missing = [object_id for object_id, obj in objects.items() if obj is None]
            if missing:
                print(f"MetricFlow: no object {', '.join(missing)}", file=sys.stderr)
                return 1
    except (MetricFlowError, SemanticsError) as error:
        print(f"MetricFlow: {error}", file=sys.stderr)
        return 1
    except DbtRuntimeError as error:
        # The warehouse's, running a local query.
        print(error, file=sys.stderr)
        return 1
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dbtsl", description="MetricFlow's commands for a dbt project."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(
        PUBLISH,
        help="publish the project's semantics without building anything",
        description=(
            "Publishes the project's semantics, as `dbt run` and `dbt build` end by doing, without"
            " building anything. Any other arguments go to `dbt parse`, e.g. `--target prod`."
        ),
    )
    query = _reading_command(commands, QUERY, "run semantic SQL, printing its result")
    _add_dialect(query)
    query.add_argument("sql", help="the semantic SQL to run, or `-` to read it from stdin")
    explain = _reading_command(
        commands, EXPLAIN, "compile semantic SQL, printing the warehouse SQL it compiles to"
    )
    _add_dialect(explain)
    explain.add_argument("sql", help="the semantic SQL to compile, or `-` to read it from stdin")
    search = _reading_command(commands, SEARCH, "search the semantic layer's objects")
    search.add_argument("query", nargs="+", help="keywords, e.g. `return rate`")
    search.add_argument(
        "--limit", type=int, default=10, help="the most results to show (default: 10)"
    )
    get_objects = _reading_command(commands, GET_OBJECTS, "print the semantic layer's objects")
    get_objects.add_argument(
        "ids", nargs="+", metavar="ID", help="an object's id, e.g. `p:homepage`"
    )
    docs = commands.add_parser(
        DOCS,
        help="print MetricFlow's docs, as Markdown, e.g. for an AI agent",
        description=(
            "Prints MetricFlow's docs, for this version of the plugin, as Markdown. With no page,"
            " lists the pages."
        ),
    )
    docs.add_argument("page", nargs="?", help="the page to print, e.g. `concepts`")
    docs.add_argument("--all", action="store_true", help="print every page")
    evals = commands.add_parser(
        EVAL,
        help="run the project's evals: agents answer each case's question, and are graded",
        description=(
            "Runs the project's evals, as dbt v2's `dbt eval` does: each agent answers each case's"
            " question, on dbt Wizard, or on Claude Code for a `claude_code` agent, and its answer"
            " is graded by the case's data tests, classifiers and LLM judges. Writes every trial"
            " to `target/eval_trials.jsonl`."
        ),
    )
    evals.add_argument(
        "-s",
        "--select",
        nargs="+",
        action="extend",
        metavar="SELECTOR",
        help=(
            "the evals to run, with dbt's node selection: a name, `tag:`, `path:`, `package:` or"
            " `resource_type:eval`, with graph operators (default: every enabled eval)"
        ),
    )
    evals.add_argument(
        "--exclude",
        nargs="+",
        action="extend",
        metavar="SELECTOR",
        help="the evals not to run, with dbt's node selection",
    )
    evals.add_argument(
        "--agents",
        nargs="+",
        action="extend",
        type=lambda names: [name.strip() for name in names.split(",") if name.strip()],
        metavar="AGENT",
        help="run only these agents, as a list or comma-separated (default: each eval's own)",
    )
    _add_dbt_options(evals, _DBT_OPTIONS)
    remote = commands.add_parser(
        EVAL_PLATFORM,
        help="run the project's evals on dbt platform, as they are in this checkout",
        description=(
            "Runs the project's eval files, as they are in this checkout, on dbt platform, and"
            " prints the run's page. dbt platform's own agent queries the environment, signed in as"
            " whoever starts the run. The run belongs to the dbt environment linked to it"
            " (`dbtsl config environments link`). Needs a service token, personal access token or"
            " dbt OAuth token with write access to that dbt environment's project and permission to"
            " run agents."
        ),
    )
    remote.add_argument(
        "--eval",
        dest="eval_names",
        action="append",
        default=[],
        metavar="NAME",
        help="run only this eval; repeat for more (default: every eval)",
    )
    remote.add_argument(
        "--wait",
        action="store_true",
        help="wait for the run to end, print its results, and exit non-zero unless it passed",
    )
    remote.add_argument(
        "--timeout",
        type=_positive_int,
        default=_WAIT_SECONDS,
        metavar="SECONDS",
        help=f"with --wait, how long to wait before giving up (default: {_WAIT_SECONDS})",
    )
    remote.add_argument(
        "--env",
        metavar="NAME",
        help="the environment to run the evals on (default: the one the project publishes to)",
    )
    remote.add_argument(
        "--trigger",
        choices=("person", "ci", "schedule"),
        help="what started the run (default: ci when the CI variable is set, else person)",
    )
    remote.add_argument(
        "--commit",
        metavar="SHA",
        type=_commit_sha,
        help="the commit the run is for (default: the checkout's)",
    )
    remote.add_argument(
        "--pull-request", metavar="URL", type=_https_link, help="the pull request the run is for"
    )
    remote.add_argument("--account-host", metavar="HOST", help="default: dbt_cloud.yml's")
    remote.add_argument("--account-id", metavar="ID", help="default: dbt_cloud.yml's")
    _add_dbt_options(remote, _DBT_OPTIONS)
    sl_config.add_parser(commands, _add_dbt_options)
    return parser


def _add_dbt_options(command: argparse.ArgumentParser, options: Sequence[str]) -> None:
    """dbt's `options`, e.g. `--target`, collected into `dbt_args` in the order given."""
    command.set_defaults(dbt_args=[])
    for option in options:
        command.add_argument(
            option,
            action=_PassToDbt,
            metavar=option.lstrip("-").upper(),
            help="as dbt's own option",
        )


def _reading_command(
    commands: argparse._SubParsersAction[argparse.ArgumentParser], name: str, summary: str
) -> argparse.ArgumentParser:
    """A command reading the semantic layer, of the server the project publishes to or `--local`."""
    command = commands.add_parser(
        name,
        help=summary,
        description=(
            f"{summary[0].upper()}{summary[1:]}, on the server and environment the project"
            " publishes to, or with `--local`, the project's own semantics."
        ),
    )
    command.add_argument(
        "--local",
        action="store_true",
        help=(
            "use the project's own semantics, compiled as its MetricFlow models are, and run"
            " queries on the target's warehouse with dbt's adapter"
        ),
    )
    # Only `query` and `explain` take `--dialect`.
    command.set_defaults(dbt_args=[], dialect=None)
    for option in _DBT_OPTIONS:
        command.add_argument(
            option,
            action=_PassToDbt,
            metavar=option.lstrip("-").upper(),
            help="as dbt's own option",
        )
    return command


def _add_dialect(command: argparse.ArgumentParser) -> None:
    """`--dialect`, the dialect the command's SQL is written in, instead of the target's."""
    command.add_argument(
        "--dialect",
        # Case-insensitive, e.g. `BigQuery`, as the server's statements are, though `/v1/compile`'s
        # aren't. The server checks the name, so it's not checked here.
        type=str.lower,
        metavar="DIALECT",
        help=(
            "the SQL dialect the semantic SQL is written in, e.g. `trino` or `bigquery`"
            " (default: the target's, e.g. `bigquery` for a BigQuery target)"
        ),
    )


class _PassToDbt(argparse.Action):
    """Collects an option, e.g. `--target prod`, into `dbt_args`, in the order given."""

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: str | Sequence[Any] | None,
        option_string: str | None = None,
    ) -> None:
        namespace.dbt_args = [*namespace.dbt_args, option_string, values]


def _sql(sql: str) -> str:
    return cast("str", sys.stdin.read()) if sql == "-" else sql


class _Reader(Protocol):
    """Reads the semantic layer: the server's, or the project's own."""

    def query(self, sql: str) -> QueryResult: ...

    def explain(self, sql: str) -> str:
        """The warehouse SQL `sql` compiles to, pretty-printed as the server compiles it."""
        ...

    def search(self, query: str, limit: int) -> tuple[client.SearchHit, ...]: ...

    def get_objects(self, ids: Sequence[str]) -> dict[str, Any]: ...


@dataclass(frozen=True)
class _RemoteReader:
    """Reads the environment the project publishes to, on the server it publishes to."""

    layer: plugin.SemanticLayer
    # The dialect queries are written in, if not the target's (see `SemanticLayer.input_dialect`).
    dialect: str | None = None

    def query(self, sql: str) -> QueryResult:
        return client.run_query(
            self.layer.url,
            sql,
            self.layer.headers,
            input_dialect=self.dialect or self.layer.input_dialect,
        )

    def explain(self, sql: str) -> str:
        # The server compiles `EXPLAIN <query>` without running it, in the environment's dialect.
        return _compiled_sql(self.query(f"EXPLAIN {sql}"))

    def search(self, query: str, limit: int) -> tuple[client.SearchHit, ...]:
        return client.search(self.layer.url, query, limit, self.layer.headers)

    def get_objects(self, ids: Sequence[str]) -> dict[str, Any]:
        return client.get_objects(self.layer.url, ids, self.layer.headers)


@dataclass(frozen=True)
class _LocalReader:
    """
    Reads a parsed project's own semantics, on the server the plugin runs to compile its models,
    and runs queries on the target's warehouse.
    """

    manifest: Manifest
    # The invocation's, as the plugin's own hooks find it.
    config: RuntimeConfig
    # The dialect queries are written in, if not the target's.
    dialect: str | None = None

    def query(self, sql: str) -> QueryResult:
        compiled = plugin.compile_locally(self.manifest, self.config, sql, self.dialect)
        if compiled.explain:
            # As the server answers `EXPLAIN <query>`: its compiled SQL, without running it.
            return QueryResult(
                columns=(_EXPLAIN_COLUMN,), rows=((compiled.sql,),), numeric=(False,)
            )
        adapter = get_adapter_by_type(self.manifest.metadata.adapter_type)
        with adapter.connection_named("dbtsl"):
            _, table = adapter.execute(compiled.sql, fetch=True)
        return QueryResult(
            columns=tuple(str(name) for name in table.column_names),
            rows=tuple(tuple(row) for row in table.rows),
            # A subclass check: dbt's adapters type columns with subclasses of agate's, e.g.
            # integers'.
            numeric=tuple(
                isinstance(column_type, agate.Number) for column_type in table.column_types
            ),
        )

    def explain(self, sql: str) -> str:
        return plugin.compile_locally(self.manifest, self.config, sql, self.dialect).sql

    def search(self, query: str, limit: int) -> tuple[client.SearchHit, ...]:
        return client.search(plugin.local_url(self.manifest, self.config), query, limit)

    def get_objects(self, ids: Sequence[str]) -> dict[str, Any]:
        return client.get_objects(plugin.local_url(self.manifest, self.config), ids)


def _remote_reader(dbt_args: Sequence[str], dialect: str | None = None) -> _RemoteReader | None:
    """
    The reader of the server the project publishes to, from its config alone (see
    `_load_project_config`), or None, reporting why, if it can't find the server.
    """
    try:
        return _RemoteReader(plugin.semantic_layer(_load_project_config(dbt_args)), dialect)
    except click.ClickException as error:
        # dbt's own option's, e.g. `--vars` that isn't YAML.
        print(error.format_message(), file=sys.stderr)
    except DbtRuntimeError as error:
        # The project's or profile's, e.g. a missing target.
        print(error, file=sys.stderr)
    except MetricFlowError as error:
        print(f"MetricFlow: {error}", file=sys.stderr)
    return None


def _load_project_config(dbt_args: Sequence[str]) -> Project:
    """
    The project's and profile's config, as `dbt parse` with `dbt_args` would load it, without
    parsing the project (see `_preflight`); else, with no profile named as the project's, the
    project's alone, without a target.
    """
    flags = _preflight(dbt_args)
    try:
        return RuntimeConfig.from_args(flags)
    except DbtProjectError:
        # dbt Cloud's CLI's users have no `profiles.yml`, and neither `dbtsl config` nor reading
        # the server needs credentials. A project that's itself invalid fails here again.
        profile = UnsetProfile()
        return load_project(flags.PROJECT_DIR, bool(flags.VERSION_CHECK), profile, flags.VARS)


def _preflight(dbt_args: Sequence[str]) -> Flags:
    """
    The flags of `dbt parse` with `dbt_args`, set up as dbt's preflight sets them first, with the
    environment `env_var()` reads, its event logger, quiet but for errors, and its tracking user,
    which holds the `run_started_at` the project's config may read. Nothing is tracked: that's
    `track_run`'s, which this doesn't start.
    """
    args = ["parse", "--quiet", *dbt_args]
    context = cli.make_context(cli.name, list(args))
    _, command, command_args = cli.resolve_command(context, args)
    assert command is not None, "`parse` is one of dbt's commands"
    flags = Flags(command.make_context(command.name or "parse", command_args, parent=context))
    set_invocation_context(get_env())
    set_flags(flags)
    setup_event_logger(flags)
    initialize_from_flags(flags.SEND_ANONYMOUS_USAGE_STATS, flags.PROFILES_DIR)
    return flags


def _local_reader(dbt_args: Sequence[str], dialect: str | None = None) -> _LocalReader | None:
    """The reader of the project `dbt parse` parses, quietly, or None if it fails, as dbt logs."""
    parsed = _parse(dbt_args, quiet=True)
    return None if parsed is None else _LocalReader(*parsed, dialect)


def _parse(dbt_args: Sequence[str], quiet: bool = False) -> tuple[Manifest, RuntimeConfig] | None:
    """
    The manifest `dbt parse` parses with `dbt_args`, and the invocation's config its adapter
    holds, or None if it fails, as dbt logs.
    """
    result = dbtRunner().invoke(["parse", *(["--quiet"] if quiet else []), *dbt_args])
    if not result.success or not isinstance(result.result, Manifest):
        return None
    manifest = result.result
    config = cast("RuntimeConfig", get_adapter_by_type(manifest.metadata.adapter_type).config)
    return manifest, config


def _publish(dbt_args: Sequence[str]) -> int:
    parsed = _parse(dbt_args)
    if parsed is None:
        return 1
    outcome = plugin.publish(*parsed)
    if outcome is None or outcome.succeeded:
        return 0
    print(outcome.message, file=sys.stderr)
    return 1


def _eval(
    dbt_args: Sequence[str],
    select: Sequence[str] | None,
    exclude: Sequence[str] | None,
    agents: Sequence[list[str]] | None,
) -> int:
    # Imported here: the other commands don't need evals' modules.
    from dbt_metricflow_sql.evals import command  # noqa: PLC0415
    from dbt_metricflow_sql.evals.select import Selection, SelectorError  # noqa: PLC0415

    try:
        # Before the project, as dbt v2 reads its options first.
        selection = Selection.parse(select, exclude)
    except SelectorError as error:
        print(error, file=sys.stderr)
        return 1
    parsed = _parse(dbt_args, quiet=True)
    if parsed is None:
        return 1
    names = None if agents is None else [name for names in agents for name in names]
    return command.run(*parsed, selection, names)


def _positive_int(value: str) -> int:
    if not value.isascii() or not value.isdigit() or int(value) == 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return int(value)


def _commit_sha(value: str) -> str:
    sha = value.lower()
    if not 7 <= len(sha) <= 64 or not all(c in "0123456789abcdef" for c in sha):
        raise argparse.ArgumentTypeError("expected a git commit SHA: 7 to 64 hex characters")
    return sha


def _https_link(value: str) -> str:
    if (
        not value.startswith("https://")
        or value == "https://"
        or len(value) > 2048
        or any(c.isspace() for c in value)
    ):
        raise argparse.ArgumentTypeError("expected an https:// link of at most 2048 characters")
    return value


def _eval_platform(args: argparse.Namespace) -> int:
    parsed = _parse(args.dbt_args, quiet=True)
    if parsed is None:
        return 1
    manifest, config = parsed
    try:
        account = plugin.dbt_cloud_account(config, args.account_host, args.account_id)
        environment = args.env if args.env is not None else plugin.publish_environment(config)
        if not environment:
            raise MetricFlowError(
                "no environment: pass `--env`, the environment to run the evals on"
            )
        if not account.semantic_layer_headers:
            raise MetricFlowError(
                f"`{plugin.PUBLISH_URL_VAR}` names the server, so eval-platform sends it only"
                f" `{plugin.PUBLISH_TOKEN_ENV}`: set it"
            )
        try:
            evals = platform_evals(manifest)
        except ValueError as error:
            raise MetricFlowError(str(error)) from None
        if not evals[EVALS_KEY]:
            raise MetricFlowError("the project has no evals: no properties file has `evals:`")
        run = client.start_eval_run(
            account.semantic_layer_url,
            environment,
            account.semantic_layer_headers,
            evals,
            args.eval_names,
            {
                "trigger": args.trigger or ("ci" if os.environ.get("CI") else "person"),
                "commit": args.commit or _commit(config.project_root),
                "pull_request": args.pull_request,
            },
        )
        print(f"Started eval run {_printable(run.run_id)}: {_printable(', '.join(run.evals))}")
        print(
            f"{account.api_url}/context-layer/{account.account_id}"
            f"/evals/runs/{urllib.parse.quote(run.run_id, safe='')}",
            flush=True,
        )
        if not args.wait:
            return 0
        report = _wait_for_run(account, run.run_id, args.timeout)
        if report is None:
            print(
                f"Stopped waiting after {args.timeout} seconds; the run goes on: see its page above.",
                file=sys.stderr,
            )
            return 1
        print(_printable(_run_summary(report)))
        return 0 if report["status"] == "passed" else 1
    except click.ClickException as error:
        print(error.format_message(), file=sys.stderr)
        return 1
    except DbtRuntimeError as error:
        print(error, file=sys.stderr)
        return 1
    except MetricFlowError as error:
        print(f"MetricFlow: {_printable(str(error))}", file=sys.stderr)
        return 1


def _commit(directory: str) -> str | None:
    """The commit checked out in `directory`, or None outside a git checkout."""
    try:
        found = subprocess.run(
            ["git", "-C", directory, "rev-parse", "HEAD"],
            check=False,
            capture_output=True,
            text=True,
        )
    except OSError:
        return None
    return found.stdout.strip() if found.returncode == 0 else None


def _wait_for_run(
    account: plugin.DbtCloudAccount, run_id: str, timeout: int
) -> dict[str, Any] | None:
    """
    The run's report once it ends, or None if it's still running after `timeout` seconds. A read
    that fails is tried again, up to `_READ_ATTEMPTS` times in a row.
    """
    deadline = time.monotonic() + timeout
    done = None
    failures = 0
    while True:
        try:
            report = client.eval_run(
                account.semantic_layer_url, account.semantic_layer_headers, run_id
            )
        except MetricFlowError:
            failures += 1
            if failures == _READ_ATTEMPTS:
                raise
        else:
            failures = 0
            if report["status"] not in ("queued", "running"):
                return report
            if report.get("cases_done") != done:
                done = report.get("cases_done")
                total = report.get("cases_total") or "?"
                print(_printable(f"{done or 0}/{total} cases done"), file=sys.stderr)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        time.sleep(min(_POLL_SECONDS, remaining))


def _run_summary(report: dict[str, Any]) -> str:
    """The run's outcome, then each case's, e.g. `passed  revenue / q1 (analyst)`."""
    try:
        rate = report.get("pass_rate")
        lines = [
            f"Eval run {report['run_id']}: {report['status']}"
            + (
                f", pass rate {rate:.0%} ({report['cases_passed']} passed,"
                f" {report['cases_failed']} failed, {report['cases_errored']} errors)"
                if isinstance(rate, int | float)
                else ""
            )
        ]
        if report.get("error"):
            lines.append(f"error: {report['error']}")
        lines += [
            f"  {case['status']:<7} {case['eval']} / {case['case']} ({case['agent']})"
            for case in report.get("cases", [])
        ]
    except (KeyError, TypeError):
        raise MetricFlowError(f"unexpected eval run report: {report}") from None
    return "\n".join(lines)


def _printable(text: str) -> str:
    """`text` without control characters: a server's text could otherwise drive the terminal."""
    return "".join(char for char in text if char.isprintable() or char == "\n")


def _docs(name: str | None, all_pages: bool) -> int:
    try:
        text = read_docs()
    except DocsMissingError as error:
        print(f"MetricFlow: {error}", file=sys.stderr)
        return 1
    pages = split_pages(text)
    if all_pages:
        print("\n\n".join(page.text for page in pages), end="")
        return 0
    if name is None:
        _print_docs_index(pages)
        return 0
    page = next((page for page in pages if page.name == name), None)
    if page is None:
        names = ", ".join(page.name for page in pages)
        print(f"MetricFlow: no docs page {name}, only {names}", file=sys.stderr)
        return 1
    print(page.text, end="")
    return 0


def _print_docs_index(pages: Sequence[DocsPage]) -> None:
    print("MetricFlow's docs, for this version of dbt-metricflow-sql.\n")
    width = max(len(page.name) for page in pages)
    for page in pages:
        print(f"  {page.name.ljust(width)}  {page.title}")
    schema = resources.files(__package__).joinpath("fragment.schema.json")
    print(
        "\n`dbtsl docs PAGE` prints a page, and `dbtsl docs --all` every page."
        f"\nThe JSON Schema of MetricFlow's YAML: {schema}"
    )


def _compiled_sql(result: QueryResult) -> str:
    """
    The compiled SQL of an `EXPLAIN <query>`'s result: one row, whose `_EXPLAIN_COLUMN` holds
    it. Raises `MetricFlowError` for any other result.
    """
    if _EXPLAIN_COLUMN not in result.columns or len(result.rows) != 1:
        raise MetricFlowError(
            f"the server's EXPLAIN didn't answer with one row of `{_EXPLAIN_COLUMN}`"
        )
    return str(result.rows[0][result.columns.index(_EXPLAIN_COLUMN)])


def _print_hits(hits: Sequence[client.SearchHit]) -> None:
    rows = [
        (
            hit.id,
            hit.type or "",
            hit.label or "",
            " > ".join(hit.section),
            _shorten(hit.text or "", _SEARCH_TEXT_WIDTH),
        )
        for hit in hits
    ]
    _print_table(
        ("id", "type", "label", "section", "text"),
        rows,
        (False, False, False, False, False),
        count_label="result",
    )


def _shorten(text: str, width: int) -> str:
    """`text` on one line, its whitespace collapsed, cut to `width` with an ellipsis."""
    line = " ".join(text.split())
    return line if len(line) <= width else f"{line[: width - 1]}…"


def _print_table(
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
    numeric: Sequence[bool],
    count_label: str = "row",
) -> None:
    """
    Prints `rows` under `columns`, aligned: `numeric` columns to the right, others to the left, e.g.

        plan | revenue
        -----+--------
        free |    5.00

    A value of several lines, e.g. compiled SQL, spans as many, the row's other values on its first.
    """
    # Each row's cells, as their lines.
    cells = [[_cell(value).split("\n") for value in row] for row in rows]
    widths = [
        max([len(column), *(len(line) for row in cells for line in row[index])])
        for index, column in enumerate(columns)
    ]
    print(" | ".join(column.ljust(widths[index]) for index, column in enumerate(columns)).rstrip())
    print("-+-".join("-" * width for width in widths))
    for row_cells in cells:
        for line_index in range(max([1, *(len(lines) for lines in row_cells)])):
            line_cells = [
                lines[line_index] if line_index < len(lines) else "" for lines in row_cells
            ]
            print(
                " | ".join(
                    line_cells[index].rjust(width)
                    if numeric[index]
                    else line_cells[index].ljust(width)
                    for index, width in enumerate(widths)
                ).rstrip()
            )
    count = len(rows)
    print(f"({count} {count_label}{'' if count == 1 else 's'})")


def _cell(value: Any) -> str:
    if value is None:
        return "NULL"
    if type(value) in (dict, list):
        return json.dumps(value)
    return str(value)


if __name__ == "__main__":
    sys.exit(main())
