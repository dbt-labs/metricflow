"""
Reading a package's agents and evals from its properties files.

```yaml
agents:
  - name: analyst
    type: base
    ai_model: anthropic/claude-sonnet-5
evals:
  - name: revenue
    config:
      agents: [analyst]
      trials: 3
    cases:
      - name: net_revenue_q1
        question: What was net revenue in Q1 2026?
        assertions:
          - name: one_row
            type: data_test
            sql: select 1 from {{ this }} having count(*) <> 1
```

Ported from dbt v2's `crates/dbt-eval/src/parse.rs` at fs commit `0580e376a52`, with the parts of
v2's `KindEntries` that parsing relies on (`fs/sa/crates/dbt-parser/src/experimental.rs`).

Agents and evals may be in any of a package's properties files. They render as other properties
do, except a data test's `sql` and `arguments`, an agent's `instructions` and a judge's `rubric`,
which stay as written, and keys nothing reads are errors. A problem drops only the agent or eval
it is in, and every one is reported, with its file, line and column.

Where dbt v1 differs from v2: type errors are worded for Python, not serde (`config.trials:
expected a whole number of at least 1, got 0`); YAML 1.1 booleans (`yes`, `no`) arrive as booleans,
as dbt v1's loader reads them; and an eval's `depends_on` isn't resolved against the manifest here.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Callable, Literal, NoReturn, TypeVar, cast

from dbt_common.exceptions import DbtRuntimeError
from jinja2 import nodes

from dbt_metricflow_sql.evals_v2._duration import parse_duration
from dbt_metricflow_sql.evals_v2._render import Renderer
from dbt_metricflow_sql.evals_v2._rust import number_text, trim
from dbt_metricflow_sql.evals_v2._yaml import Key, Path, PositionMap, positions
from dbt_metricflow_sql.evals_v2.deps import (
    INSTRUCTION_CALLS,
    JinjaError,
    references,
)
from dbt_metricflow_sql.evals_v2.spec import (
    AGENTS_KEY,
    DEFAULT_AGENT_TIMEOUT,
    EVALS_KEY,
    Agent,
    Eval,
    ReasoningEffort,
)

T = TypeVar("T")

# The checks' fixed texts.
_AGENT_TYPES = ("base",)
_AGENT_FIELDS = (
    "name",
    "type",
    "ai_model",
    "api_base",
    "max_tokens",
    "reasoning_effort",
    "instructions",
    "timeout",
)
_EFFORTS = ("none", "minimal", "low", "medium", "high", "xhigh", "max")
# The provider whose models run on the dbt platform's AI gateway.
_PLATFORM_PROVIDER = "dbt"


# ---------------------------------------------------------------------------------------------
# Types


@dataclass(frozen=True)
class Location:
    # Relative to the package's root, as dbt's `original_file_path`.
    path: str
    # 1-based. None when only the file is known.
    line: int | None
    column: int | None


@dataclass(frozen=True)
class Diagnostic:
    level: Literal["error", "warning"]
    # Rust's text, without v2's `eval: ` prefix and error code.
    message: str
    location: Location


@dataclass(frozen=True)
class Reference:
    """
    A `ref()`, `source()` or `metric()` call, as jinja2 parsed it. v2 keeps the call's text, to
    render it again; a jinja2 node renders as it is.
    """

    call: nodes.Call
    location: Location


@dataclass(frozen=True)
class ParsedEval:
    """An eval, with what dbt itself needs for its node."""

    eval: Eval
    package: str
    # The properties file that defines it, relative to its package's root.
    path: str
    enabled: bool
    tags: tuple[str, ...]
    meta: Mapping[str, Any]
    # What its enabled cases' assertions reference, then its agents' instructions, once each.
    depends_on: tuple[Reference, ...]


@dataclass(frozen=True)
class Parsed:
    evals: tuple[ParsedEval, ...]
    diagnostics: tuple[Diagnostic, ...]


@dataclass(frozen=True)
class Entry:
    """One entry under `agents:` or `evals:`, where it is in its file."""

    name: str
    path: str
    value: Mapping[str, Any]
    # The file's positions, if it could be composed.
    positions: PositionMap | None = field(default=None, compare=False, repr=False)
    # Where the entry is in the file: `("evals", 3)`.
    prefix: Path = ()

    def locate(self, path: Path = (), key: bool = False) -> Location:
        """
        Where `path`, relative to the entry, is: the value, or its key if `key`. A path the file
        has no position for is as precise as its nearest parent.
        """
        if self.positions is not None:
            for length in range(len(path), -1, -1):
                whole = self.prefix + path[:length]
                found = self.positions.get(Key(whole)) if key and length == len(path) else None
                found = found or self.positions.get(whole)
                if found is not None:
                    return Location(self.path, found[0], found[1])
        return Location(self.path, None, None)


@dataclass(frozen=True)
class PackageEntries:
    """A package's agents and evals, each by name: v2's `KindEntries`."""

    package: str
    agents: tuple[Entry, ...] = ()
    evals: tuple[Entry, ...] = ()


@dataclass(frozen=True)
class SchemaFile:
    """What reading entries needs of a properties file."""

    package: str
    path: str
    # The file as dbt loaded it.
    dfy: Mapping[str, Any]
    # The file's text, for positions; None if it couldn't be read.
    text: str | None


# ---------------------------------------------------------------------------------------------
# Collecting entries


def collect_entries(
    files: Iterable[SchemaFile],
) -> tuple[list[PackageEntries], list[Diagnostic]]:
    """
    Each package's entries, ordered by name, as v2's `kind_entries` collects them, and what's
    wrong with how they're written: a key that isn't a list, an entry with no name, a name used
    twice (every entry with it is dropped).
    """
    diagnostics: list[Diagnostic] = []
    by_package: dict[str, dict[str, list[Entry]]] = {}
    for file in files:
        composed: PositionMap | None = None
        if file.text is not None and any(key in file.dfy for key in (AGENTS_KEY, EVALS_KEY)):
            composed = positions(file.text)
        for key in (AGENTS_KEY, EVALS_KEY):
            if key not in file.dfy:
                continue
            entries = by_package.setdefault(file.package, {AGENTS_KEY: [], EVALS_KEY: []})[key]
            value = file.dfy[key]
            if value is None:
                continue
            if not isinstance(value, list):
                diagnostics.append(
                    Diagnostic(
                        "error",
                        f"`{key}:` in {file.path} isn't a list of entries",
                        Entry("", file.path, {}, composed, (key,)).locate(),
                    )
                )
                continue
            for index, item in enumerate(value):
                if item is None:
                    continue
                prefix: Path = (key, index)
                name = item.get("name") if isinstance(item, dict) else None
                if not isinstance(name, str):
                    diagnostics.append(
                        Diagnostic(
                            "error",
                            f"An entry under `{key}:` isn't a mapping with a string `name`",
                            Entry("", file.path, {}, composed, prefix).locate(),
                        )
                    )
                    continue
                # v2 rejects a name with a space once its Jinja is rendered (`validate_resource_name`).
                # A name with Jinja isn't rendered here, so it can't be checked.
                if " " in name and "{" not in name:
                    diagnostics.append(
                        Diagnostic(
                            "error",
                            f"Resource name '{name}' contains forbidden characters",
                            Entry("", file.path, {}, composed, prefix).locate(("name",)),
                        )
                    )
                    continue
                entries.append(Entry(name, file.path, item, composed, prefix))
    packages = []
    for package in sorted(by_package):
        kept: dict[str, tuple[Entry, ...]] = {}
        for key, entries in by_package[package].items():
            named: dict[str, list[Entry]] = {}
            for entry in entries:
                named.setdefault(entry.name, []).append(entry)
            unique: list[Entry] = []
            for name in sorted(named):
                same = named[name]
                if len(same) == 1:
                    unique.append(same[0])
                    continue
                paths = ", ".join(entry.path for entry in same)
                diagnostics.append(
                    Diagnostic(
                        "error",
                        f"There is more than one entry named '{name}' under `{key}:` in package "
                        f"'{package}': {paths}",
                        Location(same[0].path, None, None),
                    )
                )
            kept[key] = tuple(unique)
        packages.append(PackageEntries(package, kept[AGENTS_KEY], kept[EVALS_KEY]))
    return packages, diagnostics


# ---------------------------------------------------------------------------------------------
# Reading


class _Stop(Exception):
    """A problem that stops reading a value, reported already, as serde stops at the first."""


@dataclass
class _Spanned:
    value: Any
    path: Path


@dataclass
class _PackageAgents:
    valid: dict[str, Agent] = field(default_factory=dict)
    # What each valid agent's `instructions` reference.
    references: dict[str, list[nodes.Call]] = field(default_factory=dict)
    # Agents that were reported and dropped.
    rejected: set[str] = field(default_factory=set)


class _Base:
    """Reports problems in one entry, and reads its parts."""

    def __init__(
        self, package: str, entry: Entry, render: Renderer, diagnostics: list[Diagnostic]
    ) -> None:
        self.package = package
        self.entry = entry
        self._render = render
        self.diagnostics = diagnostics
        # Reading a disabled case: its problems are warnings, as it never runs.
        self.in_disabled_case = False
        # Where the value being read starts, in the paths messages show.
        self._base = 0

    # -- reporting

    def error(self, path: Path, message: str, key: bool = False) -> None:
        self.report(self.entry.locate(path, key), message)

    def report(self, location: Location, message: str) -> None:
        """Reports a problem: an error, or a warning in a disabled case."""
        level: Literal["error", "warning"] = "warning" if self.in_disabled_case else "error"
        self.diagnostics.append(Diagnostic(level, message, location))

    def _stop(self, path: Path, message: str, prefix: bool = True) -> NoReturn:
        text = _path_text(path[self._base :])
        self.error(path, f"{text}: {message}" if text and prefix else message)
        raise _Stop

    # -- reading

    def read(self, path: Path, read: Callable[[], T]) -> T | None:
        """`read()` for the value at `path`, whose paths messages show from there; None if it stops."""
        before = self._base
        self._base = len(path)
        try:
            return read()
        except _Stop:
            return None
        finally:
            self._base = before

    def unused(self, raw: Mapping[str, Any], path: Path, declared: Sequence[str]) -> None:
        """Reports each key of `raw` that nothing reads."""
        for key in raw:
            if isinstance(key, str) and key not in declared:
                yaml_path = _path_text((*path, key))
                self.error(
                    (*path, key),
                    f'Ignored unexpected key `"{key}"`. YAML path: `{yaml_path}`.',
                    key=True,
                )

    def rendered(self, value: Any, path: Path) -> Any:
        """`value` with its strings rendered, recursively. A render error stops the read."""
        if isinstance(value, str):
            try:
                return self._render.render_value(value, self.package)
            except DbtRuntimeError as error:
                self._stop(path, error.msg, prefix=False)
        if isinstance(value, dict):
            return {key: self.rendered(item, (*path, key)) for key, item in value.items()}
        if isinstance(value, list):
            return [self.rendered(item, (*path, index)) for index, item in enumerate(value)]
        return value

    def take(
        self,
        raw: Mapping[str, Any],
        path: Path,
        key: str,
        kind: Callable[[Any, Path], T],
        *,
        required: bool = False,
        nullable: bool = True,
        verbatim: bool = False,
    ) -> T | None:
        """
        Field `key` of the mapping `raw` at `path`, rendered unless `verbatim` and checked by
        `kind`; None if it's left out (or null, if `nullable`), and a problem if `required`.
        """
        if key not in raw:
            if required:
                self._stop(path, f"missing key `{key}`")
            return None
        value = raw[key] if verbatim else self.rendered(raw[key], (*path, key))
        # Checked once rendered, as v2 renders before it deserializes: `{{ var('n', none) }}` is
        # null, as `null` is.
        if value is None and nullable and not required:
            return None
        return kind(value, (*path, key))

    # -- the kinds a field can be

    def string(self, value: Any, path: Path) -> str:
        if not isinstance(value, str):
            self._stop(path, f"expected a string, got {_kind(value)}")
        return value

    def boolean(self, value: Any, path: Path) -> bool:
        if not isinstance(value, bool):
            self._stop(path, f"expected true or false, got {_shown(value)}")
        return value

    def count(self, value: Any, path: Path) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            self._stop(path, f"expected a whole number of at least 1, got {_shown(value)}")
        return value

    def mapping(self, value: Any, path: Path) -> dict[str, Any]:
        if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
            self._stop(path, f"expected a mapping, got {_kind(value)}")
        return value

    def strings(self, value: Any, path: Path) -> list[str]:
        if not isinstance(value, list):
            self._stop(path, f"expected a list of strings, got {_kind(value)}")
        return [self.string(item, (*path, index)) for index, item in enumerate(value)]

    def spanned_strings(self, value: Any, path: Path) -> list[_Spanned]:
        self.strings(value, path)
        return [_Spanned(item, (*path, index)) for index, item in enumerate(value)]

    def effort(self, value: Any, path: Path) -> ReasoningEffort:
        if value not in _EFFORTS or not isinstance(value, str):
            self._stop(
                path,
                f"expected one of {', '.join(_EFFORTS)}; got {_shown(value)}",
            )
        return cast(ReasoningEffort, value)

    @staticmethod
    def anything(value: Any, path: Path) -> Any:
        return value

    # -- checks

    def check_litellm_model(self, path: Path, model: str, what: str) -> bool:
        """Whether `model` is in litellm notation, `provider/model`."""
        provider, slash, name = model.partition("/")
        ok = bool(slash) and bool(provider) and bool(name)
        if not ok:
            self.error(
                path,
                f"{what} has model '{model}'; name models as provider/model, e.g. "
                "openai/gpt-5-mini",
            )
        return ok

    def references(
        self, template: str, calls: Sequence[str], field_name: str, path: Path, what: str
    ) -> list[nodes.Call] | None:
        """What `template` references, or None, with a problem reported, if it isn't Jinja."""
        try:
            return references(template, calls)
        except JinjaError as error:
            self.error(path, f"{what} has `{field_name}` that isn't valid Jinja: {error}")
            return None


def _path_text(path: Path) -> str:
    """A YAML path as serde and v2 write it: `cases[0].config.meta`."""
    text = ""
    for step in path:
        text += f"[{step}]" if isinstance(step, int) else f"{'.' if text else ''}{step}"
    return text


def _kind(value: Any) -> str:
    """What `value` is, in a type error."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true or false"
    if isinstance(value, (int, float)):
        return "a number"
    if isinstance(value, str):
        return "a string"
    if isinstance(value, list):
        return "a list"
    return "a mapping"


def _shown(value: Any) -> str:
    """`value` as a type error shows a scalar it didn't expect."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return f"'{value}'"
    if isinstance(value, float):
        # `is_integer`, not `int(value)`, which fails on `.nan` and `.inf`.
        return f"{value}" if value.is_integer() else number_text(value)
    if value is None:
        return "null"
    if isinstance(value, int):
        return str(value)
    return _kind(value)


# ---------------------------------------------------------------------------------------------
# Packages


def parse_package(
    package: PackageEntries, render: Renderer
) -> tuple[list[ParsedEval], list[Diagnostic]]:
    """Reads and checks one package's agents and evals."""
    diagnostics: list[Diagnostic] = []
    _read_agents(package, render, diagnostics)
    # Evals are read by the next PR.
    evals: list[ParsedEval] = []
    return evals, diagnostics


def _read_agents(
    package: PackageEntries, render: Renderer, diagnostics: list[Diagnostic]
) -> _PackageAgents:
    agents = _PackageAgents()
    for entry in package.agents:
        reader = Reader(package.package, entry, render, diagnostics)
        read = reader.agent(entry)
        if read is None:
            agents.rejected.add(entry.name)
            continue
        agents.valid[entry.name] = read[0]
        agents.references[entry.name] = read[1]
    return agents


# ---------------------------------------------------------------------------------------------
# Agents, evals and cases


class _EvalReader(_Base):
    def agent(self, entry: Entry) -> tuple[Agent, list[nodes.Call]] | None:
        """An agent, and what its `instructions` reference."""
        raw = entry.value
        # An agent rejects keys it doesn't take, rather than ignoring them: an agent that silently
        # drops one (say a `command`) would answer differently than its author meant.
        unknown = False
        for key in raw:
            # v2's serde reads every key as a field name, so one that isn't a string is an error
            # too (Python wording, D2).
            if not isinstance(key, str):
                self.error(
                    (_shown(key),),
                    f"Agent '{entry.name}' has a key that isn't a string, {_shown(key)}; an "
                    f"agent takes {', '.join(_AGENT_FIELDS)}",
                    key=True,
                )
                unknown = True
            elif key not in _AGENT_FIELDS:
                self.error(
                    (key,),
                    f"Agent '{entry.name}' has unknown field `{key}`; an agent takes "
                    f"{', '.join(_AGENT_FIELDS)}",
                    key=True,
                )
                unknown = True
        if unknown:
            return None

        def fields() -> tuple[Any, ...]:
            return (
                self.take(raw, (), "name", self.string, required=True),
                self.take(raw, (), "type", self.string, required=True),
                self.take(raw, (), "ai_model", self.string, required=True),
                self.take(raw, (), "api_base", self.string),
                self.take(raw, (), "max_tokens", self.count),
                self.take(raw, (), "reasoning_effort", self.effort),
                self.take(raw, (), "instructions", self.string, verbatim=True),
                self.take(raw, (), "timeout", self.string),
            )

        read = self.read((), fields)
        if read is None:
            return None
        name, agent_type, ai_model, api_base, max_tokens, effort, instructions, timeout = read
        what = f"Agent '{name}'"
        ok = True
        if agent_type not in _AGENT_TYPES:
            self.error(
                ("type",),
                f"{what} has `type: {agent_type}`; the only agent type is {', '.join(_AGENT_TYPES)}",
            )
            ok = False
        ok &= self.check_litellm_model((), ai_model, what)
        # A `dbt/` agent runs on the dbt platform login. Its gateway is the account's own, or the one
        # the user names in their environment: a properties file can't send the login's token
        # elsewhere.
        if api_base is not None and ai_model.startswith(f"{_PLATFORM_PROVIDER}/"):
            self.error(
                (),
                f"{what} has `api_base`, but its model '{ai_model}' runs on your dbt platform "
                "account's AI gateway; remove `api_base`",
            )
            ok = False
        if timeout is None:
            parsed_timeout = DEFAULT_AGENT_TIMEOUT
        else:
            parsed_timeout = parse_duration(trim(timeout))
            if parsed_timeout is None or not parsed_timeout:
                self.error(
                    ("timeout",),
                    f"{what} has `timeout: {timeout}`; give a duration like 90s, 10m or 1h",
                )
                return None
        found: list[nodes.Call] = []
        if instructions is not None:
            refs = self.references(instructions, INSTRUCTION_CALLS, "instructions", (), what)
            if refs is None:
                return None
            found = refs
        if not ok:
            return None
        agent = Agent(
            name=name,
            ai_model=ai_model,
            api_base=api_base,
            max_tokens=max_tokens,
            reasoning_effort=effort,
            instructions=instructions,
            timeout=parsed_timeout,
        )
        return agent, found


class Reader(_EvalReader):
    """Reads one entry of a package, reporting every problem in it."""
