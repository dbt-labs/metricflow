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

import json
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path as FilePath
from typing import Any, Callable, Literal, NoReturn, TypeVar, cast

from dbt.config.runtime import RuntimeConfig
from dbt.contracts.files import ParseFileType, SchemaSourceFile
from dbt.contracts.graph.manifest import Manifest
from dbt_common.exceptions import DbtRuntimeError
from jinja2 import nodes

from dbt_metricflow_sql.evals_v2._duration import parse_duration
from dbt_metricflow_sql.evals_v2._render import Renderer
from dbt_metricflow_sql.evals_v2._rust import debug, number_text, trim
from dbt_metricflow_sql.evals_v2._yaml import Key, Path, PositionMap, positions
from dbt_metricflow_sql.evals_v2.deps import (
    INSTRUCTION_CALLS,
    RUBRIC_CALLS,
    SQL_CALLS,
    JinjaError,
    references,
)
from dbt_metricflow_sql.evals_v2.spec import (
    AGENTS_KEY,
    DEFAULT_AGENT_TIMEOUT,
    DEFAULT_SUCCEED_IF,
    DEFAULT_TRIALS,
    EVALS_KEY,
    Agent,
    Assertion,
    Case,
    Classifier,
    Column,
    DataTest,
    Eval,
    LlmJudge,
    ReasoningEffort,
    SucceedIf,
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
_ASSERTION_TYPES = ("data_test", "classifier", "llm_judge")
_MAX_CLASSES = 255
# The model prefixes a classifier runs on besides a TypeSafe Jev model.
_DECISIONS_PREFIX = "openai/"
_PARALLEL_PREFIX = "parallel/"
# The provider whose models run on the dbt platform's AI gateway.
_PLATFORM_PROVIDER = "dbt"

# A generic test's name, or a package's: `unique`, `dbt_utils.at_least_one`.
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
# A test argument that is one call dbt renders, passed as that call, as dbt passes it.
_RENDERED_ARGUMENT = re.compile(r"^\s*(env_var|ref|var|source|doc)\s*\(.+\)\s*\Z")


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


def parse_manifest(manifest: Manifest, config: RuntimeConfig) -> Parsed:
    """Every package's agents and evals, with their problems."""
    files = []
    for source_file in _schema_files(manifest):
        if not any(key in source_file.dfy for key in (AGENTS_KEY, EVALS_KEY)):
            continue
        files.append(
            SchemaFile(
                package=str(source_file.project_name),
                path=source_file.path.original_file_path,
                dfy=source_file.dfy,
                text=_read(source_file.path.absolute_path),
            )
        )
    packages, diagnostics = collect_entries(files)
    renderer = Renderer(manifest, config)
    evals: list[ParsedEval] = []
    for package in packages:
        parsed, problems = parse_package(package, renderer)
        evals.extend(parsed)
        diagnostics.extend(problems)
    return Parsed(tuple(evals), tuple(diagnostics))


def _schema_files(manifest: Manifest) -> list[SchemaSourceFile]:
    files = [
        cast(SchemaSourceFile, source_file)
        for source_file in manifest.files.values()
        if source_file.parse_file_type == ParseFileType.Schema
    ]
    return sorted(files, key=lambda source_file: source_file.file_id)


def _read(path: str) -> str | None:
    try:
        return FilePath(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None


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
class _CaseConfig:
    enabled: bool | None = None
    trials: int | None = None
    tags: list[str] | None = None
    meta: dict[str, Any] = field(default_factory=dict)
    min_pass_count: _Spanned | None = None


@dataclass
class _ColumnEntry:
    name: _Spanned
    description: str | None
    assertions: list[_Spanned]


@dataclass
class _CaseEntry:
    path: Path
    name: _Spanned
    question: str
    config: _CaseConfig
    columns: list[_ColumnEntry]
    assertions: list[_Spanned]


@dataclass
class _EvalConfig(_CaseConfig):
    agents: _Spanned | None = None
    group: str | None = None


@dataclass
class _Defaults:
    """What a case takes from its eval when its own config doesn't say."""

    trials: int
    # Every trial, when the eval doesn't say either.
    min_pass_count: _Spanned | None
    tags: list[str]
    meta: dict[str, Any]


@dataclass
class _ParsedCase:
    case: Case
    name_path: Path
    enabled: bool
    references: list[Reference]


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

    def check_classifier_model(self, path: Path, model: str, what: str) -> bool:
        """
        Whether `model` names a classifier model: a TypeSafe Jev model, sent as is, an `openai/`
        model for OpenAI's Decisions API, or a `parallel/` mode for Parallel's.
        """
        provider, slash, name = model.partition("/")
        if not slash:
            ok = bool(model)
        else:
            ok = f"{provider}/" in (_DECISIONS_PREFIX, _PARALLEL_PREFIX) and bool(name)
        if not ok:
            self.error(
                path,
                f"{what} has model '{model}'; a classifier runs on a TypeSafe Jev model, such as "
                "jev-latest, on OpenAI's Decisions API, such as openai/gpt-6-luna, or on "
                "Parallel's, such as parallel/fast",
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
    agents = _read_agents(package, render, diagnostics)
    evals = []
    for entry in package.evals:
        reader = Reader(package.package, entry, render, diagnostics)
        parsed = reader.eval(entry, agents)
        if parsed is not None:
            evals.append(parsed)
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
# Assertions


class _AssertionReader(_Base):
    def assertion(
        self, value: Any, path: Path, case: str, column: str | None
    ) -> tuple[Assertion, list[Reference]] | None:
        """
        An assertion, and the project resources it references.

        Assertions are read by type here rather than all at once, so `sql`, `arguments` and
        `rubric` stay as written. `column` is the column whose assertion it is, if any: those are
        data tests.
        """
        if column is not None:
            case = f"{case}: column '{column}'"
        raw: Mapping[str, Any] = value if isinstance(value, dict) else {}
        name, test, kind = raw.get("name"), raw.get("test"), raw.get("type")
        if isinstance(name, str):
            what = f"{case}: assertion '{name}'"
        elif isinstance(test, str):
            what = f"{case}: test '{test}'"
        else:
            what = f"{case}: an assertion"
        assertion_type = kind if isinstance(kind, str) else None
        if column is not None and assertion_type not in (None, "data_test"):
            self.error(
                path,
                f"{what} has `type: {assertion_type}`; a column's assertions are data tests, "
                "with `type: data_test`",
            )
            return None
        if assertion_type == "data_test":
            return self.data_test(raw, path, column, what)
        if assertion_type == "classifier":
            return self.classifier(raw, path, what)
        if assertion_type == "llm_judge":
            return self.llm_judge(raw, path, what)
        self.error(path, f"{what} needs a `type`: one of {', '.join(_ASSERTION_TYPES)}")
        return None

    def classifier(
        self, raw: Mapping[str, Any], path: Path, what: str
    ) -> tuple[Assertion, list[Reference]] | None:
        def fields() -> tuple[Any, ...]:
            self.unused(raw, path, ("name", "type", "given", "expect", "succeed_if", "model"))
            name = self.take(raw, path, "name", self.string, required=True)
            self.take(raw, path, "type", self.string, required=True)
            given = self.take(
                raw, path, "given", self.mapping, required=True, nullable=False, verbatim=True
            )
            assert given is not None
            given_path = (*path, "given")
            self.unused(given, given_path, ("instructions", "classes"))
            instructions = self.take(given, given_path, "instructions", self.string, required=True)
            classes = self.take(
                given, given_path, "classes", self.classes, required=True, nullable=False
            )
            expect = self.take(raw, path, "expect", self.one_or_many, required=True, nullable=False)
            succeed_if = self.take(raw, path, "succeed_if", self.succeed_if_text)
            model = self.take(raw, path, "model", self.string, required=True)
            return name, instructions, classes, expect, succeed_if, model

        read = self.read(path, fields)
        if read is None:
            return None
        name, instructions, classes, expect, written, model = read
        ok = True
        if not expect:
            self.error(path, f"{what} expects no class; name one of its `classes`")
            ok = False
        for expected in expect:
            if expected not in classes:
                self.error(
                    path,
                    f"{what} expects '{expected}', which isn't one of its `classes`: "
                    f"{', '.join(classes)}",
                )
                ok = False
        if len(classes) > _MAX_CLASSES:
            self.error(
                path,
                f"{what} has {len(classes)} `classes`; a classifier takes at most {_MAX_CLASSES}",
            )
            ok = False
        if written is None:
            succeed_if: SucceedIf | None = DEFAULT_SUCCEED_IF
        else:
            is_text, content = written
            succeed_if = SucceedIf.parse(content) if is_text else None
            if succeed_if is None:
                shown = debug(content) if is_text else number_text(content)
                self.error(
                    (*path, "succeed_if"),
                    f"{what} has `succeed_if: {shown}`; compare the expected classes' probability "
                    'to a number between 0 and 1 with >, >=, < or <=, such as ">0.8"',
                )
        ok &= self.check_classifier_model(path, model, what)
        if succeed_if is None or not ok:
            return None
        kind = Classifier(instructions, classes, tuple(expect), succeed_if, model)
        return Assertion(name, kind), []

    def classes(self, value: Any, path: Path) -> dict[str, str]:
        classes = self.mapping(value, path)
        return {key: self.string(meaning, (*path, key)) for key, meaning in classes.items()}

    def one_or_many(self, value: Any, path: Path) -> list[str]:
        if isinstance(value, str):
            return [value]
        if not isinstance(value, list):
            self._stop(path, f"expected a class name or a list of class names, got {_kind(value)}")
        return self.strings(value, path)

    def succeed_if_text(self, value: Any, path: Path) -> tuple[bool, Any]:
        """A `succeed_if` as written: text, or a number, which is read to say how to write it."""
        if isinstance(value, str):
            return True, value
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return False, float(value)
        self._stop(path, f'expected text such as ">0.8", got {_kind(value)}')

    def llm_judge(
        self, raw: Mapping[str, Any], path: Path, what: str
    ) -> tuple[Assertion, list[Reference]] | None:
        def fields() -> tuple[Any, ...]:
            self.unused(raw, path, ("name", "type", "model", "rubric"))
            return (
                self.take(raw, path, "name", self.string, required=True),
                self.take(raw, path, "type", self.string, required=True),
                self.take(raw, path, "model", self.string, required=True),
                self.take(raw, path, "rubric", self.string, required=True, verbatim=True),
            )

        read = self.read(path, fields)
        if read is None:
            return None
        name, _, model, rubric = read
        ok = self.check_litellm_model(path, model, what)
        found = self.references(rubric, RUBRIC_CALLS, "rubric", path, what)
        if found is None or not ok:
            return None
        where = self.entry.locate(path)
        return Assertion(name, LlmJudge(model, rubric)), [Reference(c, where) for c in found]

    def data_test(
        self, raw: Mapping[str, Any], path: Path, column: str | None, what: str
    ) -> tuple[Assertion, list[Reference]] | None:
        """A `data_test`: SQL of its own, or a generic data test as a call to its macro."""

        def fields() -> tuple[Any, ...]:
            self.unused(raw, path, ("name", "type", "sql", "test", "arguments"))
            return (
                self.take(raw, path, "name", self.string),
                self.take(raw, path, "type", self.string, required=True),
                self.take(raw, path, "sql", self.string, verbatim=True),
                self.take(raw, path, "test", self.string),
                # Passed to the test's macro as written, as a data test's are.
                self.take(raw, path, "arguments", self.anything, verbatim=True),
            )

        read = self.read(path, fields)
        if read is None:
            return None
        name, _, sql, test, arguments = read
        if sql is not None and test is None:
            if arguments is not None:
                self.error(path, f"{what} has `arguments`, which only a generic `test` takes")
                return None
        elif sql is None and test is not None:
            sql = self.test_call(test, path, arguments, column, what)
            if sql is None:
                return None
        elif sql is not None:
            self.error(path, f"{what} has both `sql` and `test`; give it one or the other")
            return None
        else:
            self.error(
                path,
                f"{what} needs `sql`, a query whose rows are failures, or `test`, a generic data "
                "test such as unique",
            )
            return None
        if name is None:
            if test is None:
                self.error(
                    path, f"{what} needs a `name`; only a generic test's defaults to its own"
                )
                return None
            name = test.replace(".", "_")
            if column is not None:
                name = f"{name}_{column}"
        found = self.references(sql, SQL_CALLS, "sql", path, what)
        if found is None:
            return None
        where = self.entry.locate(path)
        return Assertion(name, DataTest(test, column, sql)), [Reference(c, where) for c in found]

    def test_call(
        self, test: str, path: Path, arguments: Any, column: str | None, what: str
    ) -> str | None:
        """
        The call to generic test `test`'s macro that runs it on the agent's rows, as dbt calls a
        generic test's macro on a model: with `model` the rows' relation, `column_name` the column
        tested, and the test's `arguments`.
        """
        package: str | None
        package, dot, name = test.partition(".")
        if not dot:
            package, name = None, test
        if (package is not None and not _IDENTIFIER.match(package)) or not _IDENTIFIER.match(name):
            self.error(
                (*path, "test"),
                f"{what} has `test: {test}`; name a generic data test as name or package.name, "
                "such as unique or dbt_utils.at_least_one",
            )
            return None
        call = f"{package}.test_{name}(model=this" if package else f"test_{name}(model=this"
        if column is not None:
            call += f", column_name={_quote(column)}"
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict) or not all(isinstance(key, str) for key in arguments):
            self.error(
                (*path, "test"),
                f"{what} has `arguments` that aren't a mapping of names to values",
            )
            return None
        for key, argument in arguments.items():
            where = (*path, "arguments", key)
            if key == "model" or (key == "column_name" and column is not None):
                passes = (
                    "`model` (the agent's rows) and `column_name`"
                    if column is not None
                    else "`model`, the agent's rows,"
                )
                self.error(where, f"{what} has argument `{key}`; dbt passes {passes} itself")
                return None
            try:
                call += f", {key}={format_value_for_jinja(argument)}"
            except _NotAValue:
                self.error(where, f"{what} has argument `{key}` that isn't a value a macro takes")
                return None
        return "{{ " + call + ") }}"


# ---------------------------------------------------------------------------------------------
# Agents, evals and cases


class _EvalReader(_AssertionReader):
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

    def read_eval(self, raw: Mapping[str, Any]) -> tuple[str | None, _EvalConfig, list[_CaseEntry]]:
        """An eval entry's parts, as serde reads them: the first problem stops it."""
        self.unused(raw, (), ("name", "description", "config", "cases"))
        description = self.take(raw, (), "description", self.string)
        config = self.read_config(raw, (), evals=True)
        cases = self.take(raw, (), "cases", self.sequence, nullable=False, verbatim=True) or []
        return (
            description,
            config,
            [self.read_case(item, ("cases", i)) for i, item in enumerate(cases)],
        )

    def read_config(self, raw: Mapping[str, Any], path: Path, evals: bool) -> _EvalConfig:
        """The `config:` of the entry or case `raw` at `path`: an eval's, or a case's."""
        section = self.take(raw, path, "config", self.mapping, nullable=False, verbatim=True)
        config = _EvalConfig()
        if section is None:
            return config
        where = (*path, "config")
        declared = ("enabled", "trials", "tags", "meta", "min_pass_count")
        if evals:
            declared += ("agents", "group")
        self.unused(section, where, declared)
        if evals:
            listed = self.take(section, where, "agents", self.sequence_of_strings)
            if listed is not None:
                config.agents = _Spanned(listed, (*where, "agents"))
        config.enabled = self.take(section, where, "enabled", self.boolean)
        config.trials = self.take(section, where, "trials", self.count)
        if evals:
            config.tags = self.take(section, where, "tags", self.strings, nullable=False) or []
        else:
            config.tags = self.take(section, where, "tags", self.strings)
        config.meta = self.take(section, where, "meta", self.mapping, nullable=False) or {}
        minimum = self.take(section, where, "min_pass_count", self.count)
        if minimum is not None:
            config.min_pass_count = _Spanned(minimum, (*where, "min_pass_count"))
        if evals:
            config.group = self.take(section, where, "group", self.string)
        return config

    def sequence(self, value: Any, path: Path) -> list[Any]:
        if not isinstance(value, list):
            self._stop(path, f"expected a list, got {_kind(value)}")
        return value

    def sequence_of_strings(self, value: Any, path: Path) -> list[str]:
        return self.strings(value, path)

    def read_case(self, raw: Any, path: Path) -> _CaseEntry:
        case = self.mapping(raw, path)
        self.unused(case, path, ("name", "question", "config", "columns", "assertions"))
        name = self.take(case, path, "name", self.string, required=True)
        question = self.take(case, path, "question", self.string, required=True)
        assert name is not None
        assert question is not None
        config = self.read_config(case, path, evals=False)
        columns = []
        listed = self.take(case, path, "columns", self.sequence, nullable=False, verbatim=True)
        for index, item in enumerate(listed or []):
            where = (*path, "columns", index)
            column = self.mapping(item, where)
            self.unused(column, where, ("name", "description", "assertions"))
            column_name = self.take(column, where, "name", self.string, required=True)
            assert column_name is not None
            columns.append(
                _ColumnEntry(
                    _Spanned(column_name, (*where, "name")),
                    self.take(column, where, "description", self.string),
                    self._assertions(column, where),
                )
            )
        return _CaseEntry(
            path,
            _Spanned(name, (*path, "name")),
            question,
            config,
            columns,
            self._assertions(case, path),
        )

    def _assertions(self, raw: Mapping[str, Any], path: Path) -> list[_Spanned]:
        """The `assertions:` of `raw`, as written: they're read by type, once it's known."""
        listed = self.take(raw, path, "assertions", self.sequence, nullable=False, verbatim=True)
        return [_Spanned(item, (*path, "assertions", i)) for i, item in enumerate(listed or [])]

    def eval(self, entry: Entry, agents: _PackageAgents) -> ParsedEval | None:
        read = self.read((), lambda: self.read_eval(entry.value))
        if read is None:
            return None
        description, config, cases = read
        what = f"Eval '{entry.name}'"
        ok = True
        eval_agents = self.eval_agents(what, agents, config.agents)
        defaults = _Defaults(
            config.trials or DEFAULT_TRIALS, config.min_pass_count, config.tags or [], config.meta
        )
        if not cases:
            self.error((), f"{what} has no cases; give it at least one")
            ok = False
        parsed_cases: list[Case] = []
        depends_on: list[Reference] = []
        case_names: set[str] = set()
        for raw_case in cases:
            # A disabled case is checked, but never runs, so its problems don't drop the eval.
            enabled = raw_case.config.enabled is not False
            self.in_disabled_case = not enabled
            try:
                case = self.case(raw_case, what, defaults)
            finally:
                self.in_disabled_case = False
            if case is None:
                ok &= not enabled
                continue
            if case.case.name in case_names:
                self.error(
                    case.name_path, f"{what} has more than one case named '{case.case.name}'"
                )
                ok = False
                continue
            case_names.add(case.case.name)
            if case.enabled:
                _add(depends_on, case.references)
                parsed_cases.append(case.case)
        if eval_agents is None:
            return None
        # The agents' instructions render when the eval runs, so what they reference is the
        # eval's too. An agent is keyed by its entry's name, as written, so one whose `name`
        # renders differently has none here, as in v2.
        where = self.entry.locate(())
        for agent in eval_agents:
            found = agents.references.get(agent.name, [])
            _add(depends_on, [Reference(call, where) for call in found])
        if not ok:
            return None
        return ParsedEval(
            eval=Eval(
                name=entry.name,
                description=description,
                agents=tuple(eval_agents),
                group=config.group,
                cases=tuple(parsed_cases),
            ),
            package=self.package,
            path=entry.path,
            enabled=config.enabled is not False,
            tags=tuple(config.tags or []),
            meta=config.meta,
            depends_on=tuple(depends_on),
        )

    def eval_agents(
        self, what: str, agents: _PackageAgents, configured: _Spanned | None
    ) -> list[Agent] | None:
        """
        The agents of the package `configured` names, in its order, or all of them when it's None.
        None if there are none to run on.
        """
        if not agents.valid:
            # A package whose agents all have problems has had them reported already.
            if not agents.rejected:
                self.error((), f"{what} has no agents to run on; define one under `agents:`")
            return None
        if configured is None:
            return list(agents.valid.values())
        if not configured.value:
            self.error(
                configured.path,
                f"{what} has `agents: []`; name the agents it runs on, or leave `agents` out to "
                "run it on every agent",
            )
            return None
        ok = True
        picked: list[Agent] = []
        for index, name in enumerate(configured.value):
            agent = agents.valid.get(name)
            if agent is not None:
                if agent not in picked:
                    picked.append(agent)
            # An agent that was reported and dropped is left out, as it is without `agents`.
            elif name not in agents.rejected:
                self.error(
                    (*configured.path, index),
                    f"{what} runs on agent '{name}', which isn't an agent of its package; its "
                    f"agents are: {', '.join(sorted(agents.valid))}",
                )
                ok = False
        return picked if ok and picked else None

    def case(self, raw: _CaseEntry, eval_what: str, defaults: _Defaults) -> _ParsedCase | None:
        what = f"{eval_what}: case '{raw.name.value}'"
        ok = True
        config = raw.config
        trials = config.trials or defaults.trials
        minimum = config.min_pass_count or defaults.min_pass_count
        if minimum is not None and minimum.value > trials:
            self.error(
                minimum.path,
                f"{what} has `min_pass_count: {minimum.value}`, more than its {trials} "
                f"trial{'' if trials == 1 else 's'}; it can't be larger than `trials`",
            )
            ok = False
        min_pass_count = minimum.value if minimum is not None else trials
        if not trim(raw.question):
            self.error(
                raw.name.path,
                f"{what} has an empty `question`; give it the question agents answer",
            )
            ok = False
        if not raw.assertions and all(not column.assertions for column in raw.columns):
            self.error(raw.name.path, f"{what} has no assertions; give it at least one")
            ok = False
        columns: list[Column] = []
        column_names: set[str] = set()
        for column in raw.columns:
            if column.name.value.lower() in column_names:
                self.error(
                    column.name.path,
                    f"{what} has more than one column named '{column.name.value}'",
                )
                ok = False
            column_names.add(column.name.value.lower())
            columns.append(Column(column.name.value, column.description))
        # The case's own assertions, then each column's.
        every: list[tuple[_Spanned, str | None]] = [(a, None) for a in raw.assertions]
        for column in raw.columns:
            every.extend((a, column.name.value) for a in column.assertions)
        assertions: list[Assertion] = []
        found: list[Reference] = []
        assertion_names: set[str] = set()
        for spanned, column_name in every:
            read = self.assertion(spanned.value, spanned.path, what, column_name)
            if read is None:
                ok = False
                continue
            assertion, own = read
            if assertion.name in assertion_names:
                self.error(
                    spanned.path, f"{what} has more than one assertion named '{assertion.name}'"
                )
                ok = False
                continue
            assertion_names.add(assertion.name)
            found.extend(own)
            assertions.append(assertion)
        if not ok:
            return None
        tags = config.tags if config.tags is not None else defaults.tags
        return _ParsedCase(
            case=Case(
                name=raw.name.value,
                question=raw.question,
                trials=trials,
                min_pass_count=min_pass_count,
                meta={**defaults.meta, **config.meta},
                tags=tuple(tags),
                columns=tuple(columns),
                assertions=tuple(assertions),
            ),
            name_path=raw.name.path,
            enabled=config.enabled is not False,
            references=found,
        )


class Reader(_EvalReader):
    """Reads one entry of a package, reporting every problem in it."""


def _add(into: list[Reference], more: Iterable[Reference]) -> None:
    """
    Adds the references `into` doesn't have. v2 compares their text; jinja2 nodes compare as
    calls, so `ref('a')` and `ref("a")` are one.
    """
    for reference in more:
        if not any(known.call == reference.call for known in into):
            into.append(reference)


class _NotAValue(Exception):
    """A YAML value a macro can't take."""


def format_value_for_jinja(value: Any) -> str:
    """
    `value` as a Jinja macro argument, as dbt v2's `format_value_for_jinja` writes it. A string
    that is one `ref()`, `source()`, `var()`, `env_var()` or `doc()` call is passed as that call,
    and a `{{ }}` expression as the expression.
    """
    if isinstance(value, str):
        if _RENDERED_ARGUMENT.match(value) or value.startswith("get_where_subquery("):
            return value
        if value.startswith("{{") and value.endswith("}}"):
            return trim(value[2:-2])
        escaped = value.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    if isinstance(value, list):
        return "[" + ",".join(format_value_for_jinja(item) for item in value) + "]"
    if isinstance(value, dict):
        if not all(isinstance(key, str) for key in value):
            raise _NotAValue
        pairs = (f'"{key}":{format_value_for_jinja(value[key])}' for key in sorted(value))
        return "{" + ",".join(pairs) + "}"
    if value is None:
        return "none"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float) and math.isfinite(value):
        return json.dumps(value)
    raise _NotAValue


def _quote(text: str) -> str:
    """`text` as a Jinja string literal, as v2's `quote` writes it."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"
