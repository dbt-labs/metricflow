"""Reading a dbt project's agents and evals from its schema files, as dbt v2 (Fusion) reads them.

    agents:
      - name: analyst
        type: base
        ai_model: anthropic/claude-sonnet-5
    evals:
      - name: revenue
        config:
          agents: [analyst]
          trials: 3
          min_pass_count: 2
        cases:
          - name: net_revenue_q1
            question: What was net revenue in Q1 2026?
            columns:
              - name: net_revenue
                assertions:
                  - type: data_test
                    test: not_null
            assertions:
              - name: one_row
                type: data_test
                sql: select 1 from {{ this }} having count(*) <> 1

Agents and evals may be in any schema file of their dbt package, and an eval runs on its own
package's agents. They're read as dbt v2 reads them, in dbt v2's `crates/dbt-eval`: each
entry deserializes as serde deserializes it, rendering its strings as it goes, then dbt v2's own
checks run, in its order. A data test's `sql` and `arguments`, an agent's `instructions` and a
judge's `rubric` stay as written, to render as the eval runs. A problem drops only the agent or
eval it's in, and names its file; one that a disabled case's own checks find is only a warning,
as the case never runs. Keys nothing reads warn, as in any properties file.

dbt v1 runs what dbt v2 does. A judge's provider, and a classifier's key, are checked as the
command starts, as dbt v2 checks them.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field, replace
from pathlib import PurePath
from typing import Any, Callable, TypeVar, Union, cast

from dbt.config.runtime import RuntimeConfig
from dbt.contracts.graph.manifest import Manifest
from jinja2 import nodes

from dbt_metricflow_sql.evals import duration, properties, references
from dbt_metricflow_sql.evals.entries import (
    AgentEntry,
    CaseEntry,
    ClassifierAssertion,
    DataTestAssertion,
    Deserializer,
    EvalConfig,
    EvalEntry,
    LlmJudgeAssertion,
    Stop,
    struct_fields,
    yaml_error,
)
from dbt_metricflow_sql.evals.platform import is_platform_model
from dbt_metricflow_sql.evals.project import AGENTS_KEY, EVALS_KEY, Renderer, schema_files
from dbt_metricflow_sql.evals.references import INSTRUCTION_CALLS, RUBRIC_CALLS, SQL_CALLS, Call
from dbt_metricflow_sql.evals.rust import debug, number_text, trim
from dbt_metricflow_sql.evals.spec import (
    AGENT_TYPES,
    BASE,
    CLAUDE_CODE,
    CLAUDE_CODE_EFFORTS,
    DEFAULT_AGENT_TIMEOUT,
    DEFAULT_SUCCEED_IF,
    DEFAULT_TRIALS,
    Agent,
    Assertion,
    Case,
    Classifier,
    Column,
    DataTest,
    Eval,
    LlmJudge,
    SucceedIf,
)

T = TypeVar("T")
# Each of a package's entries under one key, by name: every file and value written with it.
_Entries = dict[str, list[tuple[str, Any]]]

_MAX_CLASSES = 255

# A generic test's name, or a package's: `unique`, `dbt_utils.at_least_one`.
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# A test argument that is one call dbt renders, passed as that call, as dbt passes it.
_RENDERED_ARGUMENT = re.compile(r"\s*(env_var|ref|var|source|doc)\s*\(.+\)\s*")


@dataclass(frozen=True)
class Problem:
    # The schema file's, relative to its package's root.
    path: str
    message: str


@dataclass(frozen=True)
class ParsedEval:
    """An eval, with what selecting it needs."""

    eval: Eval
    package: str
    path: str
    enabled: bool
    tags: list[str]
    meta: dict[str, Any]
    # As dbt v2 names its node: its package, the folders its file is in under its resource path,
    # and its name.
    fqn: list[str]
    # The unique ids of what its enabled cases and its agents reference, as dbt v2's eval node
    # depends on them.
    depends_on: list[str] = field(default_factory=list)

    @property
    def unique_id(self) -> str:
        """As dbt v2 names the eval's node."""
        return f"eval.{self.package}.{self.eval.name}"


@dataclass
class Parsed:
    evals: list[ParsedEval] = field(default_factory=list)
    problems: list[Problem] = field(default_factory=list)
    warnings: list[Problem] = field(default_factory=list)


def parse_evals(manifest: Manifest, config: RuntimeConfig) -> Parsed:
    """Every dbt package's agents and evals, and their problems."""
    parsed = Parsed()
    renderer = Renderer(manifest, config)
    packages: dict[str, _Package] = {}
    # Each file's folders under its resource path, by its path, as its nodes' fqns have them.
    folders: dict[str, list[str]] = {}
    keys = (AGENTS_KEY, EVALS_KEY)
    for source_file in schema_files(manifest):
        if all(source_file.dfy.get(key) is None for key in keys):
            continue
        path = source_file.path.original_file_path
        package = source_file.project_name
        if package is None:
            raise ValueError(f"dbt gave {path} no package")
        try:
            entries = properties.entries(source_file.path.absolute_path, keys)
        except properties.NotRead as error:
            parsed.problems.append(Problem(path, str(error)))
            continue
        folders[path] = list(PurePath(source_file.path.relative_path).parts[:-1])
        if package not in packages:
            packages[package] = _Package(package, manifest, renderer, folders, parsed)
        packages[package].index(path, entries)
    # dbt v2 indexes every package's properties before it reads any of their entries.
    for each in packages.values():
        each.read()
    return parsed


class _Package:
    """Reads one dbt package's agents and evals."""

    def __init__(
        self,
        package: str,
        manifest: Manifest,
        renderer: Renderer,
        folders: dict[str, list[str]],
        parsed: Parsed,
    ) -> None:
        self.package = package
        self.manifest = manifest
        self.renderer = renderer
        self.folders = folders
        self.parsed = parsed
        # Its entries by name, as dbt v2 indexes them.
        self.indexed: dict[str, _Entries] = {AGENTS_KEY: {}, EVALS_KEY: {}}
        self.agents: dict[str, Agent] = {}
        # What each agent's `instructions` reference, which every eval it runs depends on.
        self.agent_calls: dict[str, list[nodes.Call]] = {}
        # Agents reported and dropped: evals run without them, and aren't reported for them.
        self.rejected: set[str] = set()

    def index(self, path: str, entries: dict[str, list[dict[Any, Any]]]) -> None:
        """
        Names a file's entries, evals' first, as dbt v2 indexes them: the first it can't name is
        reported, and none after it in the file is read.
        """
        for key in (EVALS_KEY, AGENTS_KEY):
            for value in entries.get(key, []):
                try:
                    name = self.name(value)
                except Stop as stop:
                    self.parsed.problems.append(Problem(path, str(stop)))
                    return
                self.indexed[key].setdefault(name, []).append((path, value))

    def name(self, value: dict[Any, Any]) -> str:
        if "name" not in value:
            raise yaml_error("", "missing field `name`")
        written = value["name"]
        # A block scalar's line break isn't part of it.
        if type(written) is str:
            written = written.removesuffix("\n")
        name = cast("str", Deserializer(self.renderer, self.package).read(str, written, ""))
        if " " in name:
            raise Stop(f"Resource name '{name}' contains forbidden characters")
        return name

    def read(self) -> None:
        # As dbt v2 takes a package's entries: evals' first.
        evals = self._take(EVALS_KEY)
        agents = self._take(AGENTS_KEY)
        for name, (path, value) in agents.items():
            agent = _Reader(path, self).agent(name, value)
            if agent is None:
                self.rejected.add(name)
            else:
                self.agents[name], self.agent_calls[name] = agent
        read: list[tuple[ParsedEval, list[nodes.Call]]] = []
        for name, (path, value) in evals.items():
            each = _Reader(path, self).eval(name, value)
            if each is not None:
                read.append(each)
        # As dbt v2 resolves what an eval's node depends on: once its package's entries are read.
        for parsed_eval, calls in read:
            depends_on = self._depends_on(parsed_eval, calls)
            if depends_on is not None:
                self.parsed.evals.append(replace(parsed_eval, depends_on=depends_on))

    def _take(self, key: str) -> dict[str, tuple[str, Any]]:
        """The entries named once, by name; those named alike are reported and dropped."""
        taken: dict[str, tuple[str, Any]] = {}
        for name, written in sorted(self.indexed[key].items()):
            if len(written) == 1:
                taken[name] = written[0]
                continue
            paths = ", ".join(path for path, _ in written)
            message = (
                f"There is more than one entry named '{name}' under `{key}:` in package"
                f" '{self.package}': {paths}"
            )
            self.parsed.problems.append(Problem(written[0][0], message))
        return taken

    def _depends_on(self, parsed_eval: ParsedEval, calls: list[nodes.Call]) -> list[str] | None:
        """The unique ids of what `calls` of `parsed_eval` name, if each names something."""
        # A disabled eval never runs, so nothing of it is resolved.
        if not parsed_eval.enabled:
            return []
        context = self.renderer.context(self.package)
        depends_on: list[str] = []
        ok = True
        for call in calls:
            try:
                unique_id = references.resolve(
                    self.manifest, context, call, parsed_eval.unique_id, self.package
                )
            except references.Unresolved as error:
                self.parsed.problems.append(Problem(parsed_eval.path, str(error)))
                ok = False
                continue
            if unique_id is not None and unique_id not in depends_on:
                depends_on.append(unique_id)
        return depends_on if ok else None


# An assertion, and the calls its fields make.
_ReadAssertion = Union[tuple[Assertion, list[nodes.Call]], None]


class _Reader:
    """Reads one entry of one schema file, reporting its problems."""

    def __init__(self, path: str, package: _Package) -> None:
        self.path = path
        self.package = package
        # Reading a disabled case, whose problems are warnings, as it never runs.
        self.in_disabled_case = False

    def error(self, message: str) -> None:
        parsed = self.package.parsed
        reported = parsed.warnings if self.in_disabled_case else parsed.problems
        reported.append(Problem(self.path, message))

    def read(self, cls: type[T], value: Any) -> T | None:
        """`value` as entry type `cls`; None, reported, if it isn't one."""
        de = Deserializer(self.package.renderer, self.package.package)
        try:
            result = cast("T", de.read(cls, value, ""))
        except Stop as stop:
            self.error(str(stop))
            return None
        self.package.parsed.warnings.extend(Problem(self.path, each) for each in de.ignored)
        return result

    def references(
        self, text: str, calls: tuple[Call, ...], key: str, what: str
    ) -> list[nodes.Call] | None:
        """The `calls` `text`, `what`'s `key`, makes; None, reported, if it isn't valid Jinja."""
        try:
            return references.find(text, calls)
        except references.JinjaError as error:
            self.error(f"{what} has `{key}` that isn't valid Jinja: {error}")
            return None

    def litellm_model(self, model: str, what: str) -> bool:
        """Whether `model` is in litellm notation, `provider/model`."""
        provider, _, name = model.partition("/")
        if provider and name:
            return True
        self.error(
            f"{what} has model '{model}'; name models as provider/model, e.g. openai/gpt-5-mini"
        )
        return False

    def classifier_model(self, model: str, what: str) -> bool:
        """Whether `model` is a TypeSafe Jev model, sent as is: no other provider classifies."""
        if model and "/" not in model:
            return True
        self.error(
            f"{what} has model '{model}'; a classifier runs on a TypeSafe Jev model, such as"
            " jev-latest"
        )
        return False

    def agent(self, name: str, value: Any) -> tuple[Agent, list[nodes.Call]] | None:
        """An agent, and what its `instructions` reference."""
        what = f"Agent '{name}'"
        # An agent that dropped a key it doesn't take, say a `command`, would answer differently
        # than its author meant.
        takes, _ = struct_fields(AgentEntry)
        unknown = [key for key in value if type(key) is str and key not in takes]
        for key in unknown:
            self.error(f"{what} has unknown field `{key}`; an agent takes {', '.join(takes)}")
        if unknown:
            return None
        raw = self.read(AgentEntry, value)
        if raw is None:
            return None
        ok = True
        agent_type = next((each for each in AGENT_TYPES if each == raw.type), None)
        if agent_type is None:
            types = ", ".join(AGENT_TYPES)
            self.error(f"{what} has `type: {raw.type}`; the agent types are {types}")
            ok = False
        named = self.litellm_model(raw.ai_model, what)
        ok &= named
        if agent_type == CLAUDE_CODE:
            ok &= self.claude_code(raw, what, named=named)
        # A `dbt/` agent runs on the dbt platform login: a schema file can't send its token
        # elsewhere. A `claude_code` agent has had its own error for `api_base`.
        if (
            agent_type != CLAUDE_CODE
            and raw.api_base is not None
            and is_platform_model(raw.ai_model)
        ):
            self.error(
                f"{what} has `api_base`, but its model '{raw.ai_model}' runs on your dbt platform"
                " account's AI gateway; remove `api_base`"
            )
            ok = False
        timeout = DEFAULT_AGENT_TIMEOUT
        if raw.timeout is not None:
            seconds = duration.seconds(trim(raw.timeout))
            if not seconds:
                self.error(
                    f"{what} has `timeout: {raw.timeout}`; give a duration like 90s, 10m or 1h"
                )
                return None
            timeout = seconds
        calls: list[nodes.Call] | None = []
        if raw.instructions is not None:
            calls = self.references(raw.instructions, INSTRUCTION_CALLS, "instructions", what)
        if calls is None or not ok:
            return None
        agent = Agent(
            name=name,
            ai_model=raw.ai_model,
            timeout=timeout,
            api_base=raw.api_base,
            max_tokens=raw.max_tokens,
            reasoning_effort=raw.reasoning_effort,
            instructions=raw.instructions,
            type=agent_type or BASE,
        )
        return agent, calls

    def claude_code(self, raw: AgentEntry, what: str, *, named: bool) -> bool:
        """Whether a `claude_code` agent has what Claude Code can run, as its sign-in runs it.

        `named` is whether its model is named as provider/model: a model that isn't has had
        its error, and gets no second one for its provider.
        """
        ok = True
        if raw.reasoning_effort is not None and raw.reasoning_effort not in CLAUDE_CODE_EFFORTS:
            self.error(
                f"{what} has `reasoning_effort: {raw.reasoning_effort}`; a claude_code agent's is"
                f" one of {', '.join(CLAUDE_CODE_EFFORTS)}"
            )
            ok = False
        if named and raw.ai_model.partition("/")[0] != "anthropic":
            self.error(
                f"{what} has model '{raw.ai_model}'; a claude_code agent runs on an anthropic/"
                " model, e.g. anthropic/claude-haiku-5-5"
            )
            ok = False
        if raw.api_base is not None:
            self.error(
                f"{what} has `api_base`, but a claude_code agent runs on Claude Code's own"
                " sign-in; remove `api_base`"
            )
            ok = False
        return ok

    def eval(self, name: str, value: Any) -> tuple[ParsedEval, list[nodes.Call]] | None:
        """An eval, and what its enabled cases and then its agents reference, once each."""
        raw = self.read(EvalEntry, value)
        if raw is None:
            return None
        what = f"Eval '{name}'"
        config = raw.config
        agents = self.eval_agents(what, config.agents)
        ok = True
        if not raw.cases:
            self.error(f"{what} has no cases; give it at least one")
            ok = False
        cases: list[Case] = []
        calls: list[nodes.Call] = []
        case_names: set[str] = set()
        for raw_case in raw.cases:
            # A disabled case is checked, but never runs, so its problems don't drop the eval.
            enabled = raw_case.config.enabled is not False
            self.in_disabled_case = not enabled
            read = self.case(raw_case, what, config)
            self.in_disabled_case = False
            if read is None:
                ok = ok and not enabled
                continue
            case, case_calls = read
            if case.name in case_names:
                self.error(f"{what} has more than one case named '{case.name}'")
                ok = False
                continue
            case_names.add(case.name)
            if enabled:
                calls.extend(case_calls)
                cases.append(case)
        if agents is None:
            return None
        # The agents' instructions render as the eval runs, so what they reference is the eval's.
        for agent in agents:
            calls.extend(self.package.agent_calls[agent.name])
        if not ok:
            return None
        parsed_eval = ParsedEval(
            eval=Eval(
                name=name,
                agents=agents,
                cases=cases,
                group=config.group,
            ),
            package=self.package.package,
            path=self.path,
            enabled=config.enabled is not False,
            tags=config.tags,
            meta=config.meta,
            fqn=[self.package.package, *self.package.folders[self.path], name],
        )
        # Once each: Jinja's nodes are equal when they're written alike.
        return parsed_eval, [call for index, call in enumerate(calls) if call not in calls[:index]]

    def eval_agents(self, what: str, configured: list[str] | None) -> list[Agent] | None:
        """
        The agents of the package `configured` names, in its order, once each, or all of them
        when it's None; None if there are none to run on.
        """
        agents, rejected = self.package.agents, self.package.rejected
        if not agents:
            # A package whose agents all have problems has had them reported.
            if not rejected:
                self.error(f"{what} has no agents to run on; define one under `agents:`")
            return None
        if configured is None:
            return list(agents.values())
        if not configured:
            self.error(
                f"{what} has `agents: []`; name the agents it runs on, or leave `agents` out to"
                " run it on every agent"
            )
            return None
        ok = True
        picked: list[Agent] = []
        for agent_name in configured:
            agent = agents.get(agent_name)
            if agent is not None:
                if agent not in picked:
                    picked.append(agent)
            # One reported and dropped is left out, as it is without `agents`.
            elif agent_name not in rejected:
                self.error(
                    f"{what} runs on agent '{agent_name}', which isn't an agent of its package;"
                    f" its agents are: {', '.join(agents)}"
                )
                ok = False
        return picked if ok and picked else None

    def case(
        self, raw: CaseEntry, eval_what: str, defaults: EvalConfig
    ) -> tuple[Case, list[nodes.Call]] | None:
        """A case, with its eval's config where its own doesn't say, and what it references."""
        what = f"{eval_what}: case '{raw.name}'"
        ok = True
        config = raw.config
        trials = config.trials or defaults.trials or DEFAULT_TRIALS
        min_pass_count = config.min_pass_count or defaults.min_pass_count
        if min_pass_count is not None and min_pass_count > trials:
            self.error(
                f"{what} has `min_pass_count: {min_pass_count}`, more than its {trials}"
                f" trial{'' if trials == 1 else 's'}; it can't be larger than `trials`"
            )
            ok = False
        if not trim(raw.question):
            self.error(f"{what} has an empty `question`; give it the question agents answer")
            ok = False
        if not raw.assertions and not any(column.assertions for column in raw.columns):
            self.error(f"{what} has no assertions; give it at least one")
            ok = False
        columns: list[Column] = []
        column_names: set[str] = set()
        for column in raw.columns:
            if column.name.lower() in column_names:
                self.error(f"{what} has more than one column named '{column.name}'")
                ok = False
            column_names.add(column.name.lower())
            columns.append(Column(column.name, column.description))
        written: list[tuple[Any, str | None]] = [(value, None) for value in raw.assertions]
        written += [(value, column.name) for column in raw.columns for value in column.assertions]
        assertions: list[Assertion] = []
        calls: list[nodes.Call] = []
        assertion_names: set[str] = set()
        for value, column_name in written:
            read = self.assertion(value, what, column_name)
            if read is None:
                ok = False
                continue
            assertion, assertion_calls = read
            if assertion.name in assertion_names:
                self.error(f"{what} has more than one assertion named '{assertion.name}'")
                ok = False
                continue
            assertion_names.add(assertion.name)
            calls.extend(assertion_calls)
            assertions.append(assertion)
        if not ok:
            return None
        case = Case(
            name=raw.name,
            question=raw.question,
            trials=trials,
            min_pass_count=min_pass_count or trials,
            assertions=assertions,
            columns=columns,
            tags=defaults.tags if config.tags is None else config.tags,
            meta={**defaults.meta, **config.meta},
        )
        return case, calls

    def assertion(self, value: Any, case: str, column: str | None) -> _ReadAssertion:
        """
        An assertion, read by its type as written, so that only its type's fields render; a
        column's are data tests.
        """
        if column is not None:
            case = f"{case}: column '{column}'"
        written = value if type(value) is dict else {}
        name, test, kind = (written.get(key) for key in ("name", "test", "type"))
        if type(name) is str:
            what = f"{case}: assertion '{name}'"
        elif type(test) is str:
            what = f"{case}: test '{test}'"
        else:
            what = f"{case}: an assertion"
        if column is not None and type(kind) is str and kind != DataTest.TYPE:
            self.error(
                f"{what} has `type: {kind}`; a column's assertions are data tests, with"
                f" `type: {DataTest.TYPE}`"
            )
            return None
        readers: dict[str, Callable[[], _ReadAssertion]] = {
            DataTest.TYPE: lambda: self.data_test(value, column, what),
            Classifier.TYPE: lambda: self.classifier(value, what),
            LlmJudge.TYPE: lambda: self.llm_judge(value, what),
        }
        read = readers.get(kind) if type(kind) is str else None
        if read is None:
            self.error(f"{what} needs a `type`: one of {', '.join(readers)}")
            return None
        return read()

    def classifier(self, value: Any, what: str) -> _ReadAssertion:
        raw = self.read(ClassifierAssertion, value)
        if raw is None:
            return None
        classes = raw.given.classes
        expect = [raw.expect] if isinstance(raw.expect, str) else raw.expect
        ok = True
        if not expect:
            self.error(f"{what} expects no class; name one of its `classes`")
            ok = False
        for unknown in (each for each in expect if each not in classes):
            self.error(
                f"{what} expects '{unknown}', which isn't one of its `classes`:"
                f" {', '.join(classes)}"
            )
            ok = False
        if len(classes) > _MAX_CLASSES:
            self.error(
                f"{what} has {len(classes)} `classes`; a classifier takes at most {_MAX_CLASSES}"
            )
            ok = False
        succeed_if: SucceedIf | None = DEFAULT_SUCCEED_IF
        written = raw.succeed_if
        if written is not None:
            succeed_if = SucceedIf.parse(written) if isinstance(written, str) else None
            if succeed_if is None:
                shown = debug(written) if isinstance(written, str) else number_text(written)
                self.error(
                    f"{what} has `succeed_if: {shown}`; compare the expected classes' probability"
                    ' to a number between 0 and 1 with >, >=, < or <=, such as ">0.8"'
                )
        ok &= self.classifier_model(raw.model, what)
        if succeed_if is None or not ok:
            return None
        kind = Classifier(raw.given.instructions, classes, expect, succeed_if, raw.model)
        return Assertion(raw.name, kind), []

    def llm_judge(self, value: Any, what: str) -> _ReadAssertion:
        raw = self.read(LlmJudgeAssertion, value)
        if raw is None:
            return None
        ok = self.litellm_model(raw.model, what)
        calls = self.references(raw.rubric, RUBRIC_CALLS, "rubric", what)
        if calls is None or not ok:
            return None
        return Assertion(raw.name, LlmJudge(model=raw.model, rubric=raw.rubric)), calls

    def data_test(self, value: Any, column: str | None, what: str) -> _ReadAssertion:
        """
        A data test: SQL of its own, or a generic data test, the project's or a package's, as a
        call to its macro.
        """
        raw = self.read(DataTestAssertion, value)
        if raw is None:
            return None
        if raw.sql is not None and raw.test is not None:
            self.error(f"{what} has both `sql` and `test`; give it one or the other")
            return None
        if raw.sql is not None:
            if raw.arguments is not None:
                self.error(f"{what} has `arguments`, which only a generic `test` takes")
                return None
            sql = raw.sql
        elif raw.test is not None:
            call = self.test_call(raw.test, raw.arguments, column, what)
            if call is None:
                return None
            sql = call
        else:
            self.error(
                f"{what} needs `sql`, a query whose rows are failures, or `test`, a generic data"
                " test such as unique"
            )
            return None
        name = raw.name
        if name is None and raw.test is not None:
            test_name = raw.test.replace(".", "_")
            name = test_name if column is None else f"{test_name}_{column}"
        if name is None:
            self.error(f"{what} needs a `name`; only a generic test's defaults to its own")
            return None
        calls = self.references(sql, SQL_CALLS, "sql", what)
        if calls is None:
            return None
        return Assertion(name, DataTest(sql=sql, test=raw.test, column=column)), calls

    def test_call(self, test: str, arguments: Any, column: str | None, what: str) -> str | None:
        """
        The call to generic test `test`'s macro that runs it on the agent's rows, as dbt calls it
        on a model: with `model` the rows' relation, `column_name` the column tested, and its
        arguments.
        """
        # As dbt v2 splits it, at the first `.`: `.unique` and `a.b.c` aren't names.
        *package, name = test.split(".", 1)
        if not all(_IDENTIFIER.fullmatch(part) for part in [*package, name]):
            self.error(
                f"{what} has `test: {test}`; name a generic data test as name or package.name,"
                " such as unique or dbt_utils.at_least_one"
            )
            return None
        call = ".".join([*package, f"test_{name}"]) + "(model=this"
        if column is not None:
            call += f", column_name={_quote(column)}"
        arguments = {} if arguments is None else arguments
        if type(arguments) is not dict or any(type(key) is not str for key in arguments):
            self.error(f"{what} has `arguments` that aren't a mapping of names to values")
            return None
        for key, argument in arguments.items():
            if key == "model" or (key == "column_name" and column is not None):
                passed = (
                    "`model` (the agent's rows) and `column_name`"
                    if column is not None
                    else "`model`, the agent's rows,"
                )
                self.error(f"{what} has argument `{key}`; dbt passes {passed} itself")
                return None
            try:
                call += f", {key}={_jinja_argument(argument)}"
            except _NotJson:
                self.error(f"{what} has argument `{key}` that isn't a value a macro takes")
                return None
        return "{{ " + call + ") }}"


class _NotJson(ValueError):
    """A test argument JSON can't hold: dbt v2 passes a macro its arguments as JSON."""


def _jinja_argument(value: object) -> str:
    """
    A test argument as Jinja, as dbt v2 passes it: a string that is one call dbt renders, or a
    `{{ }}` expression, as that expression, and anything else as a literal.
    """
    if type(value) is str:
        if _RENDERED_ARGUMENT.fullmatch(value) or value.startswith("get_where_subquery("):
            return value
        if value.startswith("{{") and value.endswith("}}"):
            return value[2:-2].strip()
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    if type(value) is list:
        return "[" + ",".join(_jinja_argument(item) for item in value) + "]"
    if type(value) is dict:
        items = {_json_key(key): item for key, item in value.items()}
        pairs = (f'"{key}":{_jinja_argument(items[key])}' for key in sorted(items))
        return "{" + ",".join(pairs) + "}"
    # JSON has no infinity, so it's null.
    if value is None or (type(value) is float and not math.isfinite(value)):
        return "none"
    if type(value) is bool:
        return "true" if value else "false"
    if type(value) is int:
        return str(value)
    if type(value) is float:
        return repr(value)
    raise _NotJson(value)


def _json_key(key: Any) -> str:
    """A mapping's key as JSON has it: text."""
    if type(key) is str:
        return key
    if type(key) is bool:
        return "true" if key else "false"
    if type(key) is int:
        return str(key)
    raise _NotJson(key)


def _quote(text: str) -> str:
    """`text` as a Jinja string literal."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"
