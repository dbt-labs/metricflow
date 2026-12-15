"""Running evals: each agent answers each case `trials` times, and each trial is graded.

As dbt v2 runs them (dbt v2's `run.rs`): a trial passes when every assertion passes. A trial
that couldn't happen (its harness failing, an assertion that couldn't be checked) is an error and
isn't graded; one that ends without an answer fails. An agent's other trials wait until its harness
starts its first one, and when the harness fails before it starts, they aren't tried: they end with
the same error.
A case passes for an agent when at least its `min_pass_count` of its trials pass, and an eval
passes when every case passes for every agent.
"""

from __future__ import annotations

import collections
import contextvars
import datetime
import functools
import itertools
import re
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, replace
from typing import Final, Literal, TypeVar

from dbt.adapters.base.relation import BaseRelation

from dbt_metricflow_sql.evals import acp, budget, classifier, data_tests, judge, models
from dbt_metricflow_sql.evals.acp import AgentError, AgentRun, InfraError
from dbt_metricflow_sql.evals.budget import AgentResult, Failed, NoSql, TrialView
from dbt_metricflow_sql.evals.data_tests import Captured, CaptureError, CheckError, RenderError
from dbt_metricflow_sql.evals.display import one_line
from dbt_metricflow_sql.evals.parse import ParsedEval
from dbt_metricflow_sql.evals.project import Renderer
from dbt_metricflow_sql.evals.spec import (
    Agent,
    Assertion,
    Case,
    Classifier,
    DataTest,
    Eval,
    LlmJudge,
)
from dbt_metricflow_sql.evals.warehouse import Warehouse

Status = Literal["pass", "fail", "error"]
PASS: Final = "pass"
FAIL: Final = "fail"
ERROR: Final = "error"
# Each eval's trials answering at once, and being graded at once, as dbt v2 runs them.
CONCURRENT_TRIALS = 4
# A DuckDB file is locked by whichever process opens it: dbt, once it grades, or agents' tools.
_LOCKING_ADAPTERS = frozenset({"duckdb"})
# How many failing results an eval's message lists.
_LISTED_FAILURES = 5
T = TypeVar("T")


@dataclass(frozen=True)
class AssertionResult:
    name: str
    # The assertion's `type`.
    kind: str
    status: Status
    # Why it didn't pass, or the grader's reason.
    message: str | None = None
    rubric: str | None = None
    # As the judge saw it, rendered.
    rendered_rubric: str | None = None
    # The generic test a data test runs, e.g. `unique`.
    test: str | None = None
    column: str | None = None
    # As written; a generic test's is a call to its macro.
    sql: str | None = None
    # As it ran, with `{{ this }}` the trial's table. Each row it returns is a failure.
    rendered_sql: str | None = None
    # A failing data test's first rows, as a table.
    rows: str | None = None


@dataclass(frozen=True)
class TrialResult:
    # Which of its case and agent's trials it is, from 0.
    trial_index: int
    started_at: datetime.datetime
    status: Status
    # Why it didn't pass: the agent's or the first assertion's reason.
    reason: str | None
    agent: AgentRun
    # What the agent's SQL returned, when the trial was graded.
    result: AgentResult | None
    assertions: list[AssertionResult]


@dataclass(frozen=True)
class CaseResult:
    """One case answered by one agent: `<eval>.<case>.<agent>`."""

    case: Case
    agent: Agent
    status: Status
    trials: list[TrialResult]


def graded_and_passed(trials: Sequence[TrialResult]) -> tuple[int, int]:
    """How many of `trials` were graded, and how many of those passed."""
    graded = [trial for trial in trials if trial.status != ERROR]
    return len(graded), sum(trial.status == PASS for trial in graded)


@dataclass(frozen=True)
class EvalResult:
    parsed: ParsedEval
    # The eval as it ran, on the agents `--agents` picked.
    eval: Eval
    cases: list[CaseResult]


@dataclass(frozen=True)
class Answer:
    """A trial the agent has finished, before it is graded."""

    case_index: int
    agent_index: int
    trial_index: int
    started_at: datetime.datetime
    agent: AgentRun


@dataclass(frozen=True)
class _Graded:
    """How an assertion went, before it's named with what it checks."""

    status: Status
    message: str | None = None
    rendered_rubric: str | None = None
    rendered_sql: str | None = None
    rows: str | None = None


# What's left of a trial's grading once the run is stopped, as agents' trials end then too.
_STOPPED = _Graded(ERROR, classifier.STOPPED)


@dataclass(frozen=True)
class _RenderFailed:
    reason: str


@dataclass
class _FirstTrial:
    """How an agent's first trial in the invocation started."""

    # Set once it started, or once its harness failed before starting it.
    settled: threading.Event = field(default_factory=threading.Event)
    # Why its harness failed before starting it.
    failed: str | None = None


@dataclass
class Runner:
    """What every trial of an invocation shares."""

    warehouse: Warehouse
    renderer: Renderer
    # The servers trials share.
    servers: acp.Servers
    # Each judge's model, by its name.
    judges: Mapping[str, models.Model]
    # What grades classifiers, if any eval has one.
    jev: classifier.Jev | None
    # Makes the tables trials write unique to the invocation.
    relation_prefix: str
    # Reports what happens as it happens, e.g. a trial that couldn't be answered.
    report: Callable[[str], None]
    # Compiles semantic SQL to the warehouse's, raising `CaptureError` when it can't.
    compile: Callable[[str], str]
    _relations: itertools.count[int] = field(default_factory=itertools.count)
    # By agent name and AI model.
    _first_trials: dict[tuple[str, str], _FirstTrial] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    # Set once the run is stopped, e.g. with Ctrl-C: trials being graded ask no more graders.
    _stopped: threading.Event = field(default_factory=threading.Event)

    def stop(self) -> None:
        self._stopped.set()

    def answer(self, parsed: ParsedEval, eval: Eval, trials: ThreadPoolExecutor) -> list[Answer]:
        """Has each agent answer each case `trials` times, `CONCURRENT_TRIALS` at once."""
        # Instructions render once per eval, as dbt v2 renders them against its node.
        agents = [self._render_instructions(agent, parsed.package) for agent in eval.agents]
        jobs = [
            functools.partial(self._answer, eval, case_index, agent_index, rendered, trial_index)
            for case_index, case in enumerate(eval.cases)
            for agent_index, rendered in enumerate(agents)
            for trial_index in range(case.trials)
        ]
        return _buffered(trials, jobs)

    def run(self, parsed: ParsedEval, eval: Eval, trials: ThreadPoolExecutor) -> EvalResult:
        """Answers every trial of `eval`, then grades them."""
        return self.grade(parsed, eval, self.answer(parsed, eval, trials), trials)

    def grade(
        self, parsed: ParsedEval, eval: Eval, answers: list[Answer], trials: ThreadPoolExecutor
    ) -> EvalResult:
        """Grades every answer, `CONCURRENT_TRIALS` at once, and gives the eval's result."""
        jobs = [functools.partial(self._settle, parsed, eval, answer) for answer in answers]
        by_case: dict[tuple[int, int], list[TrialResult]] = {}
        for answer, trial in zip(answers, _buffered(trials, jobs)):
            by_case.setdefault((answer.case_index, answer.agent_index), []).append(trial)
        cases = [
            self._case_result(eval, case, agent, by_case.get((case_index, agent_index), []))
            for case_index, case in enumerate(eval.cases)
            for agent_index, agent in enumerate(eval.agents)
        ]
        return EvalResult(parsed, eval, cases)

    def _case_result(
        self, eval: Eval, case: Case, agent: Agent, trials: list[TrialResult]
    ) -> CaseResult:
        graded, passed = graded_and_passed(trials)
        # A case judged on few of its trials says so, so a pass can't hide that most trials
        # couldn't happen.
        if graded > 0 and graded * 2 < len(trials):
            reason = next(
                (t.reason for t in trials if t.status == ERROR and t.reason), "no reason given"
            )
            self.report(
                f"{eval.name}.{case.name}.{agent.name} was graded on only {graded} of its"
                f" {len(trials)} trials; the others couldn't be graded ({reason})"
            )
        status = case_status(graded, passed, len(trials), case.min_pass_count)
        return CaseResult(case, agent, status, trials)

    def _render_instructions(self, agent: Agent, package: str) -> Agent | _RenderFailed:
        """`agent` with its instructions rendered, or why they don't render."""
        if agent.instructions is None:
            return agent
        rendered = self._render(agent.instructions, package)
        if isinstance(rendered, _RenderFailed):
            return _RenderFailed(
                f"agent '{agent.name}': its instructions don't render: {rendered.reason}"
            )
        return replace(agent, instructions=rendered)

    def _render(self, text: str, package: str) -> str | _RenderFailed:
        try:
            # Open, as Jinja can query the warehouse, e.g. with `run_query`.
            with self.warehouse.connection():
                return self.renderer.render(text, package)
        except Exception as error:
            return _RenderFailed(one_line(error))

    def _answer(
        self,
        eval: Eval,
        case_index: int,
        agent_index: int,
        rendered: Agent | _RenderFailed,
        trial_index: int,
    ) -> Answer:
        """One trial's answer: whatever goes wrong in it is its own error, not the others'."""
        started_at = datetime.datetime.now(datetime.timezone.utc)
        case = eval.cases[case_index]
        if isinstance(rendered, _RenderFailed):
            agent_run = AgentRun(InfraError(rendered.reason))
            self._report_unanswered(eval, case, eval.agents[agent_index], trial_index, agent_run)
        else:
            agent_run = self._run_agent(eval, case, rendered, trial_index)
        return Answer(case_index, agent_index, trial_index, started_at, agent_run)

    def _report_unanswered(
        self, eval: Eval, case: Case, agent: Agent, trial_index: int, agent_run: AgentRun
    ) -> None:
        # As it ends, not only once its eval has, so a failing setup shows while the eval's other
        # trials go on.
        if isinstance(agent_run.end, (AgentError, InfraError)):
            self.report(
                f"{eval.name}.{case.name}.{agent.name}, trial {trial_index + 1} of {case.trials}:"
                f" {agent_run.end.reason}"
            )

    def _run_agent(self, eval: Eval, case: Case, agent: Agent, trial_index: int) -> AgentRun:
        """
        Has `agent` answer `case`'s question, unless its harness failed to start the agent's first
        trial: then it ends with that trial's error, which was reported with it.
        """
        key = (agent.name, agent.ai_model)
        with self._lock:
            first = self._first_trials.get(key)
            ours = first is None
            if first is None:
                first = self._first_trials[key] = _FirstTrial()
        if not ours:
            first.settled.wait()
            if first.failed is not None:
                return AgentRun(InfraError(first.failed))
            agent_run = self._run_once(case, agent, None)
        else:
            try:
                # The first trial gets a second try at a session its harness couldn't start, so a
                # one-off failure doesn't end every other trial of the agent.
                agent_run = self._run_once(case, agent, first.settled.set)
                if _no_session(agent_run) is not None:
                    agent_run = self._run_once(case, agent, first.settled.set)
                # A session its harness can't start, before it has seen the question, fails the same
                # way for every trial of the agent.
                first.failed = _no_session(agent_run)
            finally:
                first.settled.set()
        self._report_unanswered(eval, case, agent, trial_index, agent_run)
        return agent_run

    def _run_once(self, case: Case, agent: Agent, on_thread: Callable[[], None] | None) -> AgentRun:
        try:
            return self.servers.run(agent, acp.prompt(case), on_thread=on_thread)
        except Exception as error:
            return AgentRun(InfraError(f"the trial failed: {one_line(error)}"))

    def _settle(self, parsed: ParsedEval, eval: Eval, answer: Answer) -> TrialResult:
        """Grades an answer, unless the agent didn't give one."""
        agent_run = answer.agent
        result: AgentResult | None = None
        assertions: list[AssertionResult] = []
        status: Status
        if isinstance(agent_run.end, (AgentError, InfraError)):
            status = ERROR if isinstance(agent_run.end, InfraError) else FAIL
            reason: str | None = agent_run.end.reason
        else:
            try:
                result, assertions = self._grade(parsed, eval.cases[answer.case_index], agent_run)
            except Exception as error:
                failed = _grading_failed(error)
                status, reason = failed.status, failed.message
            else:
                status, reason = graded_trial(assertions)
        return TrialResult(
            answer.trial_index, answer.started_at, status, reason, agent_run, result, assertions
        )

    def _grade(
        self, parsed: ParsedEval, case: Case, agent_run: AgentRun
    ) -> tuple[AgentResult, list[AssertionResult]]:
        """Grades an answered trial with each of its case's assertions, and what its SQL returned."""
        captured: Captured | CaptureError
        try:
            sql = agent_run.sql
            if sql is not None and agent_run.semantic:
                sql = self.compile(sql)
            captured = data_tests.capture(self.warehouse, sql, self._new_relation, self.report)
        except CaptureError as error:
            captured = error
        try:
            result = self._result(agent_run, captured)
            trial = TrialView(
                case.question,
                agent_run.tool_calls if agent_run.thread_id is not None else None,
                agent_run.answer or "",
                agent_run.sql,
                result,
            )
            graded: dict[str, _Graded] = {}
            classifiers: list[tuple[str, Classifier]] = []
            for assertion in case.assertions:
                kind = assertion.kind
                if self._stopped.is_set():
                    graded[assertion.name] = _STOPPED
                    continue
                if isinstance(kind, Classifier):
                    classifiers.append((assertion.name, kind))
                    continue
                try:
                    if isinstance(kind, DataTest):
                        graded[assertion.name] = self._data_test(parsed.package, kind, captured)
                    else:
                        graded[assertion.name] = self._judge(parsed.package, kind, trial)
                except Exception as error:
                    graded[assertion.name] = _grading_failed(error)
            # Last, as dbt v2 grades them: together, in one request to each model.
            if classifiers:
                graded.update(self._classify(trial, classifiers))
        finally:
            if isinstance(captured, Captured):
                warning = data_tests.drop(self.warehouse, captured.relation)
                if warning:
                    self.report(warning)
        return result, [_named(assertion, graded[assertion.name]) for assertion in case.assertions]

    def _new_relation(self) -> BaseRelation:
        """A relation of its own for a trial's rows, numbered only once its SQL is checked."""
        return self.warehouse.relation(f"{self.relation_prefix}_{next(self._relations)}")

    def _result(self, agent_run: AgentRun, captured: Captured | CaptureError) -> AgentResult:
        if isinstance(captured, CaptureError):
            return NoSql() if agent_run.sql is None else Failed(str(captured))
        try:
            return data_tests.sample(self.warehouse, captured, budget.JUDGE_ROWS)
        except Exception as error:
            return Failed(f"couldn't read the agent's rows: {one_line(error)}")

    def _data_test(
        self, package: str, kind: DataTest, captured: Captured | CaptureError
    ) -> _Graded:
        """Fails when the agent gave no rows, or none with the column it tests; else by its rows."""
        if isinstance(captured, CaptureError):
            return _Graded(FAIL if captured.agents else ERROR, str(captured))
        if kind.column is not None and not captured.has_column(kind.column):
            return _Graded(
                FAIL,
                f"the agent's rows have no column '{kind.column}'; they have"
                f" {', '.join(captured.columns)}",
            )
        try:
            rendered = data_tests.render(self.warehouse, self.renderer, kind.sql, package, captured)
        except RenderError as error:
            return _Graded(ERROR, str(error))
        try:
            violations = data_tests.check(self.warehouse, rendered)
        except CheckError as error:
            return _Graded(ERROR, str(error), rendered_sql=rendered.sql)
        if violations.failures == 0:
            return _Graded(PASS, rendered_sql=rendered.sql)
        return _Graded(
            FAIL, data_tests.failed(violations), rendered_sql=rendered.sql, rows=violations.shown
        )

    def _judge(self, package: str, kind: LlmJudge, trial: TrialView) -> _Graded:
        # Rendered as its trial is graded, as dbt v2 renders it: on DuckDB, a rubric that queries
        # the warehouse would lock agents still answering out of it.
        rubric = self._render(kind.rubric, package)
        if isinstance(rubric, _RenderFailed):
            return _Graded(ERROR, f"the rubric doesn't render: {rubric.reason}")
        graded = _from_budget(judge.grade(self.judges[kind.model], trial, rubric))
        return replace(graded, rendered_rubric=rubric)

    def _classify(
        self, trial: TrialView, classifiers: list[tuple[str, Classifier]]
    ) -> dict[str, _Graded]:
        # Made before any agent runs whenever a selected eval has a classifier.
        assert self.jev is not None
        try:
            graded = classifier.grade(self.jev, trial, classifiers, self._stopped)
        except Exception as error:
            return {name: _grading_failed(error) for name, _ in classifiers}
        return {name: _from_budget(each) for (name, _), each in zip(classifiers, graded)}


def _named(assertion: Assertion, graded: _Graded) -> AssertionResult:
    """How `assertion` went, with what it checks."""
    kind = assertion.kind
    return AssertionResult(
        assertion.name,
        kind.TYPE,
        graded.status,
        graded.message,
        rubric=kind.rubric if isinstance(kind, LlmJudge) else None,
        rendered_rubric=graded.rendered_rubric,
        test=kind.test if isinstance(kind, DataTest) else None,
        column=kind.column if isinstance(kind, DataTest) else None,
        sql=kind.sql if isinstance(kind, DataTest) else None,
        rendered_sql=graded.rendered_sql,
        rows=graded.rows,
    )


def _from_budget(graded: budget.Graded) -> _Graded:
    """How a model graded an assertion, with what it saw cut, to fit its budget, after why."""
    status: Status = PASS if graded.passed else ERROR if graded.passed is None else FAIL
    message = graded.message
    if graded.truncated:
        message += f" (the grader saw cut input: {'; '.join(graded.truncated)})"
    return _Graded(status, message)


def _grading_failed(error: Exception) -> _Graded:
    return _Graded(ERROR, f"grading failed: {one_line(error)}")


def _buffered(pool: ThreadPoolExecutor, jobs: Sequence[Callable[[], T]]) -> list[T]:
    """
    Each job's result, in order, with at most `CONCURRENT_TRIALS` started and not yet taken, as
    dbt v2's `buffered` runs them.
    """
    results: list[T] = []
    running: collections.deque[Future[T]] = collections.deque()
    for job in jobs:
        if len(running) == CONCURRENT_TRIALS:
            results.append(running.popleft().result())
        running.append(_submit(pool, job))
    results.extend(future.result() for future in running)
    return results


def _submit(pool: ThreadPoolExecutor, job: Callable[[], T]) -> Future[T]:
    # In a copy of the caller's context: dbt keeps the invocation's state, e.g. what `env_var()`
    # reads, in context variables, which a pool's threads don't inherit.
    context = contextvars.copy_context()
    return pool.submit(lambda: context.run(job))


def run_evals(
    runner: Runner,
    selected: Sequence[tuple[ParsedEval, Eval]],
    on_done: Callable[[EvalResult], None],
) -> None:
    """
    Runs as many evals at once as dbt runs nodes, the profile's `threads`, as dbt v2 does, calling
    `on_done` as each ends. Each eval's trials all answer before any is graded: grading reaches
    the warehouse, and on DuckDB, every eval's do, as dbt keeps the file locked from then on, so
    agents still answering couldn't query it.
    """
    threads = max(1, runner.warehouse.threads)
    evals = ThreadPoolExecutor(threads, thread_name_prefix="dbt_eval")
    # Enough that every eval running has its trials running.
    trials = ThreadPoolExecutor(threads * CONCURRENT_TRIALS, thread_name_prefix="dbt_eval_trial")
    try:
        jobs: list[Callable[[], EvalResult]]
        if runner.warehouse.adapter_type in _LOCKING_ADAPTERS:
            answering = [
                _submit(evals, functools.partial(runner.answer, parsed, eval, trials))
                for parsed, eval in selected
            ]
            answered = [future.result() for future in answering]
            # Agents' own tools may keep the file open, which would lock grading out of it.
            runner.servers.close()
            jobs = [
                functools.partial(runner.grade, parsed, eval, answers, trials)
                for (parsed, eval), answers in zip(selected, answered)
            ]
        else:
            jobs = [
                functools.partial(runner.run, parsed, eval, trials) for parsed, eval in selected
            ]
        running = [_submit(evals, job) for job in jobs]
        # Here, not on the evals' threads, so a run stopped, e.g. with Ctrl-C, has reported
        # whole the evals it ends with.
        for future in as_completed(running):
            on_done(future.result())
    except BaseException:
        # The trials that haven't started never do, and those being graded stop asking graders,
        # rather than every one running before the process can exit.
        runner.stop()
        for pool in (evals, trials):
            pool.shutdown(wait=False, cancel_futures=True)
        raise
    for pool in (evals, trials):
        pool.shutdown()


def graded_trial(assertions: Sequence[AssertionResult]) -> tuple[Status, str | None]:
    """
    An answered trial's status from its assertions', and why it didn't pass: its first assertion
    with that status. A failed assertion fails the trial even when another couldn't be checked.
    """
    statuses = {assertion.status for assertion in assertions}
    status: Status = FAIL if FAIL in statuses else ERROR if ERROR in statuses else PASS
    reason = next(
        (
            f"assertion '{assertion.name}': {assertion.message or ''}"
            for assertion in assertions
            if assertion.status == status != PASS
        ),
        None,
    )
    return status, reason


def case_status(graded: int, passed: int, trials: int, min_pass_count: int) -> Status:
    """
    A case's status for an agent: whether `passed` reaches `min_pass_count`. When it doesn't, but
    the trials that couldn't be graded could have made up the difference, it couldn't be graded.
    """
    if graded == 0:
        return ERROR
    if passed >= min_pass_count:
        return PASS
    if passed + (trials - graded) >= min_pass_count:
        return ERROR
    return FAIL


def outcome(result: EvalResult) -> tuple[Status, str | None]:
    """
    The eval's status and message: an error when nothing could be graded, a failure when any case
    didn't pass for an agent.
    """
    name = result.eval.name
    failing = [case for case in result.cases if case.status != PASS]
    if not failing:
        return PASS, None
    if len(failing) == len(result.cases) and all(case.status == ERROR for case in failing):
        reason = next(
            (trial.reason for case in failing for trial in case.trials if trial.reason),
            "no trial could be graded",
        )
        return ERROR, f"No trial of eval '{name}' could be graded: {reason}"
    listed = [_describe(name, case) for case in failing[:_LISTED_FAILURES]]
    lines = [line for line, _ in listed]
    if len(failing) > _LISTED_FAILURES:
        lines.append(f"and {len(failing) - _LISTED_FAILURES} more")
    message = (
        f"Eval '{name}' failed: {len(failing)} of {len(result.cases)} case results didn't pass:"
        f" {'; '.join(lines)}"
    )
    # A failing data test's rows follow, as `dbt test` shows them.
    for _, rows in listed:
        if rows:
            message += f"\n{rows}"
    return FAIL, message


def _no_session(agent_run: AgentRun) -> str | None:
    """Why the agent's harness failed before it started the trial's session, if it did."""
    end = agent_run.end
    return end.reason if isinstance(end, InfraError) and agent_run.thread_id is None else None


def _describe(eval_name: str, result: CaseResult) -> tuple[str, str | None]:
    """
    One failing result: its id, how many trials passed and its first reason, and, when that
    reason is a data test's, what the test returned.
    """
    case_id = f"{eval_name}.{result.case.name}.{result.agent.name}"
    failed = next((trial for trial in result.trials if trial.status != PASS), None)
    reason = (failed.reason if failed else None) or "no reason given"
    rows = None
    if failed is not None:
        # The assertion the trial's reason names: its first with the trial's status.
        assertion = next((a for a in failed.assertions if a.status == failed.status), None)
        if assertion is not None and assertion.rows:
            rows = (
                f"{case_id}, trial {failed.trial_index + 1} of {len(result.trials)}, assertion"
                f" '{assertion.name}' returned:\n{assertion.rows}"
            )
    graded, passed = graded_and_passed(result.trials)
    trials, needs = len(result.trials), result.case.min_pass_count
    if graded == 0:
        line = f"{case_id} couldn't be graded ({reason})"
    elif result.status == ERROR:
        line = (
            f"{case_id} passed {passed} of {trials} trials, needs {needs}, and"
            f" {trials - graded} couldn't be graded ({reason})"
        )
    else:
        line = f"{case_id} passed {passed} of {trials} trials, needs {needs} ({reason})"
    return line, rows


def relation_prefix(invocation_id: str) -> str:
    """
    The prefix of the tables an invocation's trials write: its whole id, as its leading
    characters are a timestamp, which invocations started close together share.
    """
    return f"dbt_eval_{re.sub(r'[^a-z0-9]', '', invocation_id.lower())}"


class Reporter:
    """Prints lines from any thread, whole."""

    def __init__(self) -> None:
        self._lock = threading.Lock()

    def __call__(self, line: str) -> None:
        with self._lock:
            print(line, flush=True)
