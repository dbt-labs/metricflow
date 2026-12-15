"""`dbtsl eval`: runs the project's evals, as `dbt eval` runs them in dbt v2, on dbt Wizard, or on
Claude Code for `claude_code` agents.

Any problem in the project's agents or evals stops it before any agent runs, and so does an agent's
harness missing or too old, then a judge or classifier without a client, e.g. without its API key: every
grader's is made first. It prints each eval's outcome as it ends, then a summary, writes every trial to
`target/eval_trials.jsonl`, and exits non-zero when any eval fails or couldn't be graded.
"""

from __future__ import annotations

import os
import sys
import urllib.error
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path

from dbt.config.runtime import RuntimeConfig
from dbt.contracts.graph.manifest import Manifest
from dbt.flags import get_flags
from dbt_common.invocation import get_invocation_id

from dbt_metricflow_sql import eval_vars, plugin
from dbt_metricflow_sql.client import MetricFlowError
from dbt_metricflow_sql.evals import acp, classifier, claude_code, models, platform, trials, wizard
from dbt_metricflow_sql.evals.data_tests import CaptureError
from dbt_metricflow_sql.evals.parse import ParsedEval, parse_evals
from dbt_metricflow_sql.evals.project import Renderer, root_project
from dbt_metricflow_sql.evals.run import (
    ERROR,
    FAIL,
    PASS,
    EvalResult,
    Reporter,
    Runner,
    outcome,
    relation_prefix,
    run_evals,
)
from dbt_metricflow_sql.evals.select import Selection
from dbt_metricflow_sql.evals.spec import BASE, CLAUDE_CODE, Classifier, Eval, LlmJudge
from dbt_metricflow_sql.evals.warehouse import Warehouse


def run(
    manifest: Manifest,
    config: RuntimeConfig,
    selection: Selection,
    agents: Sequence[str] | None,
) -> int:
    parsed = parse_evals(manifest, config)
    for warning in parsed.warnings:
        print(f"Warning: {warning.path}: {warning.message}", file=sys.stderr)
    if parsed.problems:
        for problem in parsed.problems:
            print(f"{problem.path}: {problem.message}", file=sys.stderr)
        return 1
    for message in selection.warnings:
        print(f"Warning: {message}", file=sys.stderr)
    selected = selection.of(parsed.evals, root_project(manifest))
    if not selected:
        # dbt v2 warns only when no node of any kind is selected; v1 selects only evals, and
        # says so.
        print(
            f"Warning: The selection criterion '{selection}' does not match any enabled evals",
            file=sys.stderr,
        )
        return 0
    warehouse = Warehouse(manifest)
    try:
        picked = _picked(selected, agents)
        # Before the graders, as dbt v2 locates Wizard, though locating may install Wizard, as
        # `dbt wizard` does.
        harnesses = _harnesses({agent.type for _, eval in picked for agent in eval.agents}, config)
        judges, jev = _graders([eval for _, eval in picked])
        if any(
            platform.is_platform_model(agent.ai_model)
            for _, eval in picked
            for agent in eval.agents
        ):
            unsafe = platform.check_base_url(os.environ)
            if unsafe is not None:
                raise _Refused(unsafe)
    except (_Refused, wizard.WizardError, claude_code.ClaudeCodeError) as refused:
        print(refused, file=sys.stderr)
        return 1
    report = Reporter()
    invocation_id = get_invocation_id()
    statuses: list[str] = []
    results: list[EvalResult] = []

    def done(result: EvalResult) -> None:
        status, message = outcome(result)
        statuses.append(status)
        results.append(result)
        report(message or f"Eval '{result.eval.name}' passed: {len(result.cases)} case results")

    path = Path(config.project_target_path) / trials.FILE_NAME
    with acp.Servers(harnesses, Path(config.project_root)) as servers:
        prefix = relation_prefix(invocation_id)
        runner = Runner(
            warehouse,
            Renderer(manifest, config),
            servers,
            judges,
            jev,
            prefix,
            report,
            _compiler(manifest, config),
        )
        try:
            run_evals(runner, picked, done)
        finally:
            # The evals that ended, even when the run is stopped, e.g. with Ctrl-C.
            trials.write(path, invocation_id, results)
    counts = {status: statuses.count(status) for status in (PASS, FAIL, ERROR)}
    report(
        f"\nRan {len(results)} eval{'' if len(results) == 1 else 's'}: {counts[PASS]} passed,"
        f" {counts[FAIL]} failed, {counts[ERROR]} couldn't be graded. Trials: {path}"
    )
    return 0 if counts[PASS] == len(results) else 1


def _compiler(manifest: Manifest, config: RuntimeConfig) -> Callable[[str], str]:
    """Compiles an agent's semantic SQL through the project's own semantic layer, as `--local`."""

    def compile_sql(sql: str) -> str:
        try:
            compiled = plugin.compile_locally(manifest, config, sql)
        except MetricFlowError as error:
            # The semantic layer answers SQL it can't compile with a 400; anything else, such as a
            # server that won't start, isn't the agent's failure.
            cause = error.__cause__
            rejected = isinstance(cause, urllib.error.HTTPError) and cause.code == 400
            if not rejected:
                raise CaptureError(f"the semantic layer failed: {error}", agents=False) from error
            raise CaptureError(
                f"the agent's semantic SQL doesn't compile: {error}", agents=True
            ) from error
        if compiled.explain:
            raise CaptureError("the agent's semantic SQL is an EXPLAIN, not a query", agents=True)
        return compiled.sql

    return compile_sql


def _agent_env(config: RuntimeConfig) -> dict[str, str]:
    """What has agents' `dbtsl` commands read the project as the evals do, from the project."""
    flags = get_flags()
    env = {
        # Absolute: a relative one is relative to where the evals run, not the project.
        "DBT_PROFILES_DIR": str(Path(flags.PROFILES_DIR).absolute()),
        "DBT_PROFILE": config.profile_name,
        "DBT_TARGET": config.target_name,
    }
    if flags.VARS:
        env[eval_vars.EVAL_VARS_ENV] = eval_vars.encode(flags.VARS)
    return env


def _harnesses(types: set[str], config: RuntimeConfig) -> dict[str, acp.Harness]:
    """The harness of each agent type the evals run, by type."""
    harnesses: dict[str, acp.Harness] = {}
    if BASE in types:
        harnesses[BASE] = wizard.Wizard.locate()
    if CLAUDE_CODE in types:
        harnesses[CLAUDE_CODE] = claude_code.ClaudeCode(
            claude_code.locate_adapter(), _agent_env(config), Path(config.project_target_path)
        )
    return harnesses


class _Refused(Exception):
    """What stops the command before any agent runs."""


def _picked(
    selected: Sequence[ParsedEval], agents: Sequence[str] | None
) -> list[tuple[ParsedEval, Eval]]:
    """
    Each selected eval, on only the agents `agents` names. Every name must be an agent of a
    selected eval, and every selected eval must run on one of them.
    """
    if agents is None:
        return [(parsed, parsed.eval) for parsed in selected]
    names = {agent.name for parsed in selected for agent in parsed.eval.agents}
    known = ", ".join(sorted(names))
    if not agents:
        raise _Refused(f"`--agents` names no agents; name one or more of: {known}")
    unknown = sorted(set(agents) - names)
    if unknown:
        listed = ", ".join(f"'{name}'" for name in unknown)
        raise _Refused(
            f"`--agents` names {listed}, which no selected eval runs on; the agents are: {known}"
        )
    picked = []
    for parsed in selected:
        running = [agent for agent in parsed.eval.agents if agent.name in agents]
        if not running:
            raise _Refused(
                f"Eval '{parsed.eval.name}' runs on none of the agents `--agents` names; its"
                f" agents are: {', '.join(agent.name for agent in parsed.eval.agents)}"
            )
        picked.append((parsed, replace(parsed.eval, agents=running)))
    return picked


def _graders(
    evals: Sequence[Eval],
) -> tuple[dict[str, models.Model], classifier.Jev | None]:
    """
    Every judge's model client, by its name, and Jev if any classifier needs it, made before any
    agent runs.
    """
    judges: dict[str, models.Model] = {}
    jev = None
    for eval in evals:
        for case in eval.cases:
            for assertion in case.assertions:
                kind = assertion.kind
                try:
                    if isinstance(kind, LlmJudge) and kind.model not in judges:
                        judges[kind.model] = models.connect(kind.model)
                    elif isinstance(kind, Classifier) and jev is None:
                        jev = classifier.Jev.from_env()
                except (models.ModelError, classifier.ClassifierError) as error:
                    raise _Refused(
                        f"Eval '{eval.name}': case '{case.name}': assertion"
                        f" '{assertion.name}': {error}"
                    ) from error
    return judges, jev
