"""
Wizard agents: one headless Wizard session per trial, over ACP.

Ported from dbt v2's `crates/dbt-eval/src/wizard.rs`.

dbt runs `dbt-wizard acp`, Wizard's Agent Client Protocol server, from the project directory and
talks to it in JSON-RPC on its stdin and stdout. An invocation's trials share one server, each in a
session of its own, at the same time; only agents that set their own `api_base` need another,
since Wizard reads it as it starts. Wizard keeps its own login and providers, so a `dbt/` model
runs on the dbt platform login `dbt-wizard login` saved, which the one server refreshes for every
session. Each trial is one session, with the agent's model, its rendered `instructions` added to
Wizard's own system prompt, a read-only sandbox, and every approval Wizard asks for declined, so
the agent can't change the project or the warehouse, then one prompt with the question. Wizard
answers with a JSON object, `{"answer": ..., "sql": ...}`: the prompt's `outputSchema` holds
OpenAI-style models to it, and other models are asked for it in the instructions.

The session's updates carry the rest, as Wizard's own events (`_meta["dbt.wizard/event"]` and
`_dbt/event`): every tool Wizard called, with its arguments and output, and the session's token
usage. Web searches report no results, so their output is unknown.

`dbtsl eval` installs Wizard when it's missing, and refuses one older than `MIN_VERSION`, the
first whose ACP server it reads.

Where dbtsl differs from dbt v2: messages say `dbtsl eval` where Rust says `dbt eval`; servers
stop as soon as they are retired or replaced and their last trial ends, and `Servers.close` stops
the rest, where Rust does so as it drops them; and `clientInfo` is `dbt-metricflow-sql`.
"""

from __future__ import annotations

from dbt_metricflow_sql.evals_v2.wizard.acp import Servers, Wizard, prompt
from dbt_metricflow_sql.evals_v2.wizard.locate import WizardNotFound
from dbt_metricflow_sql.evals_v2.wizard.transcript import (
    AgentError,
    AgentRun,
    Answered,
    InfraError,
    RunEnd,
    ToolCall,
    Usage,
    parse_answer,
)

__all__ = [
    "AgentError",
    "AgentRun",
    "Answered",
    "InfraError",
    "RunEnd",
    "Servers",
    "ToolCall",
    "Usage",
    "Wizard",
    "WizardNotFound",
    "parse_answer",
    "prompt",
]
