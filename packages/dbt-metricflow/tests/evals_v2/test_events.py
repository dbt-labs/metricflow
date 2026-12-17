"""
Reading Wizard's events and redacting what tools read: `wizard.rs`'s tests of the same names,
with the same inputs.

The second test is new: where Python would read the JSON differently from serde.
"""

from __future__ import annotations

from typing import Any

from dbt_metricflow_sql.evals_v2.wizard.redact import redact, redact_json
from dbt_metricflow_sql.evals_v2.wizard.transcript import (
    WIZARD_EVENT,
    ToolCall,
    Transcript,
    parse_answer,
)


def test_answers_are_the_first_json_object_that_has_one() -> None:
    assert parse_answer('{"answer": "42 orders", "sql": "select count(*) from orders;"}') == (
        "42 orders",
        "select count(*) from orders;",
    )
    assert parse_answer('Here you go:\n```json\n{"answer": "42", "sql": null}\n```') == ("42", None)
    assert parse_answer('{"answer": "42", "sql": "  "}') == ("42", None)
    assert parse_answer("There are 42 orders.") == ("There are 42 orders.", None)
    # Braces before the object, and a second object after it.
    assert parse_answer(
        'I didn\'t use {{ ref(\'orders\') }}. {"answer": "42", "sql": "select 42"} '
        '{"answer": "43", "sql": null}'
    ) == ("42", "select 42")


def test_answers_are_read_as_serde_reads_them() -> None:
    # `sql` may be missing, and other keys are ignored.
    assert parse_answer('{"answer": "42", "extra": [1, {"a": 2}]}') == ("42", None)
    # `answer` must be a string, `sql` a string or null, and no `NaN`.
    assert parse_answer('{"answer": 42, "sql": null}') == ('{"answer": 42, "sql": null}', None)
    assert parse_answer('{"answer": "a", "sql": 1}') == ('{"answer": "a", "sql": 1}', None)
    assert parse_answer('{"answer": "a", "sql": NaN}')[1] is None
    assert parse_answer('{"answer": "a", "sql": NaN}')[0] == '{"answer": "a", "sql": NaN}'
    # A repeated field is an error in serde, so the next object is the answer.
    assert parse_answer('{"answer": "a", "answer": "b"} {"answer": "c"}') == ("c", None)


def test_tool_calls_are_read_from_wizards_items() -> None:
    transcript = Transcript(session_id="t1")

    def update(session: str, item: dict[str, Any]) -> dict[str, Any]:
        return {
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session,
                "update": {"sessionUpdate": "tool_call_update"},
                "_meta": {WIZARD_EVENT: {"type": "itemCompleted", "params": {"item": item}}},
            },
        }

    notifications = [
        update(
            "t1",
            {
                "type": "nativeToolCall",
                "tool": "dbt_warehouse",
                "arguments": '{"sql":"select 1"}',
                "result": "1 row",
                "success": True,
            },
        ),
        update(
            "t1",
            {
                "type": "mcpToolCall",
                "server": "docs",
                "tool": "search",
                "arguments": {"q": "revenue"},
                "result": {
                    "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]
                },
            },
        ),
        update("t1", {"type": "commandExecution", "command": "ls", "aggregatedOutput": "models\n"}),
        update("t1", {"type": "webSearch", "query": "net revenue"}),
        update("t1", {"type": "reasoning", "summary": []}),
        # A subagent's session.
        update("t2", {"type": "nativeToolCall", "tool": "dbt_show", "arguments": {}}),
        update("t1", {"type": "agentMessage", "text": '{"answer":"42"}'}),
        {
            "jsonrpc": "2.0",
            "method": "_dbt/event",
            "params": {
                "type": "threadTokenUsageUpdated",
                "params": {
                    "threadId": "t1",
                    "tokenUsage": {
                        "total": {
                            "totalTokens": 1205,
                            "inputTokens": 1000,
                            "cachedInputTokens": 10,
                            "outputTokens": 200,
                            "reasoningOutputTokens": 5,
                        }
                    },
                },
            },
        },
        {
            "jsonrpc": "2.0",
            "method": "_dbt/event",
            "params": {
                "type": "error",
                "params": {"error": {"message": "stream disconnected"}, "willRetry": True},
            },
        },
    ]
    for notification in notifications:
        transcript.read(notification)
    assert transcript.tool_calls == [
        ToolCall("dbt_warehouse", {"sql": "select 1"}, "1 row"),
        ToolCall("docs.search", {"q": "revenue"}, "a\nb"),
        ToolCall("shell", {"command": "ls"}, "models\n"),
        ToolCall("web_search", {"query": "net revenue"}, None),
    ]
    assert transcript.final_message == '{"answer":"42"}'
    assert transcript.usage.total() == 1200
    assert transcript.usage.cached_input_tokens == 10
    # A retried error isn't the run's.
    assert transcript.error is None


def test_credentials_in_tool_calls_are_redacted() -> None:
    profile = (
        "dev:\n  type: snowflake\n  user: elias\n  password: hunter2\n  "
        "private_key_passphrase: 'pass phrase'\n  threads: 4\n"
    )
    assert redact(profile) == (
        "dev:\n  type: snowflake\n  user: elias\n  password: <redacted>\n  "
        "private_key_passphrase: <redacted>\n  threads: 4\n"
    )
    assert redact("OPENAI_API_KEY=sk-123 DBT_CLOUD_TOKEN=abc max_tokens: 500") == (
        "OPENAI_API_KEY=<redacted> DBT_CLOUD_TOKEN=<redacted> max_tokens: 500"
    )
    assert (
        redact("key:\n-----BEGIN RSA PRIVATE KEY-----\nMIIE\n-----END RSA PRIVATE KEY-----\n")
        == "key:\n<redacted>\n"
    )
    arguments = {
        "sql": "select 1",
        "password": "x",
        "auth": {"api_key": 1},
        "env": ["SECRET=y"],
        "total_tokens": 3,
        "token": None,
    }
    assert redact_json(arguments) == {
        "sql": "select 1",
        "password": "<redacted>",
        "auth": {"api_key": "<redacted>"},
        "env": ["SECRET=<redacted>"],
        "total_tokens": 3,
        "token": None,
    }
    # The input is left as it was.
    assert arguments["password"] == "x"
