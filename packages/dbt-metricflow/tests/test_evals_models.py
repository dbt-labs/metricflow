"""Judges' model calls, on Anthropic's and OpenAI's APIs, against stand-in servers."""

from __future__ import annotations

import socket
from pathlib import Path
from typing import Any

import pytest

from dbt_metricflow_sql.evals import models
from tests.utils import stand_in

SCHEMA = {"type": "object", "properties": {"ok": {"type": "boolean"}}, "required": ["ok"]}


def _anthropic(content: list[dict[str, Any]], stop_reason: str, **usage: int) -> dict[str, Any]:
    return {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "claude-sonnet-5",
        "content": content,
        "stop_reason": stop_reason,
        "stop_sequence": None,
        "usage": {"input_tokens": 0, "output_tokens": 0, **usage},
    }


def test_anthropic_judges_ask_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """A judge sends one message under its system prompt, without thinking, and reads its text."""
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test")
    text = [{"type": "text", "text": '{"verdict": '}, {"type": "text", "text": '"pass"}'}]
    with stand_in([_anthropic(text, "end_turn")]) as (url, requests):
        # As dbt v2 reads it, with the API's version.
        monkeypatch.setenv("ANTHROPIC_API_BASE", f"{url}/v1")
        reply = models.connect("anthropic/claude-sonnet-5").ask(
            "Grade it.", "The trial.", "answer", SCHEMA
        )
    assert reply == '{"verdict": "pass"}'
    (request,) = requests
    assert request["path"] == "/v1/messages"
    sent = request["body"]
    assert sent["model"] == "claude-sonnet-5"
    assert sent["system"] == "Grade it."
    assert sent["messages"] == [{"role": "user", "content": "The trial."}]
    # As dbt v2 asks, for a reply in the caller's schema, with no temperature, which Anthropic's
    # API refuses.
    assert "temperature" not in sent
    assert sent["output_config"] == {"format": {"type": "json_schema", "schema": SCHEMA}}


def test_failed_calls_say_why_as_dbt_v2_does(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    The provider's own message, else the status it answered with, else the failure's first line,
    after the model's name.
    """
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    refusals: list[tuple[int, dict[str, Any]]] = [
        (400, {"error": {"message": "model not found"}}),
        (404, {"message": "no such route"}),
        (406, {"detail": [1]}),
    ]
    with stand_in(refusals) as (url, _):
        monkeypatch.setenv("OPENAI_API_BASE", url)
        judge = models.connect("openai/gpt-5-mini")
        for why in ("model not found", "no such route", "the request got 406 Not Acceptable"):
            with pytest.raises(models.ModelError) as failed:
                judge.ask("s", "q", "answer", SCHEMA)
            assert str(failed.value) == f"openai/gpt-5-mini: {why}"

    monkeypatch.setenv("ANTHROPIC_API_KEY", "test")
    monkeypatch.setenv("ANTHROPIC_API_BASE", "http://127.0.0.1:9/v1")
    monkeypatch.setattr(models, "_ATTEMPTS", 1)
    with pytest.raises(models.ModelError, match=r"^anthropic/claude-sonnet-5: Connection"):
        models.connect("anthropic/claude-sonnet-5").ask("s", "q", "answer", SCHEMA)


def test_a_call_that_stalls_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    monkeypatch.setattr(models, "_ATTEMPTS", 1)
    monkeypatch.setattr(models, "TIMEOUT", 0.2)
    with socket.create_server(("127.0.0.1", 0)) as silent:
        monkeypatch.setenv("OPENAI_API_BASE", f"http://127.0.0.1:{silent.getsockname()[1]}")
        with pytest.raises(models.ModelError) as failed:
            models.connect("openai/gpt-5-mini").ask("s", "q", "answer", SCHEMA)
    assert str(failed.value) == "openai/gpt-5-mini: no reply within 200ms"


def _openai(message: dict[str, Any], finish_reason: str, **usage: Any) -> dict[str, Any]:
    return {
        "id": "chatcmpl-1",
        "object": "chat.completion",
        "created": 0,
        "model": "gpt-5-mini",
        "choices": [{"index": 0, "message": message, "finish_reason": finish_reason}],
        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, **usage},
    }


def test_openai_judges_ask_once(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    with stand_in([_openai({"role": "assistant", "content": "done"}, "stop")]) as (url, requests):
        monkeypatch.setenv("OPENAI_API_BASE", url)
        assert (
            models.connect("openai/gpt-5-mini").ask("Grade it.", "The trial.", "answer", SCHEMA)
            == "done"
        )
    (request,) = requests
    assert request["path"] == "/chat/completions"
    assert request["body"]["model"] == "gpt-5-mini"
    assert request["body"]["messages"] == [
        {"role": "system", "content": "Grade it."},
        {"role": "user", "content": "The trial."},
    ]
    assert request["body"]["temperature"] == 0
    assert request["body"]["response_format"] == {
        "type": "json_schema",
        "json_schema": {"name": "answer", "schema": SCHEMA, "strict": True},
    }


def test_a_model_that_takes_no_temperature_is_asked_without_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Some models, e.g. OpenAI's gpt-5, take only their default temperature."""
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    refused = (
        400,
        {
            "error": {
                "message": "Unsupported value: 'temperature' does not support 0 with this model."
            }
        },
    )
    reply = _openai({"role": "assistant", "content": "done"}, "stop")
    with stand_in([refused, reply]) as (url, requests):
        monkeypatch.setenv("OPENAI_API_BASE", url)
        assert (
            models.connect("openai/gpt-5").ask("Grade it.", "The trial.", "answer", SCHEMA)
            == "done"
        )
    assert [request["body"].get("temperature") for request in requests] == [0, None]


@pytest.mark.parametrize(
    ("model", "key", "endpoint"),
    [
        ("openai/gpt-5-mini", "OPENAI_API_KEY", "https://api.openai.com/v1/"),
        (
            "gemini/gemini-3-pro",
            "GEMINI_API_KEY",
            "https://generativelanguage.googleapis.com/v1beta/openai/",
        ),
        ("groq/llama-4", "GROQ_API_KEY", "https://api.groq.com/openai/v1/"),
        ("xai/grok-5", "XAI_API_KEY", "https://api.x.ai/v1/"),
        ("deepseek/deepseek-chat", "DEEPSEEK_API_KEY", "https://api.deepseek.com/v1/"),
        ("cohere/command-a", "COHERE_API_KEY", "https://api.cohere.ai/compatibility/v1/"),
        ("together_ai/meta/llama-4", "TOGETHERAI_API_KEY", "https://api.together.xyz/v1/"),
        ("fireworks_ai/llama-4", "FIREWORKS_AI_API_KEY", "https://api.fireworks.ai/inference/v1/"),
        (
            "openrouter/anthropic/claude-sonnet-5",
            "OPENROUTER_API_KEY",
            "https://openrouter.ai/api/v1/",
        ),
    ],
)
def test_providers_are_dbt_v2s(
    model: str, key: str, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Each of dbt v2's providers is called at its endpoint, on its litellm key, and not where the
    SDK's own settings, which dbt v2 doesn't read, point.
    """
    monkeypatch.delenv(key, raising=False)
    monkeypatch.delenv("OPENAI_API_BASE", raising=False)
    with pytest.raises(models.ModelError, match=f"model '{model}' needs {key} to be set"):
        models.connect(model)
    monkeypatch.setenv(key, "test")
    monkeypatch.setenv("OPENAI_BASE_URL", "http://elsewhere/v1")
    judge = models.connect(model)
    assert isinstance(judge, models.OpenAIModel)
    assert (str(judge.client.base_url), judge.client.api_key) == (endpoint, "test")
    assert judge.model == model.partition("/")[2]


def test_anthropic_is_called_where_dbt_v2_calls_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test")
    monkeypatch.delenv("ANTHROPIC_API_BASE", raising=False)
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://elsewhere")
    judge = models.connect("anthropic/claude-sonnet-5")
    assert isinstance(judge, models.AnthropicModel)
    assert str(judge.client.base_url) == "https://api.anthropic.com"


def test_local_endpoints_need_no_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """An endpoint of the user's own, as a proxy or Ollama is, may not check a key."""
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("LITELLM_PROXY_API_KEY", raising=False)
    monkeypatch.delenv("LITELLM_PROXY_API_BASE", raising=False)
    with pytest.raises(
        models.ModelError, match="needs the proxy URL: set api_base or LITELLM_PROXY_API_BASE"
    ):
        models.connect("litellm_proxy/judge")
    reply = _openai({"role": "assistant", "content": "ok"}, "stop")
    with stand_in([reply, reply, reply]) as (url, requests):
        monkeypatch.setenv("OPENAI_API_BASE", url)
        monkeypatch.setenv("LITELLM_PROXY_API_BASE", url)
        # Ollama's root, as dbt v2 reads it: dbt v1 calls its OpenAI-compatible API under it.
        monkeypatch.setenv("OLLAMA_API_BASE", url)
        for model in ("openai/gpt-5-mini", "litellm_proxy/judge", "ollama/llama4"):
            assert models.connect(model).ask("s", "q", "answer", SCHEMA) == "ok"
    assert [request["path"] for request in requests] == [
        "/chat/completions",
        "/chat/completions",
        "/v1/chat/completions",
    ]
    assert [request["body"]["model"] for request in requests] == ["gpt-5-mini", "judge", "llama4"]
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_AUTH_TOKEN", raising=False)
    with stand_in([_anthropic([{"type": "text", "text": "ok"}], "end_turn")]) as (url, requests):
        monkeypatch.setenv("ANTHROPIC_API_BASE", f"{url}/v1")
        assert models.connect("anthropic/claude-sonnet-5").ask("s", "q", "answer", SCHEMA) == "ok"


def test_other_providers_get_none_of_openais_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """OpenAI's SDK reads its own settings from the environment, which are OpenAI's alone."""
    monkeypatch.setenv("OPENAI_API_KEY", "openai-secret")
    monkeypatch.setenv("OPENAI_ORG_ID", "org-1")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj-1")
    monkeypatch.setenv(
        "OPENAI_CUSTOM_HEADERS", "Authorization: Bearer openai-secret\nX-Gateway-Key: openai-secret"
    )
    monkeypatch.setenv("LITELLM_PROXY_API_KEY", "proxy-key")
    reply = _openai({"role": "assistant", "content": "ok"}, "stop")
    with stand_in([reply, reply]) as (url, requests):
        monkeypatch.setenv("OPENAI_BASE_URL", url)
        monkeypatch.setenv("LITELLM_PROXY_API_BASE", url)
        monkeypatch.setenv("OLLAMA_API_BASE", url)
        for model in ("litellm_proxy/judge", "ollama/llama4"):
            assert models.connect(model).ask("s", "q", "answer", SCHEMA) == "ok"
    proxy, ollama = (request["headers"] for request in requests)
    assert (proxy["Authorization"], ollama["Authorization"]) == ("Bearer proxy-key", "Bearer none")
    for headers in (proxy, ollama):
        assert "openai-secret" not in str(headers)
        assert "OpenAI-Organization" not in headers
        assert "OpenAI-Project" not in headers


def test_unsupported_providers_and_missing_keys(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A judge without credentials can't connect, so the command stops before any agent runs."""
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_BASE", raising=False)
    with pytest.raises(models.ModelError, match="needs OPENAI_API_KEY to be set"):
        models.connect("openai/gpt-5-mini")
    # Nor any `ant auth login` profile, which Anthropic's SDK finds under the home directory.
    for name in (
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_PROFILE",
        "ANTHROPIC_API_BASE",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / ".config"))
    with pytest.raises(models.ModelError, match="needs ANTHROPIC_API_KEY to be set"):
        models.connect("anthropic/claude-sonnet-5")
    with pytest.raises(
        models.ModelError, match="has unknown provider 'gemni'; supported providers: openai,"
    ):
        models.connect("gemni/gemini-3-pro")
    with pytest.raises(
        models.ModelError, match="Bedrock isn't supported yet; route through a LiteLLM"
    ):
        models.connect("bedrock/claude")
    with pytest.raises(models.ModelError, match="dbt v1 doesn't run dbt/ judges yet"):
        models.connect("dbt/gpt-5.5")
