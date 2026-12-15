"""The models judges call, named in litellm notation (`provider/model`), as dbt v2 calls them.

The name is the contract in schema files, and the providers, keys and endpoints are dbt v2's
(dbt v2's `model.rs`), each read from litellm's environment variables. Anthropic's models run
on Anthropic's SDK; every other provider's speak OpenAI's chat completions API, on OpenAI's SDK at
the provider's endpoint. A `dbt/` model, on the dbt platform login, isn't run yet.

The SDKs are the `evals` extra's, imported only to connect.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from dbt_metricflow_sql.evals.display import first_line, status_line
from dbt_metricflow_sql.evals.duration import format_duration

if TYPE_CHECKING:
    import anthropic
    import openai

# How long one call may take, in seconds, and how many times it's tried: dbt v2's limits.
TIMEOUT = 180.0
_ATTEMPTS = 5
# The most a judge may write: without streaming, as much as the SDKs wait for.
MAX_REPLY_TOKENS = 16000
# What's sent as the key to an endpoint that may not check one, as dbt v2 sends it.
_NO_KEY = "none"
_INSTALL = (
    "`dbtsl eval` needs the plugin's evals extra, on Python 3.10 or later:"
    " pip install 'dbt-metricflow-sql[evals]'"
)


def _as_given(base: str) -> str:
    return base


def _under_v1(base: str) -> str:
    return f"{base.rstrip('/')}/v1"


def _without_v1(base: str) -> str:
    return base.rstrip("/").removesuffix("/v1")


@dataclass(frozen=True)
class _Provider:
    # Its litellm environment variable holding the API key, if it takes one.
    key_env: str | None
    # Where dbt v2 calls it, unless `base_env` is set.
    endpoint: str | None
    # Its litellm environment variable setting the endpoint.
    base_env: str | None = None
    # The endpoint dbt v1 calls, from the one `base_env` sets.
    at_base: Callable[[str], str] = _as_given
    # Whether it runs on Anthropic's SDK, rather than OpenAI's.
    anthropic: bool = False
    # Why dbt v1 doesn't call it, if it doesn't.
    refused: str | None = None


# dbt v2's providers, by litellm prefix, in its order.
_PROVIDERS = {
    "openai": _Provider("OPENAI_API_KEY", "https://api.openai.com/v1/", "OPENAI_API_BASE"),
    "anthropic": _Provider(
        "ANTHROPIC_API_KEY",
        "https://api.anthropic.com",
        "ANTHROPIC_API_BASE",
        # dbt v2 reads the endpoint with the API's version; Anthropic's SDK adds it itself.
        at_base=_without_v1,
        anthropic=True,
    ),
    "gemini": _Provider(
        "GEMINI_API_KEY", "https://generativelanguage.googleapis.com/v1beta/openai/"
    ),
    "groq": _Provider("GROQ_API_KEY", "https://api.groq.com/openai/v1/"),
    "xai": _Provider("XAI_API_KEY", "https://api.x.ai/v1/"),
    "deepseek": _Provider("DEEPSEEK_API_KEY", "https://api.deepseek.com/v1/"),
    "cohere": _Provider("COHERE_API_KEY", "https://api.cohere.ai/compatibility/v1/"),
    "together_ai": _Provider("TOGETHERAI_API_KEY", "https://api.together.xyz/v1/"),
    "fireworks_ai": _Provider("FIREWORKS_AI_API_KEY", "https://api.fireworks.ai/inference/v1/"),
    "openrouter": _Provider("OPENROUTER_API_KEY", "https://openrouter.ai/api/v1/"),
    # dbt v2 calls Ollama's own API at its root; dbt v1, its OpenAI-compatible one under it.
    "ollama": _Provider(None, "http://localhost:11434/v1/", "OLLAMA_API_BASE", at_base=_under_v1),
    # A proxy is wherever it's set to be.
    "litellm_proxy": _Provider("LITELLM_PROXY_API_KEY", None, "LITELLM_PROXY_API_BASE"),
    "dbt": _Provider(
        None, None, refused="dbt v1 doesn't run dbt/ judges yet; use another provider's model"
    ),
}
# litellm prefixes dbt v2 knows but doesn't call, with its advice.
_UNSUPPORTED = {
    "vertex_ai": "Vertex AI isn't supported yet; use gemini/ with GEMINI_API_KEY, or route"
    " through a LiteLLM proxy with litellm_proxy/",
    "bedrock": "Bedrock isn't supported yet; route through a LiteLLM proxy with litellm_proxy/",
    "azure": "Azure OpenAI isn't supported yet; route through a LiteLLM proxy with litellm_proxy/",
}


class ModelError(Exception):
    """A model that can't be called, or a call that failed, naming the model."""


class Model(Protocol):
    def ask(self, system: str, text: str, schema_name: str, schema: dict[str, Any]) -> str:
        """
        The model's reply to `text`, under `system`, as JSON in `schema`. Raises `ModelError` if
        the call fails.
        """
        ...


def connect(name: str) -> Model:
    """
    The model `name` names, on its provider's endpoint with its key from the environment. Raises
    `ModelError` if dbt v1 doesn't call its provider, or it has no key.
    """
    prefix, _, model = name.partition("/")
    provider = _PROVIDERS.get(prefix)
    if provider is None:
        if prefix in _UNSUPPORTED:
            raise ModelError(f"model '{name}': {_UNSUPPORTED[prefix]}")
        raise ModelError(
            f"model '{name}' has unknown provider '{prefix}'; supported providers:"
            f" {', '.join(_PROVIDERS)}"
        )
    if provider.refused is not None:
        raise ModelError(f"model '{name}': {provider.refused}")
    base = _env(provider.base_env)
    endpoint = provider.at_base(base) if base is not None else provider.endpoint
    if endpoint is None:
        raise ModelError(f"model '{name}' needs the proxy URL: set api_base or {provider.base_env}")
    key = _env(provider.key_env)
    if provider.anthropic:
        return _anthropic(name, model, endpoint, key, own_endpoint=base is not None)
    # An endpoint of the user's own, a proxy's or a fake's, may not check a key.
    if key is None and base is None and provider.key_env is not None:
        raise ModelError(f"model '{name}' needs {provider.key_env} to be set in the environment")
    try:
        import openai  # noqa: PLC0415 - an optional extra
    except ImportError as error:
        raise ModelError(_INSTALL) from error
    client = openai.OpenAI(
        api_key=key or _NO_KEY,
        base_url=endpoint,
        timeout=TIMEOUT,
        max_retries=_ATTEMPTS - 1,
    )
    return OpenAIModel(name, model, client, _none_of_openais(key))


def _none_of_openais(key: str | None) -> dict[str, str | openai.Omit]:
    """
    Headers that leave out the settings OpenAI's SDK reads from the environment, none of which
    dbt v2 reads: its organization, project and custom headers, which would go wherever it's
    pointed. Sent with each request, which is where the SDK takes `Omit` to drop a header.
    """
    import openai  # noqa: PLC0415 - an optional extra

    custom = os.environ.get("OPENAI_CUSTOM_HEADERS", "")
    # Parsed as the SDK parses them, so that each is dropped.
    names = [line.partition(":")[0].strip() for line in custom.splitlines() if ":" in line]
    headers: dict[str, str | openai.Omit] = dict.fromkeys(
        [*names, "OpenAI-Organization", "OpenAI-Project"], openai.omit
    )
    # Explicit, since the SDK leaves out a custom Authorization header only if one is given.
    headers["Authorization"] = f"Bearer {key or _NO_KEY}"
    return headers


def _anthropic(
    name: str, model: str, endpoint: str, key: str | None, *, own_endpoint: bool
) -> AnthropicModel:
    try:
        import anthropic  # noqa: PLC0415 - an optional extra
    except ImportError as error:
        raise ModelError(_INSTALL) from error
    client = anthropic.Anthropic(
        # Without one, the SDK finds a key or token itself, or an `ant auth login` sign-in. An
        # endpoint of the user's own may not check one.
        api_key=key or (_NO_KEY if own_endpoint else None),
        base_url=endpoint,
        timeout=TIMEOUT,
        max_retries=_ATTEMPTS - 1,
    )
    if client.api_key is None and client.auth_token is None and client.credentials is None:
        raise ModelError(
            f"model '{name}' needs ANTHROPIC_API_KEY to be set in the environment, or an"
            " `ant auth login` sign-in"
        )
    return AnthropicModel(name, model, client)


def _env(name: str | None) -> str | None:
    return (os.environ.get(name) or None) if name else None


@dataclass(frozen=True)
class AnthropicModel:
    name: str
    model: str
    client: anthropic.Anthropic

    def ask(self, system: str, text: str, schema_name: str, schema: dict[str, Any]) -> str:
        import anthropic  # noqa: PLC0415 - an optional extra

        try:
            response = self.client.messages.create(
                model=self.model,
                max_tokens=MAX_REPLY_TOKENS,
                system=system,
                messages=[{"role": "user", "content": text}],
                # No temperature: Anthropic's SDK 2.x `messages.create` takes none.
                output_config={"format": {"type": "json_schema", "schema": schema}},
            )
        except anthropic.APITimeoutError as error:
            raise _stalled(self.name) from error
        except anthropic.APIStatusError as error:
            raise _refused(self.name, error.status_code, error.response.text) from error
        except anthropic.APIError as error:
            raise ModelError(f"{self.name}: {first_line(str(error))}") from error
        return "".join(
            block.text for block in response.content if isinstance(block, anthropic.types.TextBlock)
        )


@dataclass(frozen=True)
class OpenAIModel:
    name: str
    model: str
    client: openai.OpenAI
    headers: Mapping[str, str | openai.Omit]

    def ask(self, system: str, text: str, schema_name: str, schema: dict[str, Any]) -> str:
        """
        Asked as steadily as the model can be, as dbt v2 asks, but some models, e.g. OpenAI's
        gpt-5, take only their default temperature: they're asked again without one.
        """
        import openai  # noqa: PLC0415 - an optional extra

        def create(temperature: float | openai.Omit) -> str:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {"role": "system", "content": system},
                    {"role": "user", "content": text},
                ],
                temperature=temperature,
                extra_headers=self.headers,
                response_format={
                    "type": "json_schema",
                    "json_schema": {"name": schema_name, "schema": schema, "strict": True},
                },
            )
            return response.choices[0].message.content or ""

        try:
            try:
                return create(0)
            except openai.APIStatusError as error:
                if "temperature" not in error.response.text:
                    raise
            return create(openai.omit)
        except openai.APITimeoutError as error:
            raise _stalled(self.name) from error
        except openai.APIStatusError as error:
            raise _refused(self.name, error.status_code, error.response.text) from error
        except openai.APIError as error:
            raise ModelError(f"{self.name}: {first_line(str(error))}") from error


def _stalled(name: str) -> ModelError:
    return ModelError(f"{name}: no reply within {format_duration(TIMEOUT)}")


def _refused(name: str, status: int, body: str) -> ModelError:
    """
    The provider's own message, where OpenAI's and Anthropic's errors put it, else the status it
    answered with, as a proxy that refuses a request answers.
    """
    try:
        value = json.loads(body)
    except ValueError:
        value = None
    error = value.get("error") if isinstance(value, dict) else None
    found = (
        error.get("message") if isinstance(error, dict) else None,
        value.get("message") if isinstance(value, dict) else None,
    )
    message = next(
        (each for each in found if isinstance(each, str)),
        f"the request got {status_line(status)}",
    )
    return ModelError(f"{name}: {message}")
