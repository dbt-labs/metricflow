"""Where a `dbt/` model's dbt platform login may go, as dbt v2 decides."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from dbt_metricflow_sql.evals import platform

EVIL = "http://evil.example/v1"


@pytest.mark.parametrize(
    "url",
    [
        "https://ab123.us1.dbt.com/api/ai/inference/openai/v1",
        "https://cloud.getdbt.com/api/ai/inference/openai/v1",
        "https://DBT.com",
        "http://localhost:8080/v1",
        "http://127.0.0.1:8080",
        "http://[::1]:8080",
    ],
)
def test_a_gateway_on_dbt_platform_or_this_machine_gets_the_login(url: str) -> None:
    assert platform.check_base_url({platform.BASE_URL_ENV: url}) is None


@pytest.mark.parametrize(
    "url", [EVIL, "https://evil.example", "http://ab123.us1.dbt.com", "https://notdbt.com", "dbt"]
)
def test_a_gateway_anywhere_else_doesnt(url: str) -> None:
    assert platform.check_base_url({platform.BASE_URL_ENV: url}) == (
        f"DBT_WIZARD_DBT_GATEWAY_BASE_URL is {url}, which isn't https on dbt platform or on this"
        " machine, so dbt won't send your dbt platform login there; unset it, or point it at your"
        " account's gateway"
    )


def test_no_gateway_set_is_dbt_platforms_own() -> None:
    assert platform.check_base_url({}) is None


def test_the_accounts_own_host_gets_it(tmp_path: Path) -> None:
    """The account's host is the environment's, or that of the login Wizard reads."""
    url = "https://ai.acme.example/v1"
    env = {platform.BASE_URL_ENV: url, "DBT_CLOUD_ACCOUNT_HOST": "https://AI.acme.example:443/"}
    assert platform.check_base_url(env) is None

    sessions = tmp_path / ".dbt" / "oauth_sessions.json"
    sessions.parent.mkdir()
    login = {"client_id": platform.OAUTH_CLIENT_ID, "account_host": "ai.acme.example"}
    sessions.write_text(
        json.dumps(
            {
                "version": 1,
                "sessions": [
                    {**login, "account_id": 1, "account_host": "other.example"},
                    {**login, "account_id": 2},
                ],
            }
        )
    )
    home = {"DBT_WIZARD_HOME": str(tmp_path)}
    env = {platform.BASE_URL_ENV: url, "DBT_CLOUD_ACCOUNT_ID": "2", **home}
    assert platform.check_base_url(env) is None
    # Without an account named, the login's first account.
    assert platform.check_base_url({platform.BASE_URL_ENV: url, **home}) == (
        f"DBT_WIZARD_DBT_GATEWAY_BASE_URL is {url}, which isn't https on dbt platform (your account"
        " is at other.example) or on this machine, so dbt won't send your dbt platform login there;"
        " unset it, or point it at your account's gateway"
    )
