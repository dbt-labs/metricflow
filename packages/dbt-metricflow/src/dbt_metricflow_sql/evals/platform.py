"""dbt platform's AI gateway, as dbt v2 reaches it (dbt v2's `platform.rs`): `dbt/` models.

Agents on `dbt/` models run through Wizard on the dbt platform login it reads, which `dbt login`
and `dbt-wizard login` share; so before Wizard sends that login anywhere, dbt checks where.
"""

from __future__ import annotations

import ipaddress
import json
import urllib.parse
from collections.abc import Mapping
from pathlib import Path

# The litellm-style prefix of models served by the gateway.
PROVIDER = "dbt"
# Overrides the gateway's URL; Wizard reads it.
BASE_URL_ENV = "DBT_WIZARD_DBT_GATEWAY_BASE_URL"
# dbt platform's OAuth client, whose logins are the ones the gateway takes.
OAUTH_CLIENT_ID = "854ad54c885f03bbe6ca7eb1e75593fb"
# Picks the account when the login holds several.
_ACCOUNT_ID_ENV = "DBT_CLOUD_ACCOUNT_ID"
# The host, or URL, of the account a token in `DBT_CLOUD_TOKEN` belongs to.
_ACCOUNT_HOST_ENV = "DBT_CLOUD_ACCOUNT_HOST"
# Wizard's home, under which it reads its login when it's set.
_WIZARD_HOME_ENV = "DBT_WIZARD_HOME"
_PLATFORM_DOMAINS = ("getdbt.com", "dbt.com")


def is_platform_model(model: str) -> bool:
    """Whether `model`, in litellm notation, is served by the gateway."""
    provider, slash, _ = model.partition("/")
    return bool(slash) and provider == PROVIDER


def check_base_url(env: Mapping[str, str]) -> str | None:
    """
    Why the login mustn't go to `BASE_URL_ENV`'s gateway, if it's set and mustn't: it must be https
    on a dbt platform host or the account's own, or on this machine, as for a local proxy. A host
    anywhere else would get the login. The account's host is `DBT_CLOUD_ACCOUNT_HOST`, or that of
    the login Wizard reads: under `DBT_WIZARD_HOME` when it's set, else where `dbt login` saves it.
    """
    base_url = env.get(BASE_URL_ENV)
    if base_url is None:
        return None
    home = env.get(_WIZARD_HOME_ENV)
    sessions = (Path(home) if home else Path.home()) / ".dbt" / "oauth_sessions.json"
    account_host = env.get(_ACCOUNT_HOST_ENV) or _account_host(sessions, env.get(_ACCOUNT_ID_ENV))
    account_host = None if account_host is None else _bare_host(account_host)
    if _is_safe(base_url, account_host):
        return None
    account = "" if account_host is None else f" (your account is at {account_host})"
    return (
        f"{BASE_URL_ENV} is {base_url}, which isn't https on dbt platform{account} or on this"
        " machine, so dbt won't send your dbt platform login there; unset it, or point it at your"
        " account's gateway"
    )


def _is_safe(url: str, account_host: str | None) -> bool:
    try:
        parsed = urllib.parse.urlsplit(url)
        host = parsed.hostname
    except ValueError:
        return False
    if not host:
        return False
    try:
        loopback = host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = False
    on_platform = any(
        host == domain or host.endswith(f".{domain}") for domain in _PLATFORM_DOMAINS
    ) or (account_host is not None and account_host.lower() == host)
    return loopback or (parsed.scheme == "https" and on_platform)


def _account_host(sessions: Path, account_id: str | None) -> str | None:
    """The host of the dbt platform login in `sessions`, of `account_id` if it's given."""
    try:
        cache = json.loads(sessions.read_text())
    except (OSError, ValueError):
        return None
    logins = cache.get("sessions") if type(cache) is dict else None
    for login in logins if type(logins) is list else []:
        if (
            type(login) is dict
            and login.get("client_id") == OAUTH_CLIENT_ID
            and type(login.get("account_host")) is str
            and (account_id is None or str(login.get("account_id")) == account_id)
        ):
            return str(login["account_host"])
    return None


def _bare_host(host: str) -> str:
    """`host` without a scheme, path or port, as hosts are given with or without them."""
    host = host.strip().removeprefix("https://").removeprefix("http://")
    return host.split("/")[0].split(":")[0]
