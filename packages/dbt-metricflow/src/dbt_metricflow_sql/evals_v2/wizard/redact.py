"""
Credentials out of what a tool read or wrote, before it is stored.

Ported from `wizard.rs`'s `redact` and `redact_json`, with its regexes. What a tool read may hold
credentials, such as a profile's password: they go no further than here.
"""

from __future__ import annotations

import re
from typing import Any

from dbt_metricflow_sql.evals_v2._rust import WHITESPACE

# What a redacted value becomes.
REDACTED = "<redacted>"

# Rust's `\s`, which is `WHITESPACE`: Python's also counts `\x1c` to `\x1f`.
_SPACE = re.escape(WHITESPACE)

# A name that holds a secret: a password, passphrase, secret, private key, API or access key, or
# token (but not a count of tokens).
SECRET_NAME = r"[\w.-]*?(?:password|passphrase|secret|private_?key|api_?key|access_?key|token)"

# `name: value` or `name = value` where the name holds a secret, as YAML, TOML, JSON or an
# environment shows it.
SECRET_SETTING = re.compile(
    rf"""\b({SECRET_NAME})\b([{_SPACE}]*["']?[{_SPACE}]*[:=][{_SPACE}]*)"""
    rf"""("[^"\n]*"|'[^'\n]*'|[^{_SPACE},;}}\n]+)""",
    re.IGNORECASE,
)

# A JSON key that holds a secret.
SECRET_KEY = re.compile(SECRET_NAME, re.IGNORECASE)

# A PEM private key.
PRIVATE_KEY = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.DOTALL
)


def redact(text: str) -> str:
    """`text` with the values of settings that hold secrets, and private keys, redacted."""
    text = PRIVATE_KEY.sub(REDACTED, text)
    return SECRET_SETTING.sub(lambda match: match.group(1) + match.group(2) + REDACTED, text)


def redact_json(value: Any) -> Any:
    """
    `redact` for JSON: a key that holds a secret has its value redacted, and every string is.

    Returns a new value; `value` is left as it is.
    """
    if isinstance(value, dict):
        return {
            key: (
                REDACTED
                if SECRET_KEY.fullmatch(key) and value_ is not None
                else redact_json(value_)
            )
            for key, value_ in value.items()
        }
    if isinstance(value, list):
        return [redact_json(item) for item in value]
    if isinstance(value, str):
        return redact(value)
    return value
