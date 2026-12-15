"""
How `dbtsl eval` gives its vars to the `dbtsl` commands its agents run, so they render the project
as the evals do: dbt reads no environment variable for `--vars`.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping, Sequence
from typing import Any

import yaml

EVAL_VARS_ENV = "DBTSL_EVAL_VARS"


def encode(dbt_vars: Mapping[str, Any]) -> str:
    """The value of `EVAL_VARS_ENV` for `dbt_vars`: YAML, as dbt reads `--vars`, dates included."""
    return yaml.safe_dump(dict(dbt_vars), default_flow_style=True, width=sys.maxsize).strip()


def with_eval_vars(dbt_args: Sequence[str]) -> list[str]:
    """
    `dbt_args`, options and their values in pairs, with the vars of the `dbtsl eval` whose agent
    runs the command. Its own vars add to them, and win where both name one, as the last of
    several `--vars` would if dbt merged them. Either's vars that aren't a YAML mapping leave the
    args as they are: the eval's are ignored, and the command's own are left to dbt to refuse.
    """
    merged = _mapping(os.environ.get(EVAL_VARS_ENV) or "{}")
    if not merged:
        return list(dbt_args)
    rest: list[str] = []
    for option, value in zip(dbt_args[::2], dbt_args[1::2], strict=True):
        if option != "--vars":
            rest += [option, value]
            continue
        own = _mapping(value)
        if own is None:
            return list(dbt_args)
        merged = {**merged, **own}
    return [*rest, "--vars", encode(merged)]


def _mapping(text: str) -> dict[str, Any] | None:
    """`text` as a YAML mapping, if it is one."""
    try:
        value = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    return value if type(value) is dict else None
