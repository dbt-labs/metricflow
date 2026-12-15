"""`--select` and `--exclude`, as dbt v2's `dbt eval` reads them: dbt's node selection.

Each value is selectors separated by spaces, any of which selects, and a selector is parts joined
by commas, all of which must match. A part is dbt's: graph operators (`@`, `+`, `2+`, `+1`), a method
(`tag:`, `path:`, `config.meta.owner:`, ...) and a value, with glob wildcards. An eval is a node that
depends on what it references, but dbt v2 selects it only directly: graph operators add what an eval
depends on, or what depends on it, and neither is ever an eval. So `+revenue` selects the eval
`revenue`, and `orders+` none. Methods that select by what an eval doesn't have, e.g. `source:`,
match no eval.
"""

from __future__ import annotations

import functools
import os
import posixpath
import re
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import PurePosixPath
from typing import Any

from dbt_metricflow_sql.evals.parse import ParsedEval

# dbt v2's grammar for one part, which its errors depend on.
_PART = re.compile(
    r"""
    (?P<childrens_parents>@)?
    (?P<parents>(?P<parents_depth>\d*)\+)?
    (?:(?P<method>[\w.]+):)?
    (?P<value>.*?)
    (?P<children>\+(?P<children_depth>\d*))?
    """,
    re.VERBOSE,
)
# dbt v2's methods.
_METHODS = frozenset(
    {
        "access",
        "column",
        "config",
        "exposure",
        "file",
        "fqn",
        "function",
        "group",
        "metric",
        "package",
        "path",
        "resource_type",
        "result",
        "saved_query",
        "selector",
        "semantic_model",
        "source",
        "source_status",
        "state",
        "tag",
        "test_name",
        "test_type",
        "unit_test",
        "version",
    }
)
# An eval's types, as `resource_type:` names them: its own kind, and dbt v2's for injected nodes.
_RESOURCE_TYPES = frozenset({"eval", "experimental"})
_WILDCARDS = frozenset("*?[]")
# What dbt v2 selects without `--select`: every eval.
_EVERY_EVAL = "resource_type:eval"


class SelectorError(ValueError):
    """A selector dbt v2 wouldn't read, with its message."""


@dataclass(frozen=True)
class _Part:
    method: str
    args: tuple[str, ...]
    value: str
    # Graph operators, which select no eval but are shown as written: a depth's digits, "" for
    # every generation, or None without the operator.
    childrens_parents: bool = False
    parents: str | None = None
    children: str | None = None

    def __str__(self) -> str:
        return "".join(
            (
                "@" if self.childrens_parents else "",
                "" if self.parents is None else f"{_depth(self.parents)}+",
                ".".join((self.method, *self.args)),
                ":",
                self.value,
                "" if self.children is None else f"+{_depth(self.children)}",
            )
        )


@dataclass(frozen=True)
class Selection:
    """What `--select` and `--exclude` select: selectors any of which selects, each of them parts."""

    include: list[list[_Part]]
    exclude: list[list[_Part]]
    warnings: list[str]

    @classmethod
    def parse(cls, select: Sequence[str] | None, exclude: Sequence[str] | None) -> Selection:
        """
        Every eval without `select`. Raises `SelectorError` for the first selector dbt v2 refuses,
        reading every value before refusing `state:`, which v2 refuses only as it selects.
        """
        include = _expression(select or [_EVERY_EVAL])
        excluded = _expression(exclude) if exclude else []
        methods = {part.method for selector in include + excluded for part in selector}
        if "state" in methods:
            raise SelectorError("Got a state selector method, but no comparison manifest")
        if "selector" in methods:
            raise SelectorError(
                "`dbtsl eval` doesn't read selectors.yml's selectors yet; select its evals with"
                " `--select` and `--exclude`"
            )
        warnings = []
        if "column" in methods:
            warnings.append(
                "Column selectors are unsupported at runtime; use node-level selection instead."
            )
        return cls(include, excluded, warnings)

    def of(self, evals: Sequence[ParsedEval], project: str) -> list[ParsedEval]:
        """The enabled evals selected and not excluded, of root project `project`."""
        return [
            parsed
            for parsed in evals
            if parsed.enabled
            and _any(parsed, self.include, project)
            and not _any(parsed, self.exclude, project)
        ]

    def __str__(self) -> str:
        """As dbt v2 shows the selection, e.g. `fqn:revenue tag:finance`."""
        return " ".join(",".join(str(part) for part in parts) for parts in self.include)


def _expression(values: Sequence[str]) -> list[list[_Part]]:
    """
    Each selector of `values`, as its parts. dbt v2 splits values on spaces, and reads one of only
    delimiters, e.g. `,,`, as the fqn no eval has, so it selects nothing rather than everything.
    """
    tokens = [token for value in values for token in value.split(" ")]
    selectors = []
    for token in tokens:
        texts = [text.strip() for text in token.split(",")]
        parts = [_part(text) for text in texts if text]
        if parts:
            selectors.append(parts)
    return selectors or [[_Part("fqn", (), " ".join(tokens))]]


def _part(raw: str) -> _Part:
    """As dbt v2 reads a part, and refuses it."""
    match = _PART.fullmatch(raw)
    if match is None or not match["value"]:
        raise SelectorError(f"Invalid selector spec: `{raw}`")
    value = match["value"]
    if match["method"]:
        head, *args = match["method"].split(".")
        method = head.lower()
        if method not in _METHODS:
            raise SelectorError(f"Invalid node selector method: `{head}`")
    else:
        method, args = _default_method(value), []
    part = _Part(
        method,
        tuple(args),
        value,
        match["childrens_parents"] is not None,
        None if match["parents"] is None else match["parents_depth"],
        None if match["children"] is None else match["children_depth"],
    )
    if part.childrens_parents and part.children is not None:
        raise SelectorError(f'Invalid selector `{raw}` - "@" and trailing "+" are incompatible')
    if method == "column":
        _, dot, column = value.rpartition(".")
        if not dot or not column:
            raise SelectorError(f"Invalid selector spec: `{raw}`")
    if part.parents is None and part.children is None and "+" in value:
        raise SelectorError(f"Invalid model specifier near: {raw}")
    return part


def _default_method(value: str) -> str:
    """As dbt picks a selector's method when it names none."""
    if "/" in value or os.sep in value:
        return "path"
    if value.lower().endswith((".sql", ".py", ".csv")):
        return "file"
    return "fqn"


def _depth(digits: str) -> str:
    """A depth as dbt v2 shows it: not when it's every generation, or none."""
    return digits if digits and int(digits) > 0 else ""


def _any(parsed: ParsedEval, selectors: Sequence[Sequence[_Part]], project: str) -> bool:
    return any(all(_matches(parsed, part, project) for part in parts) for parts in selectors)


def _matches(parsed: ParsedEval, part: _Part, project: str) -> bool:
    value = part.value
    if part.method == "column":
        # A column selects its node.
        return _matches(
            parsed, replace(part, method="fqn", value=value.rpartition(".")[0]), project
        )
    if part.method == "fqn":
        return (
            _fnmatch(value, parsed.eval.name)
            or _fnmatch(value, parsed.unique_id)
            or _in_fqn(parsed.fqn, value)
            or _in_fqn(parsed.fqn[1:], value)
        )
    if part.method == "tag":
        return any(_fnmatch(value, tag) for tag in parsed.tags)
    if part.method == "resource_type":
        return value in _RESOURCE_TYPES
    if part.method == "package":
        return _fnmatch(project if value == "this" else value, parsed.package)
    if part.method == "path":
        return _in_path(_posix(parsed.path), value)
    if part.method == "file":
        name = PurePosixPath(_posix(parsed.path)).name
        return _fnmatch(value, name) or _fnmatch(value, name.rsplit(".", 1)[0])
    if part.method == "config":
        config = {"enabled": parsed.enabled, "tags": parsed.tags, "meta": parsed.meta}
        return _in_config(value, part.args, config)
    return False


def _in_fqn(fqn: Sequence[str], selector: str) -> bool:
    """dbt's match of a selector against a node's fqn: by its leaf, or segment by segment."""
    if not fqn:
        return False
    if "." not in selector and _WILDCARDS & set(selector):
        return _fnmatch(selector, fqn[-1])
    if fqn[-1] == selector:
        return True
    flat = [part for segment in fqn for part in segment.split(".")]
    wanted = selector.split(".")
    if len(flat) < len(wanted):
        return False
    for index, part in enumerate(wanted):
        if _WILDCARDS & set(part):
            return _fnmatch(".".join(wanted[index:]), ".".join(flat[index:]))
        if flat[index] != part:
            return False
    return True


def _in_path(path: str, selector: str) -> bool:
    """Whether the eval's file is `selector`, or in it, or matches it with wildcards."""
    pattern = posixpath.normpath(_posix(selector))
    file = PurePosixPath(path)
    if _WILDCARDS & set(pattern):
        return any(_fnmatch(pattern, str(each)) for each in (file, *file.parents[:-1]))
    # `.` is no file's folder: dbt v2 compares relative paths by their components.
    wanted = PurePosixPath(pattern).parts
    return bool(wanted) and file.parts[: len(wanted)] == wanted


def _in_config(pattern: str, args: Sequence[str], config: Any) -> bool:
    """
    dbt v2's `config.a.b:value`, or `config:a:value` without arguments. The value is the one at
    the end of the whole path, as dbt-core reads it: dbt v2 compares the first it finds, so
    `config.meta.owner.name:alice` selects an eval whose owner is `alice`.
    """
    if not args:
        key, colon, value = pattern.partition(":")
        if colon:
            return _in_config(value, [key], config)
        return False
    for key in args:
        if not isinstance(config, dict) or key not in config:
            return False
        config = config[key]
    if isinstance(config, bool):
        return pattern.lower() == str(config).lower()
    if isinstance(config, str):
        return _fnmatch(pattern, config)
    if isinstance(config, (int, float)):
        return pattern == str(config)
    if isinstance(config, list):
        return any(_fnmatch(pattern, each) for each in config if isinstance(each, str))
    return False


def _fnmatch(pattern: str, text: str) -> bool:
    """As dbt v2 matches: exactly without wildcards, else as a glob, and never a glob it can't read."""
    if not _WILDCARDS & set(pattern):
        return pattern == text
    glob = _glob(pattern)
    return glob is not None and glob.fullmatch(text) is not None


@functools.cache
def _glob(pattern: str) -> re.Pattern[str] | None:
    """
    `pattern` as Rust's `glob` crate reads it, which dbt v2 matches with: `*` and `?` match `/`
    too, `**` is only a whole path segment, matching any number of them, and a `[` needs its `]`.
    None for a pattern it can't read.
    """
    regex = []
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if char == "*":
            end = index
            while end < len(pattern) and pattern[end] == "*":
                end += 1
            if end - index > 2:
                return None
            if end - index == 2:
                if pattern[index - 1 : index] not in ("", "/") or pattern[end : end + 1] not in (
                    "",
                    "/",
                ):
                    return None
                # `**/` takes its `/` with it: within a pattern, any folders; at its end, anything.
                end += pattern[end : end + 1] == "/"
                regex.append("(?:.*/)?" if end < len(pattern) and pattern[end - 1] == "/" else ".*")
            else:
                regex.append(".*")
            index = end
        elif char == "?":
            regex.append(".")
            index += 1
        elif char == "[":
            start = index + 1
            negated = pattern[start : start + 1] == "!"
            start += negated
            # Its first character is in it, even `]`.
            end = pattern.find("]", start + 1)
            if end == -1:
                return None
            members = _members(pattern[start:end])
            if members:
                regex.append(f"[{'^' if negated else ''}{members}]")
            else:
                # Only reversed ranges, which hold nothing.
                regex.append("." if negated else "(?!)")
            index = end + 1
        else:
            regex.append(re.escape(char))
            index += 1
    return re.compile("".join(regex), re.DOTALL)


def _members(text: str) -> str:
    """A glob class's characters and ranges, as a regex class's; a reversed range holds none."""
    members = []
    index = 0
    while index < len(text):
        if index + 2 < len(text) and text[index + 1] == "-":
            low, high = text[index], text[index + 2]
            if low <= high:
                members.append(f"{re.escape(low)}-{re.escape(high)}")
            index += 3
        else:
            members.append(re.escape(text[index]))
            index += 1
    return "".join(members)


def _posix(path: str) -> str:
    return path.replace(os.sep, "/")
