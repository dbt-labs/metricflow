"""A schema file's agents and evals, read from its YAML as dbt v2 (Fusion) reads a properties file.

dbt v2 reads YAML with `dbt-yaml`, serde_yaml 0.9 with YAML 1.1's `_` in numbers, whose plain
scalars resolve much as YAML 1.2's core schema has them: `yes`, `on`, `010`, `1:30` and `2024-01-01`
are text, and `1e3` is a number. dbt v1 reads YAML 1.1, so a file with agents or evals is read again,
and only its agents and evals are read from it.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

import yaml

from dbt_metricflow_sql.evals.rust import FLOAT, unexpected

if TYPE_CHECKING:
    from yaml import SafeLoader as _SafeLoader
else:
    try:
        from yaml import CSafeLoader as _SafeLoader
    except ImportError:  # PyYAML built without libyaml
        from yaml import SafeLoader as _SafeLoader


class NotRead(ValueError):
    """A problem that stops dbt v2 reading any of a file's entries."""


def entries(path: str, keys: tuple[str, ...]) -> dict[str, list[dict[Any, Any]]]:
    """
    The entries under each of `keys` in the YAML file at `path`, as dbt v2 reads them: a list of
    mappings, which a null is none of.
    """
    with open(path, encoding="utf-8") as file:
        document = yaml.load(file, Loader=_Loader)
    read: dict[str, list[dict[Any, Any]]] = {}
    for key, value in document.items():
        if key not in keys or value is None:
            continue
        if type(value) is not list:
            raise NotRead(
                f"YAML error: {key}: invalid type: {unexpected(value)}, expected a sequence"
            )
        for item in value:
            if type(item) is not dict:
                raise NotRead(_not_an_entry(key, item))
        read[key] = value
    return read


def _not_an_entry(key: str, item: Any) -> str:
    found = {
        type(None): "is empty",
        bool: "is a boolean",
        int: "is a number",
        float: "is a number",
        str: "is a string",
        list: "is a list",
    }[type(item)]
    hint = (
        " Jinja can give the value of a key in an entry, but not a whole entry."
        if type(item) is str and ("{{" in item or "{%" in item)
        else ""
    )
    return f"YAML error: {key}: each entry must be a mapping, but this entry {found}.{hint}"


class _Loader(_SafeLoader):
    def resolve(self, kind: type[yaml.Node], value: str, implicit: tuple[bool, bool]) -> str:
        """The tag of a node without one: a plain scalar's is its value's."""
        if kind is yaml.SequenceNode:
            return self.DEFAULT_SEQUENCE_TAG
        if kind is yaml.MappingNode:
            return self.DEFAULT_MAPPING_TAG
        return _plain_tag(value) if implicit[0] else self.DEFAULT_SCALAR_TAG


def _plain_tag(value: str) -> str:
    """The tag of plain scalar `value`, as dbt-yaml resolves one."""
    if value == "<<":
        return "tag:yaml.org,2002:merge"
    if value in ("", "~", "null", "Null", "NULL"):
        return "tag:yaml.org,2002:null"
    if value in ("true", "True", "TRUE", "false", "False", "FALSE"):
        return "tag:yaml.org,2002:bool"
    if _integer(value) is not None:
        return "tag:yaml.org,2002:int"
    if _is_float(value):
        return "tag:yaml.org,2002:float"
    return "tag:yaml.org,2002:str"


def _construct_integer(loader: _Loader, node: yaml.ScalarNode) -> int:
    # PyYAML's reads `0_10` as octal; it reads each float dbt-yaml resolves as dbt-yaml does.
    value = _integer(loader.construct_scalar(node))
    if value is None:
        raise yaml.constructor.ConstructorError(
            None, None, f"{node.value!r} isn't an integer", node.start_mark
        )
    return value


_Loader.add_constructor("tag:yaml.org,2002:int", _construct_integer)

_RADIXES = {"0x": 16, "0o": 8, "0b": 2}


def _integer(text: str) -> int | None:
    """
    `text` as an integer, as dbt-yaml reads one into a u128 or an i128: `0x`, `0o` and `0b`
    numbers, and decimals without a leading zero.
    """
    sign, unsigned = ("-", text[1:]) if text.startswith("-") else ("", text.removeprefix("+"))
    if unsigned[:1] in ("+", "-", "_"):
        return None
    radix = _RADIXES.get(unsigned[:2], 10)
    if radix == 10:
        if _leading_zero(text):
            return None
        digits = unsigned
    else:
        digits = unsigned[2:]
        if digits[:1] in ("+", "-"):
            return None
    value = _from_str_radix(sign + digits, radix)
    return value if value is not None and -(2**127) <= value < 2**128 else None


def _from_str_radix(text: str, radix: int) -> int | None:
    """Rust's `from_str_radix`, once dbt-yaml has dropped a number's `_`, unless it's leading."""
    if "_" in text and not text.startswith("_"):
        text = text.replace("_", "")
    digits = text.removeprefix("-")
    if not digits or any(char not in "0123456789abcdef"[:radix] for char in digits.lower()):
        return None
    return int(text, radix)


def _is_float(text: str) -> bool:
    """Whether dbt-yaml reads `text` as a float: a finite one Rust reads, `.inf` or `.nan`."""
    unsigned = text[1:] if text[:1] in ("+", "-") else text
    if _leading_zero(text) or unsigned[:1] in ("+", "-", "_"):
        return False
    if unsigned in (".inf", ".Inf", ".INF") or text in (".nan", ".NaN", ".NAN"):
        return True
    number = text.removeprefix("+").replace("_", "")
    return FLOAT.fullmatch(number) is not None and math.isfinite(float(number))


def _leading_zero(text: str) -> bool:
    """Whether `text` is digits with a leading zero, which YAML 1.2 reads as text, e.g. `010`."""
    digits = text[1:] if text[:1] in ("+", "-") else text
    return len(digits) > 1 and digits[0] == "0" and all("0" <= char <= "9" for char in digits)
