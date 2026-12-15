"""
The agents and evals of a schema file, as dbt v2 (Fusion) deserializes them with serde: as these
types, named for dbt v2's, as serde's messages name them, in dbt v2's `crates/dbt-eval`.

Each string renders with its package's Jinja as it's read, unless its field is `Verbatim`, to
render as the eval runs; a struct's fields are read in the order they're written, and keys it
doesn't have are ignored; and the first problem stops it.
"""

# Its types are read as it runs, by `get_type_hints`, which can't read `X | None` on Python 3.9.
# ruff: noqa: UP007, UP045

from __future__ import annotations

import functools
from dataclasses import MISSING, dataclass, field, fields, is_dataclass
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Literal,
    NewType,
    Optional,
    TypeVar,
    Union,
    get_args,
    get_origin,
    get_type_hints,
)

from dbt_common.exceptions import DbtRuntimeError

from dbt_metricflow_sql.evals.project import Renderer
from dbt_metricflow_sql.evals.rust import debug, unexpected
from dbt_metricflow_sql.evals.spec import ReasoningEffort

if TYPE_CHECKING:
    from _typeshed import DataclassInstance

T = TypeVar("T")


class Stop(Exception):
    """A problem that stops reading an entry, or an assertion, as dbt v2 stops at the first."""


def yaml_error(path: str, message: str) -> Stop:
    """A problem deserializing, as dbt v2 reports serde's."""
    return Stop(f"YAML error: {path}: {message}" if path else f"YAML error: {message}")


def _invalid_type(value: Any, expected: str, path: str) -> Stop:
    return yaml_error(path, f"invalid type: {unexpected(value)}, expected {expected}")


def _join(path: str, key: str) -> str:
    return f"{path}.{key}" if path else key


NonZeroU32 = NewType("NonZeroU32", int)
NonZeroU64 = NewType("NonZeroU64", int)
_NONZERO_BITS: dict[Any, int] = {NonZeroU32: 32, NonZeroU64: 64}
# `Literal`s have no name of their own.
_ENUM_NAMES: dict[Any, str] = {ReasoningEffort: "ReasoningEffort"}
_VERBATIM = object()
# A field read as written, unrendered, to render as the eval runs: dbt v2's `Verbatim`. Outside an
# `Optional`, which would render it.
Verbatim = Annotated[T, _VERBATIM]


@dataclass(frozen=True)
class _Untagged:
    """
    Marks a `Union` as a serde untagged enum, named `name`: the first of its types the value reads
    as.
    """

    name: str


@dataclass(frozen=True)
class AgentEntry:
    name: str
    type: str
    ai_model: str
    api_base: Optional[str] = None
    max_tokens: Optional[NonZeroU64] = None
    reasoning_effort: Optional[ReasoningEffort] = None
    # Where `ref()` and `doc()` mean something.
    instructions: Verbatim[Optional[str]] = None
    timeout: Optional[str] = None


@dataclass(frozen=True)
class EvalConfig:
    enabled: Optional[bool] = None
    agents: Optional[list[str]] = None
    trials: Optional[NonZeroU32] = None
    tags: list[str] = field(default_factory=list)
    meta: dict[str, Any] = field(default_factory=dict)
    min_pass_count: Optional[NonZeroU32] = None
    group: Optional[str] = None


@dataclass(frozen=True)
class CaseConfig:
    """A case's config: its eval's, without `agents` and `group`."""

    enabled: Optional[bool] = None
    trials: Optional[NonZeroU32] = None
    # None when left out, so a case's are its eval's.
    tags: Optional[list[str]] = None
    meta: dict[str, Any] = field(default_factory=dict)
    min_pass_count: Optional[NonZeroU32] = None


@dataclass(frozen=True)
class ColumnEntry:
    name: str
    description: Optional[str] = None
    # Each is read by its type, as a case's are.
    assertions: list[Verbatim[Any]] = field(default_factory=list)


@dataclass(frozen=True)
class CaseEntry:
    name: str
    question: str
    config: CaseConfig = field(default_factory=CaseConfig)
    columns: list[ColumnEntry] = field(default_factory=list)
    # Each is read once its type is known, so that only its type's fields render.
    assertions: list[Verbatim[Any]] = field(default_factory=list)


@dataclass(frozen=True)
class EvalEntry:
    name: str
    description: Optional[str] = None
    config: EvalConfig = field(default_factory=EvalConfig)
    cases: list[CaseEntry] = field(default_factory=list)


@dataclass(frozen=True)
class DataTestAssertion:
    type: str
    # A generic test's defaults to its test's name, and its column's.
    name: Optional[str] = None
    # Where `{{ this }}` means something.
    sql: Verbatim[Optional[str]] = None
    test: Optional[str] = None
    # Passed to the test's macro as written, as a data test's are.
    arguments: Verbatim[Any] = None


@dataclass(frozen=True)
class ClassifierGiven:
    instructions: str
    classes: dict[str, str]


@dataclass(frozen=True)
class ClassifierAssertion:
    name: str
    type: str
    given: ClassifierGiven
    expect: Annotated[Union[str, list[str]], _Untagged("OneOrMany")]
    model: str
    # A number is read too, to say how to write it.
    succeed_if: Optional[Annotated[Union[str, float], _Untagged("SucceedIfText")]] = None


@dataclass(frozen=True)
class LlmJudgeAssertion:
    name: str
    type: str
    model: str
    # As a model's SQL is.
    rubric: Verbatim[str]


@functools.cache
def struct_fields(cls: type[DataclassInstance]) -> tuple[dict[str, Any], tuple[str, ...]]:
    """The types of entry type `cls`'s fields, by name, and the fields it requires, in order."""
    required = tuple(
        each.name
        for each in fields(cls)
        if each.default is MISSING and each.default_factory is MISSING
    )
    return get_type_hints(cls, include_extras=True), required


class Deserializer:
    """Deserializes a package's entries. A null sequence, map or struct is an empty one."""

    def __init__(self, renderer: Renderer, package: str) -> None:
        self.renderer = renderer
        self.package = package
        # Keys nothing read, which dbt v2 reports once what they're in has deserialized.
        self.ignored: list[str] = []

    def read(self, hint: Any, value: Any, path: str, rendered: bool = False) -> Any:
        """
        `value`, at `path` in its entry, e.g. `cases[0].config`, as type `hint`. Nothing in a
        `rendered` value renders: it's what a string rendered to, or a `Verbatim` field's.
        """
        annotated = get_origin(hint) is Annotated
        if annotated and _VERBATIM in hint.__metadata__:
            return self.read(get_args(hint)[0], value, path, rendered=True)
        if type(value) is str and not rendered:
            try:
                value = self.renderer.render_value(value, self.package)
            except DbtRuntimeError as error:
                raise Stop(error.msg) from error
            rendered = True
        origin, args = get_origin(hint), get_args(hint)
        if annotated:
            (untagged,) = hint.__metadata__
            for variant in get_args(args[0]):
                try:
                    return self.read(variant, value, path, rendered)
                except Stop:  # noqa: PERF203
                    pass
            raise yaml_error(
                path, f"data did not match any variant of untagged enum {untagged.name}"
            )
        if origin is Union:
            (some,) = (arg for arg in args if arg is not type(None))
            return None if value is None else self.read(some, value, path, rendered)
        if isinstance(hint, type) and is_dataclass(hint):
            return self.struct(hint, value, path, rendered)
        if hint is Any:
            if type(value) is list:
                return [self.read(Any, item, path, rendered) for item in value]
            if type(value) is dict:
                return {key: self.read(Any, item, path, rendered) for key, item in value.items()}
            return value
        if origin is list:
            if value is None:
                return []
            if type(value) is not list:
                raise _invalid_type(value, "a sequence", path)
            return [
                self.read(args[0], item, f"{path}[{index}]", rendered)
                for index, item in enumerate(value)
            ]
        if origin is dict:
            if value is None:
                return {}
            if type(value) is not dict:
                raise _invalid_type(value, "a map", path)
            for key in value:
                if type(key) is not str:
                    raise _invalid_type(key, "a string", path)
            return {
                key: self.read(args[1], item, _join(path, key), rendered)
                for key, item in value.items()
            }
        if origin is Literal:
            name = _ENUM_NAMES[hint]
            if type(value) is not str:
                raise _invalid_type(value, f"enum {name}", path)
            if value not in args:
                expected = ", ".join(f"`{each}`" for each in args)
                raise yaml_error(path, f"unknown variant `{value}`, expected one of {expected}")
            return value
        if hint is str or hint is bool:
            if type(value) is not hint:
                raise _invalid_type(value, "a string" if hint is str else "a boolean", path)
            return value
        if hint is float:
            if type(value) not in (int, float):
                raise _invalid_type(value, "f64", path)
            return float(value)
        bits = _NONZERO_BITS[hint]
        if type(value) is not int:
            raise _invalid_type(value, f"a nonzero u{bits}", path)
        if not 0 < value < 2**bits:
            raise yaml_error(path, f"invalid value: integer `{value}`, expected a nonzero u{bits}")
        return value

    def struct(self, cls: type[DataclassInstance], value: Any, path: str, rendered: bool) -> Any:
        if value is None:
            value = {}
        if type(value) is not dict:
            raise _invalid_type(value, f"struct {cls.__name__}", path)
        hints, required = struct_fields(cls)
        read: dict[str, Any] = {}
        for key, item in value.items():
            hint = hints.get(key) if type(key) is str else None
            if hint is None:
                self.ignored.append(
                    f"Ignored unexpected key `{debug(str(key))}`. YAML path:"
                    f" `{_join(path, str(key))}`."
                )
                continue
            read[key] = self.read(hint, item, _join(path, key), rendered)
        missing = next((name for name in required if name not in read), None)
        if missing is not None:
            raise yaml_error(path, f"missing field `{missing}`")
        return cls(**read)
