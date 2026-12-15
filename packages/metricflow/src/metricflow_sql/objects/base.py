from __future__ import annotations

from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any
from urllib.parse import quote, unquote

from sqlglot import exp
from sqlglot.dialects.dialect import NormalizationStrategy

from metricflow_sql.utils.normalize import read_identifier, read_table
from metricflow_sql.utils.ordered_set import OrderedSet
from metricflow_sql.utils.sql import column_paths

DEFAULT_NAMESPACE = "public"


class Prefix(StrEnum):
    # Datasets, entities and constellations share one, as they share names.
    TABLE = "t"
    FIELD = "f"
    SOURCE = "s"
    ASSIGNMENT = "a"
    FACT = "c"
    PAGE = "p"
    DOCUMENT_INDEX = "di"

    @property
    def qualified(self) -> bool:
        """Whether names are qualified by their parent, e.g. `f:<dataset>:<field>`."""
        return self in _QUALIFIED_PREFIXES

    @classmethod
    def parse(cls, text: str) -> Prefix:
        """The prefix `text` names, case-insensitively: a prefix (`f`) or its alias (`metric`)."""
        text = text.lower()
        prefix = _PREFIX_ALIASES.get(text)
        return prefix if prefix is not None else cls(text)


# How many parts an id of each prefix has, tables and fields.
_PART_COUNTS = {
    Prefix.TABLE: 1,
    Prefix.FIELD: 2,
    Prefix.SOURCE: 2,
    Prefix.ASSIGNMENT: 3,
    Prefix.FACT: 2,
    Prefix.PAGE: 1,
    Prefix.DOCUMENT_INDEX: 1,
}

_QUALIFIED_PREFIXES = frozenset({Prefix.FIELD, Prefix.SOURCE, Prefix.ASSIGNMENT, Prefix.FACT})

# A qualified id's first part is a table, the parent it's qualified by.
_PARENT_PREFIX = Prefix.TABLE

# A table after the first is in the first's namespace, as the objects resolve it.
_TABLE_PARTS = {
    Prefix.TABLE: (0,),
    Prefix.FIELD: (0,),
    Prefix.SOURCE: (0, 1),
    Prefix.ASSIGNMENT: (0, 2),
    Prefix.FACT: (0, 1),
    Prefix.PAGE: (),
    Prefix.DOCUMENT_INDEX: (0,),
}

# Human-friendly names for prefixes, e.g. `metric:sales:revenue` for `f:sales:revenue`.
# Kinds sharing a prefix (e.g. `metric` and `role`) are interchangeable; they document intent.
_PREFIX_ALIASES: dict[str, Prefix] = {
    "dataset": Prefix.TABLE,
    "entity": Prefix.TABLE,
    "constellation": Prefix.TABLE,
    "field": Prefix.FIELD,
    "column": Prefix.FIELD,
    "calculation": Prefix.FIELD,
    "relationship": Prefix.FIELD,
    "attribute": Prefix.FIELD,
    "metric": Prefix.FIELD,
    "role": Prefix.FIELD,
    "source": Prefix.SOURCE,
    "assignment": Prefix.ASSIGNMENT,
    "fact": Prefix.FACT,
    "page": Prefix.PAGE,
    "document_index": Prefix.DOCUMENT_INDEX,
}


@dataclass(frozen=True, slots=True)
class Id:
    """
    Object identifier.

    Should be unique within an environment.
    """

    prefix: Prefix
    parts: tuple[exp.Table | exp.Identifier, ...]

    def __post_init__(self) -> None:
        for i in _TABLE_PARTS[self.prefix]:
            match self.parts[i] if i < len(self.parts) else None:
                case exp.Table(db="") | exp.Identifier():
                    raise ValueError(f"{self!r} names a table without its namespace")

    @property
    def parent(self) -> Id | None:
        """
        The table a qualified id's object lives on, e.g. `t:<dataset>` for `f:<dataset>:<field>`,
        the constellation for an assignment, or the entity for a source. None otherwise.
        """
        if not self.prefix.qualified:
            return None
        return Id(_PARENT_PREFIX, self.parts[:1])

    def names(self) -> tuple[str, ...]:
        names: list[str] = []
        for part in self.parts:
            match part:
                case exp.Table():
                    names.extend((part.db, part.name))
                case exp.Identifier():
                    names.append(part.name)
        return tuple(names)

    def text(self) -> str:
        """
        `<prefix>:<name>:...`, where a table is its namespace and name, so a field is
        `f:<namespace>:<table>:<field>`. Names are the registry's, normalized, so they're written
        percent-encoded as a URL component, e.g. `f:SALES:Net%20Orders:AMOUNT` on Snowflake.
        """
        return ":".join((self.prefix.value, *map(_escape, self.names())))

    @classmethod
    def parse(cls, text: str) -> Id:
        """
        Parse an id as `text` writes it, e.g. `f:SALES:Net%20Orders:AMOUNT`, where every table
        names its namespace. Names are read exactly: they're already the registry's. Escapes are
        decoded leniently, so only `:` and `%` need them.
        """
        prefix, texts = _split(text)
        if len(texts) != _PART_COUNTS[prefix] + len(_TABLE_PARTS[prefix]):
            raise ValueError(f"Invalid id '{text}': wrong number of names for '{prefix.value}'")
        return cls(prefix, _read_exact(prefix, texts))

    @classmethod
    def resolve(cls, text: str, dialect: str, strategy: NormalizationStrategy) -> Id:
        """
        Resolve a reference written by hand, e.g. `metric:sales:revenue`, whose prefix may be an
        alias. Names are read as the registry reads a query's, and a table is in the namespace it
        gives, e.g. `finance.sales`, else the first table's, else the default one, so the example
        is `f:public:sales:revenue`. An id as
        `text` writes it, which names every namespace, is read as `parse` does.
        """
        prefix, texts = _split(text)
        tables = _TABLE_PARTS[prefix]
        if len(texts) == _PART_COUNTS[prefix] + len(tables):
            return cls(prefix, _read_exact(prefix, texts))
        if len(texts) != _PART_COUNTS[prefix]:
            raise ValueError(f"Invalid id '{text}': wrong number of names for '{prefix.value}'")
        namespace = read_identifier(DEFAULT_NAMESPACE, dialect, strategy)
        parts: list[exp.Table | exp.Identifier] = []
        for i, part in enumerate(texts):
            if i in tables:
                table = in_namespace(read_table(part, dialect, strategy), namespace)
                if not parts:
                    namespace = table.args["db"]
                parts.append(table)
            else:
                parts.append(read_identifier(part, dialect, strategy))
        return cls(prefix, tuple(parts))


def _split(text: str) -> tuple[Prefix, list[str]]:
    """The prefix of `text`, which may be an alias, and its names, unescaped."""
    prefix_text, separator, name = text.partition(":")
    try:
        prefix = Prefix.parse(prefix_text)
    except ValueError:
        raise ValueError(f"Invalid id '{text}': unknown prefix '{prefix_text}'") from None
    if prefix is Prefix.PAGE:
        if not name:
            raise ValueError(f"Invalid id '{text}': expected '{prefix_text}:<name>'")
        return prefix, [_unescape(name)]
    texts = [_unescape(part) for part in name.split(":")]
    if prefix.qualified:
        if len(texts) < 2 or not all(texts):
            raise ValueError(f"Invalid id '{text}': expected '{prefix_text}:<parent>:<name>'")
    elif not (separator and name):
        raise ValueError(f"Invalid id '{text}': expected '{prefix_text}:<name>'")
    return prefix, texts


def _escape(name: str) -> str:
    return quote(name, safe="")


def _unescape(text: str) -> str:
    return unquote(text, errors="strict")


def _read_exact(prefix: Prefix, texts: list[str]) -> tuple[exp.Table | exp.Identifier, ...]:
    """The parts of an id as `text` writes it: a namespace and name for each table."""
    parts: list[exp.Table | exp.Identifier] = []
    remaining = iter(texts)
    for i in range(_PART_COUNTS[prefix]):
        if i in _TABLE_PARTS[prefix]:
            namespace, table = next(remaining), next(remaining)
            parts.append(
                exp.table_(
                    exp.to_identifier(table, quoted=True),
                    db=exp.to_identifier(namespace, quoted=True),
                )
            )
        else:
            parts.append(exp.to_identifier(next(remaining), quoted=True))
    return tuple(parts)


def in_namespace(name: exp.Table, namespace: exp.Identifier) -> exp.Table:
    """A reference without a namespace is in the referring object's, as SQL resolves a table."""
    return name if name.db else exp.table_(name.this, db=namespace)


@dataclass(frozen=True, slots=True)
class Path:
    base: Id
    path: tuple[exp.Identifier, ...]


@dataclass(frozen=True, slots=True)
class Link:
    """An outgoing reference from one object to `target`, e.g. a markdown link in a wiki page."""

    target: Id
    label: str


DEPENDENCY_LINK = "dependency"
LOOKUP_LINK = "lookup"
PARENT_LINK = "parent"
TYPE_LINK = "type"


@dataclass(frozen=True, slots=True)
class Backlink:
    """An incoming reference to an object, from `source` - the reverse of a `Link`."""

    source: Id
    label: str


@dataclass(frozen=True, slots=True)
class Chunk:
    """An independently indexable piece of an object's text, for search."""

    text: str
    # Heading trail locating the chunk within its object, e.g. ("Setup", "Install").
    section: tuple[str, ...] = ()


# Matches every caller, including one in no group.
EVERYONE = "*"


@dataclass(frozen=True)
class Permission:
    """
    For callers in any of `groups`, `where` filters rows, `having` filters aggregated results, and
    `mask` replaces a column's value. Of an object's permissions, the first that lists any of a
    caller's groups applies.
    """

    groups: tuple[str, ...]
    where: exp.Expr | None = None
    having: exp.Expr | None = None
    mask: exp.Expr | None = None


def applicable_permission(
    permissions: tuple[Permission, ...], groups: Collection[str]
) -> Permission | None:
    """The first of `permissions` that lists any of `groups`, or everyone; None if none does."""
    return next(
        (
            permission
            for permission in permissions
            if EVERYONE in permission.groups or not set(groups).isdisjoint(permission.groups)
        ),
        None,
    )


@dataclass(frozen=True, kw_only=True)
class BaseObject:
    """
    Abstract base class for all objects.
    """

    meta: dict[str, Any] = field(default_factory=dict)
    label: str | None = None
    description: str | None = None

    @property
    def id(self) -> Id:
        raise NotImplementedError

    def dependencies(self) -> OrderedSet[Id | Path]:  # noqa: PLR6301
        """
        References to other objects that this object depends on for compilation
        """
        return OrderedSet()

    def associations(self) -> OrderedSet[Link]:  # noqa: PLR6301
        """Parent, type, and wiki links. Registries resolve dependencies separately."""
        return OrderedSet()

    def chunks(self) -> tuple[Chunk, ...]:
        """Indexable text for search"""
        parts = (" ".join(self.id.names()), self.label, self.description)
        return (Chunk(text="\n".join(part for part in parts if part)),)


def dataset_paths(
    parts: tuple[exp.Identifier, ...], namespace: exp.Identifier
) -> tuple[tuple[exp.Table, tuple[exp.Identifier, ...]], ...]:
    """Which reading of `a.b.c` applies depends on what's in scope, as in SQL: a dataset `a` in
    `namespace` wins over `a.b`. Dependencies can't tell, so they depend on both."""
    own = (exp.table_(parts[0], db=namespace), parts[1:])
    if len(parts) < 3:
        return (own,)
    return own, (exp.table_(parts[1], db=parts[0]), parts[2:])


def resolve_dataset_path(
    parts: tuple[exp.Identifier, ...],
    namespace: exp.Identifier,
    exists: Callable[[exp.Table], bool],
) -> tuple[exp.Table, tuple[exp.Identifier, ...]]:
    readings = dataset_paths(parts, namespace)
    return next((reading for reading in readings if exists(reading[0])), readings[0])


def unqualified_dependencies(owner: exp.Table, expr: exp.Expr) -> OrderedSet[Id]:
    """Bare field names belong to the expression's owning dataset, entity, or constellation."""
    return OrderedSet(
        Id(Prefix.FIELD, (owner, column.this.copy()))
        for column in expr.find_all(exp.Column)
        if not column.table
    )


def apply_mask(mask: exp.Expr, name: exp.Identifier, value: exp.Expr) -> exp.Expr:
    """
    `mask` with its own field's `name` reading the unmasked `value`. An attribute's, metric's or
    role's mask can read nothing else, since it's applied where only that value is at hand.

        LEFT(email, 1), email, customers.c_email -> LEFT(customers.c_email, 1)
    """

    def read(node: exp.Expr) -> exp.Expr:
        match node:
            case exp.Column(table="") if node.this == name:
                return value.copy()
            case exp.Column():
                raise ValueError("A mask can only read its own field")
        return node

    return mask.transform(read)


def permission_dependencies(
    owner: exp.Table, permissions: tuple[Permission, ...]
) -> OrderedSet[Id | Path]:
    """The DB registry loads only dependencies, so it needs what a `where` or mask reads."""
    deps: OrderedSet[Id | Path] = OrderedSet()
    for permission in permissions:
        for expr in (permission.where, permission.having, permission.mask):
            if expr is not None:
                deps |= deps_from_dataset_expr(owner, expr)
    return deps


def deps_from_dataset_expr(dataset: exp.Table, expr: exp.Expr) -> OrderedSet[Id | Path]:
    """
    Get dependencies from a dataset SQL expression, using `dataset` as the base.
    """
    deps: OrderedSet[Id | Path] = OrderedSet(unqualified_dependencies(dataset, expr))
    for parts in column_paths(expr):
        deps.add(Path(base=Id(Prefix.TABLE, (dataset,)), path=parts))
    return deps
