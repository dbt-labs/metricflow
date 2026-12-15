from __future__ import annotations

import logging
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from sqlglot import exp
from sqlglot.dialects.dialect import NormalizationStrategy
from sqlglot.errors import SchemaError

from metricflow_sql.compiler.catalog.protocols import TableLike
from metricflow_sql.objects.base import Backlink, BaseObject, Id, Link, Permission
from metricflow_sql.objects.constellation import Assignment, Constellation, Fact, Metric, Role
from metricflow_sql.objects.dataset import (
    Calculation,
    Cardinality,
    Column,
    DatasetKey,
    Parameter,
    Relationship,
    Table,
    View,
    all_keys,
    placeholders,
)
from metricflow_sql.objects.document_index import DocumentIndex
from metricflow_sql.objects.entity import Attribute, Entity, KeyColumn, Source
from metricflow_sql.objects.wiki import Page
from metricflow_sql.registry.operation import Batch

if TYPE_CHECKING:
    from metricflow_sql.registry.dao import ConstellationDAO, DatasetDAO, EntityDAO
    from metricflow_sql.registry.type_resolver import TypeResolver

logger = logging.getLogger(__name__)

# What `SearchHit.type` reports and a search's `types` filter by: the class name of every kind of
# object a registry holds. `f:` ids alone can't tell a Column from a Metric.
OBJECT_TYPES = frozenset(
    cls.__name__
    for cls in (
        Table,
        View,
        Column,
        Calculation,
        Relationship,
        Entity,
        Source,
        Attribute,
        Constellation,
        Role,
        Metric,
        Fact,
        Assignment,
        Page,
        DocumentIndex,
    )
)


@dataclass(frozen=True, slots=True)
class SearchHit:
    """A chunk of an object matching a search query."""

    id: Id
    # Heading trail of the matching chunk within its object, as on `Chunk.section`.
    section: tuple[str, ...]
    text: str
    # Relevance, higher is better; only comparable within one search.
    score: float
    # The object's, so a caller can tell what a hit is without fetching it.
    type: str
    label: str | None
    description: str | None


@dataclass(frozen=True, slots=True)
class SearchResults:
    """One page of a search's hits, best first."""

    hits: list[SearchHit]
    # Hits across every page, so a caller knows how many a page left out.
    total: int


class Registry(Protocol):
    """Graph of all objects in the semantic layer"""

    # The main dialect, which the registry's names are read and written in.
    dialect: str

    @property
    def normalization_strategy(self) -> NormalizationStrategy:
        """
        How the registry's names were normalized when loaded, e.g. `LOWERCASE` reads `Amount` as
        `amount` and `"Amount"` as `Amount`. Queries read names the same way.
        """
        ...

    @property
    def type_resolver(self) -> TypeResolver: ...

    def apply(self, batch: Batch) -> None: ...

    def get_objects(
        self, ids: Collection[Id], include_resolved_types: bool = False
    ) -> dict[Id, BaseObject | None]:
        """Objects by id, optionally with resolved types on field copies; None for missing ids.

        Type inference uses the default to load definitions without triggering inference again.
        """
        ...

    def get_links(
        self,
        ids: Collection[Id],
        *,
        labels: Collection[str] | None = None,
        types: Collection[str] | None = None,
    ) -> dict[Id, list[Link]]:
        """
        Outgoing links from each object, in order. `labels` and `types` filter by label and by
        the target's class name, e.g. `Metric`.
        """
        ...

    def get_backlinks(
        self,
        ids: Collection[Id],
        *,
        labels: Collection[str] | None = None,
        types: Collection[str] | None = None,
    ) -> dict[Id, list[Backlink]]:
        """
        Incoming links to each object, sorted by source id. Filters as `get_links` does, with
        `types` checking the source.
        """
        ...

    def get_dataset_field_ids(self, dataset: exp.Table) -> list[Id]: ...

    def search(
        self,
        query: str,
        limit: int = 10,
        *,
        offset: int = 0,
        types: Collection[str] | None = None,
    ) -> SearchResults:
        """
        Chunks of objects matching `query`, best first: the `limit` after the first `offset`.
        `types`, names from `OBJECT_TYPES`, keeps only the objects of those types.
        """
        ...

    def get_dataset(self, name: exp.Table) -> DatasetProxy | None: ...

    def get_entity(self, name: exp.Table) -> EntityProxy | None: ...

    def get_constellation(self, name: exp.Table) -> ConstellationProxy | None: ...

    def dataset_dao(self) -> DatasetDAO:
        """Datasets' fields, and objects referring to them, many datasets at a time."""
        ...

    def entity_dao(self) -> EntityDAO:
        """Entities' attributes, sources and referrers, many entities at a time."""
        ...

    def constellation_dao(self) -> ConstellationDAO:
        """Constellations' own and resolved fields and facts, many at a time."""
        ...


class DatasetProxy(TableLike[Column | Calculation | Relationship], Protocol):
    """
    Proxy to a dataset.

    Datasets are federated into many objects - this acts as if they are a single object.
    """

    @property
    def name(self) -> exp.Table: ...

    @property
    def parameters(self) -> dict[exp.Identifier, Parameter]: ...

    @property
    def primary_key(self) -> DatasetKey | None: ...

    @property
    def unique_keys(self) -> tuple[DatasetKey, ...]: ...

    @property
    def permissions(self) -> tuple[Permission, ...]: ...

    def from_(self, arguments: dict[str, exp.Expr]) -> exp.Expr:
        """What the dataset reads from, given the query's table function arguments."""
        ...

    def get_entity_sources(self) -> Mapping[exp.Table, Source]: ...


class EntityProxy(TableLike[Attribute], Protocol):
    """
    Proxy to an entity.

    Entities are federated into many objects - this acts as if they are a single object.
    """

    @property
    def name(self) -> exp.Table: ...

    @property
    def key(self) -> dict[exp.Identifier, KeyColumn]: ...

    @property
    def permissions(self) -> tuple[Permission, ...]: ...

    @property
    def primary_source(self) -> exp.Table | None:
        """The dataset of the source that lists every key, if the entity names one."""
        ...

    def get_source(self, name: exp.Table) -> Source | None: ...

    def get_sources(self) -> Collection[Source]:
        """Every source of the entity."""
        ...


class ConstellationProxy(TableLike[Metric | Role], Protocol):
    """
    Proxy to a constellation.

    Constellations are federated into many objects - this acts as if they are a single object.
    """

    @property
    def name(self) -> exp.Table: ...

    @property
    def permissions(self) -> tuple[Permission, ...]: ...

    def get_assignment(self, fact: exp.Table, role: exp.Identifier) -> Assignment | None:
        """Returns how the fact named `fact` provides `role`, or None if it doesn't."""
        ...

    def get_fact(self, name: exp.Table) -> Fact | None:
        """
        Returns the fact named `name`, the constellation's own or imported, or None. Raises a
        `SchemaError` when a name is one dataset here and another in an import.
        """
        ...

    def fact_names(self) -> Collection[exp.Table]:
        """Returns the names of the constellation's facts, its own and imported ones."""
        ...


@dataclass(frozen=True)
class EntityTarget:
    """A relationship's target that is an entity."""

    entity: EntityProxy


@dataclass(frozen=True)
class DatasetTarget:
    """A relationship's target that is a dataset."""

    dataset: DatasetProxy


@dataclass(frozen=True)
class ConstellationTarget:
    """A relationship's target that is a constellation, keyed on its roles."""

    constellation: ConstellationProxy


# Wrapped, as the proxies are protocols, which a match can't tell apart.
RelationshipTarget = EntityTarget | DatasetTarget | ConstellationTarget


def relationship_target(registry: Registry, relationship: Relationship) -> RelationshipTarget:
    """
    The entity, dataset or constellation `relationship` targets, looked up in that order.

    Raises `SchemaError` for no target.
    """
    entity = registry.get_entity(relationship.target)
    dataset = registry.get_dataset(relationship.target)
    constellation = registry.get_constellation(relationship.target)
    found: EntityProxy | DatasetProxy | ConstellationProxy | None = (
        entity or dataset or constellation
    )
    where = _where(relationship, registry.dialect)
    if found is None:
        target = relationship.target.sql(registry.dialect)
        raise SchemaError(f"Unknown target of relationship {where}: {target}")
    if entity is not None:
        return EntityTarget(entity)
    if dataset is not None:
        return DatasetTarget(dataset)
    assert constellation is not None
    return ConstellationTarget(constellation)


def _where(relationship: Relationship, dialect: str) -> str:
    """`relationship`'s name for errors, e.g. `public.orders.customer`."""
    return f"{relationship.dataset.sql(dialect)}.{relationship.name.sql(dialect)}"


def relationship_cardinality(
    relationship: Relationship, target: RelationshipTarget, dialect: str
) -> Cardinality:
    """
    The cardinality `relationship`'s key implies: many-to-one when it binds all of the target's
    key, else one-to-many. For an entity, the key may bind key columns or attributes, and binding
    its required key columns is enough, e.g. `{sk: ss_customer_sk}` for a `customer` keyed by
    `sk`. For a dataset, it may bind its fields or the placeholders of its keys' conditions, and
    binding every field and placeholder of one key is enough. For a constellation, it binds roles,
    and is always one-to-many: the rows whose roles match.

    Raises `SchemaError` when the key binds anything else, when the cardinality disagrees with
    a declared one, or when a one-to-many relationship declares `always_matches`. Names are
    written in `dialect`, the registry's.
    """
    where = _where(relationship, dialect)
    bound = relationship.key.keys()
    match target:
        case EntityTarget(entity=entity):
            keys = set(entity.key)
            required = {name for name, column in entity.key.items() if not column.optional}
            covered = bool(keys) and required <= bound
            unknown = [
                name for name in bound if name not in keys and entity.get_column(name) is None
            ]
            allowed = f"key columns or attributes of entity {entity.name.sql(dialect)}"
        case DatasetTarget(dataset=dataset):
            covered = any(key.names() and set(key.names()) <= bound for key in all_keys(dataset))
            parameters = placeholders(dataset)
            unknown = [
                name
                for name in bound
                if name not in parameters and dataset.get_column(name) is None
            ]
            allowed = f"key names or fields of dataset {dataset.name.sql(dialect)}"
        case ConstellationTarget(constellation=constellation):
            covered = False
            unknown = [
                name for name in bound if not isinstance(constellation.get_column(name), Role)
            ]
            allowed = f"roles of constellation {constellation.name.sql(dialect)}"
    if unknown:
        raise SchemaError(
            f"Relationship {where} binds {sorted(name.name for name in unknown)}, which aren't "
            f"{allowed}"
        )
    inferred = Cardinality.MANY_TO_ONE if covered else Cardinality.ONE_TO_MANY
    if relationship.cardinality is not None and relationship.cardinality != inferred:
        raise SchemaError(
            f"Relationship {where} is declared {relationship.cardinality}, but its key makes it "
            f"{inferred}"
        )
    if relationship.always_matches and inferred is Cardinality.ONE_TO_MANY:
        raise SchemaError(
            f"Relationship {where} declares always_matches, but its key makes it {inferred}: "
            "only a many-to-one relationship can"
        )
    return inferred
