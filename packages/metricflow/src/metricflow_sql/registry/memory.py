from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from dataclasses import field as dcfield
from functools import cached_property
from typing import assert_never, cast

from sqlglot import expressions as exp
from sqlglot.dialects.dialect import NormalizationStrategy
from sqlglot.errors import OptimizeError, SchemaError

from metricflow_sql.objects.base import (
    DEPENDENCY_LINK,
    LOOKUP_LINK,
    TYPE_LINK,
    Backlink,
    BaseObject,
    Id,
    Link,
    Permission,
    Prefix,
)
from metricflow_sql.objects.constellation import (
    Assignment,
    Constellation,
    Fact,
    Import,
    Metric,
    Role,
)
from metricflow_sql.objects.dataset import (
    Calculation,
    Column,
    Dataset,
    DatasetKey,
    Parameter,
    Relationship,
    Table,
    View,
)
from metricflow_sql.objects.document_index import DocumentIndex
from metricflow_sql.objects.entity import Attribute, Entity, KeyColumn, Source
from metricflow_sql.objects.wiki import Page
from metricflow_sql.registry.dao import ResultPage, page_of
from metricflow_sql.registry.dependency_resolution import resolve_links
from metricflow_sql.registry.operation import Batch, Delete, Insert
from metricflow_sql.registry.registry import (
    ConstellationProxy,
    DatasetProxy,
    EntityProxy,
    Registry,
    SearchHit,
    SearchResults,
)
from metricflow_sql.registry.resolved import Resolved, metric_fact_names, resolve
from metricflow_sql.registry.type_resolver import TypeResolver
from metricflow_sql.server.serde import sql_text
from metricflow_sql.utils.composed_set import ComposedSet
from metricflow_sql.utils.normalize import DEFAULT_STRATEGY
from metricflow_sql.utils.ordered_set import OrderedSet
from metricflow_sql.utils.sql import ref_type

logger = logging.getLogger(__name__)

_NO_ASSIGNMENTS: Mapping[exp.Identifier, Assignment] = dict[exp.Identifier, Assignment]()


@dataclass(frozen=True)
class InMemoryRegistry(Registry):
    """
    Graph defined entirely in-memory of the current process
    """

    # `Registry.dialect` can't be a read-only property: `metricflow_db`'s `Session` assigns it.
    dialect: str  # ty: ignore[incompatible-attribute-override]
    normalization_strategy: NormalizationStrategy = DEFAULT_STRATEGY

    # Datasets
    datasets: dict[exp.Table, Table | View] = dcfield(default_factory=dict)
    dataset_fields: dict[exp.Table, dict[exp.Identifier, Column | Calculation | Relationship]] = (
        dcfield(default_factory=lambda: defaultdict(dict))
    )
    # reverse index
    dataset_entity_sources: dict[exp.Table, dict[exp.Table, Source]] = dcfield(
        default_factory=lambda: defaultdict(dict)
    )

    # Entities
    entities: dict[exp.Table, Entity] = dcfield(default_factory=dict)
    entity_fields: dict[exp.Table, dict[exp.Identifier, Attribute]] = dcfield(
        default_factory=lambda: defaultdict(dict)
    )
    entity_sources: dict[exp.Table, dict[exp.Table, Source]] = dcfield(
        default_factory=lambda: defaultdict(dict)
    )

    # Constellations
    constellations: dict[exp.Table, Constellation] = dcfield(default_factory=dict)
    constellation_fields: dict[exp.Table, dict[exp.Identifier, Metric | Role]] = dcfield(
        default_factory=lambda: defaultdict(dict)
    )
    # By name
    constellation_facts: dict[exp.Table, dict[exp.Table, Fact]] = dcfield(
        default_factory=lambda: defaultdict(dict)
    )
    # By fact, then role
    constellation_assignments: dict[
        exp.Table, dict[exp.Table, dict[exp.Identifier, Assignment]]
    ] = dcfield(default_factory=dict)

    # Wiki
    pages: dict[str, Page] = dcfield(default_factory=dict)

    # Every object by id
    objects: dict[Id, BaseObject] = dcfield(default_factory=dict)

    # Outgoing links are resolved on demand; the reverse index covers only cached objects.
    _links: dict[Id, list[Link]] = dcfield(
        default_factory=dict, init=False, repr=False, compare=False
    )
    _backlinks: dict[Id, OrderedSet[Backlink]] = dcfield(
        default_factory=lambda: defaultdict(OrderedSet), init=False, repr=False, compare=False
    )
    _pending_links: OrderedSet[Id] = dcfield(
        default_factory=OrderedSet, init=False, repr=False, compare=False
    )
    # Backlink order follows insertion order, regardless of which links were requested first.
    _object_order: dict[Id, int] = dcfield(
        default_factory=dict, init=False, repr=False, compare=False
    )

    @cached_property
    def type_resolver(self) -> TypeResolver:
        return TypeResolver(self)

    def apply(self, batch: Batch) -> None:
        for op in batch.ops:
            match op:
                case Insert():
                    self.insert(op.object)
                case Delete():
                    self.delete(op.id)
                case _:
                    assert_never(op)

    def insert(self, obj: BaseObject) -> BaseObject:
        match obj:
            case Table() | View():
                self.datasets[obj.name] = obj
            case Column() | Calculation() | Relationship():
                self.dataset_fields[obj.dataset][obj.name] = obj
            case Entity():
                self.entities[obj.name] = obj
            case Attribute():
                self.entity_fields[obj.entity][obj.name] = obj
            case Source():
                self.entity_sources[obj.entity][obj.dataset] = obj
                self.dataset_entity_sources[obj.dataset][obj.entity] = obj
            case Constellation():
                self.constellations[obj.name] = obj
            case Metric() | Role():
                self.constellation_fields[obj.constellation][obj.name] = obj
            case Fact():
                self.constellation_facts[obj.constellation][obj.name] = obj
            case Assignment():
                assignments = self.constellation_assignments.setdefault(obj.constellation, {})
                roles = assignments.setdefault(obj.fact, {})
                roles[obj.role] = obj
            case Page():
                self.pages[obj.name] = obj
            case DocumentIndex():
                # Nothing compiles against it, so it's found by id alone.
                pass
            case _:
                raise ValueError(f"Unknown object type: {obj}")

        replaced = self.objects.get(obj.id)
        if replaced is not obj:
            self.type_resolver.clear()
            self._invalidate_links(obj.id)

        self._object_order.setdefault(obj.id, len(self.objects))
        self.objects[obj.id] = obj
        return obj

    def delete(self, id: Id) -> BaseObject:
        raise NotImplementedError

    def get_objects(
        self, ids: Collection[Id], include_resolved_types: bool = False
    ) -> dict[Id, BaseObject | None]:
        objects = {object_id: self.objects.get(object_id) for object_id in ids}
        if not include_resolved_types:
            return objects
        for object_id, obj in objects.items():
            match obj:
                case Column() | Calculation() | Relationship() | Attribute() | Metric() | Role():
                    objects[object_id] = self.with_resolved_type(obj)
        return objects

    def with_resolved_type[T: Column | Calculation | Relationship | Attribute | Metric | Role](
        self, field: T, constellation: exp.Table | None = None
    ) -> T:
        """Copy the field with its declared or inferred type, resolving imports in `constellation`."""
        field_id = field.id
        if constellation is not None:
            field_id = Id(Prefix.FIELD, (constellation, field_id.parts[1]))
        table = field_id.parts[0]
        # Fields whose dataset, entity or constellation is missing have no stored type.
        if (
            table not in self.datasets
            and table not in self.entities
            and table not in self.constellations
        ):
            return replace(field, resolved_datatype=None)
        match field:
            case Column() | Calculation() | Attribute() | Metric() | Role():
                declared = field.datatype
            case _:
                # Relationships have a target instead of a type declaration.
                declared = None
        datatype = sql_text(declared, self.dialect)
        if declared is None:
            try:
                inferred = self.type_resolver.infer(field_id)
                if inferred.this is not exp.DType.UNKNOWN:
                    datatype = inferred.sql(dialect=self.dialect)
            except (SchemaError, OptimizeError):
                logger.debug("Could not infer %s", field_id.text(), exc_info=True)
        return replace(field, resolved_datatype=datatype)

    def field_page[T: Column | Calculation | Relationship | Attribute | Metric | Role](
        self, page: ResultPage[T], constellation: exp.Table | None = None
    ) -> ResultPage[T]:
        """Infer only fields on the returned page."""
        return ResultPage(
            [self.with_resolved_type(obj, constellation) for obj in page.items], page.after
        )

    def get_links(
        self,
        ids: Collection[Id],
        *,
        labels: Collection[str] | None = None,
        types: Collection[str] | None = None,
    ) -> dict[Id, list[Link]]:
        self._resolve_links(ids)
        return {
            object_id: [
                link
                for link in self._links.get(object_id, ())
                if self._matches(link.label, link.target, labels, types)
            ]
            for object_id in ids
        }

    def get_backlinks(
        self,
        ids: Collection[Id],
        *,
        labels: Collection[str] | None = None,
        types: Collection[str] | None = None,
    ) -> dict[Id, list[Backlink]]:
        if not ids:
            return {}
        self._resolve_links(self._pending_links)
        # By source, as the database orders them; sorting is stable, so a source's keep order.
        return {
            object_id: sorted(
                (
                    backlink
                    for backlink in self._backlinks.get(object_id, ())
                    if self._matches(backlink.label, backlink.source, labels, types)
                ),
                key=lambda backlink: backlink.source.text(),
            )
            for object_id in ids
        }

    def _matches(
        self,
        label: str,
        other: Id,
        labels: Collection[str] | None,
        types: Collection[str] | None,
    ) -> bool:
        """Whether a link with `label` to or from `other` passes `get_links`' filters."""
        if labels is not None and label not in labels:
            return False
        if types is None:
            return True
        obj = self.objects.get(other)
        return obj is not None and type(obj).__name__ in types

    def get_dataset_field_ids(self, dataset: exp.Table) -> list[Id]:
        return [field.id for field in self.dataset_fields.get(dataset, {}).values()]

    def search(
        self,
        query: str,
        limit: int = 10,
        *,
        offset: int = 0,
        types: Collection[str] | None = None,
    ) -> SearchResults:
        """
        Naive text search.

        Chunks containing every whitespace-separated term of `query`, case-insensitively,
        scored by term occurrences.
        """
        terms = query.lower().split()
        if not terms:
            return SearchResults(hits=[], total=0)
        hits: list[SearchHit] = []
        for obj in self.objects.values():
            object_type = type(obj).__name__
            if types is not None and object_type not in types:
                continue
            for chunk in obj.chunks():
                haystack = " ".join((*chunk.section, chunk.text)).lower()
                if all(term in haystack for term in terms):
                    hits.append(
                        SearchHit(
                            id=obj.id,
                            section=chunk.section,
                            text=chunk.text,
                            score=float(sum(haystack.count(term) for term in terms)),
                            type=object_type,
                            label=obj.label,
                            description=obj.description,
                        )
                    )
        # Stable sort, so equal scores keep insertion order.
        hits.sort(key=lambda hit: -hit.score)
        return SearchResults(hits=hits[offset : offset + limit], total=len(hits))

    def get_dataset(self, name: exp.Table) -> InMemoryDatasetProxy | None:
        table = self.datasets.get(name)
        if not table:
            return None
        fields = self.dataset_fields.get(name) or {}
        return InMemoryDatasetProxy(table, fields, self)

    def get_entity(self, name: exp.Table) -> InMemoryEntityProxy | None:
        entity = self.entities.get(name)
        if not entity:
            return None
        fields = self.entity_fields.get(name) or {}
        sources = self.entity_sources.get(name) or {}
        return InMemoryEntityProxy(entity, fields, sources, self)

    def get_constellation(self, name: exp.Table) -> InMemoryConstellationProxy | None:
        constellation = self.constellations.get(name)
        return (
            None if constellation is None else self._constellation_proxy(constellation, frozenset())
        )

    def metric_components(self, metric: Metric) -> list[Metric]:
        """
        The metrics `metric` is built from. Each is looked up in the metric's own constellation,
        which may import it.
        """
        components: list[Metric] = []
        for dependency in metric.dependencies():
            match dependency:
                case Id(
                    prefix=Prefix.FIELD, parts=(exp.Table() as table, exp.Identifier() as name)
                ):
                    constellation = self.get_constellation(table)
                    match None if constellation is None else constellation.get_column(name):
                        case Metric() as component if component not in components:
                            components.append(component)
        return components

    def metric_fact_names(self, metrics: Iterable[Metric]) -> set[exp.Table]:
        """
        The names of the facts `metrics` read, directly or through the metrics they're built
        from, e.g. `orders` for `backlog = AGG(ordered) - AGG(shipped)`.
        """
        names: set[exp.Table] = set()
        seen: set[Id] = set()
        pending = list(metrics)
        while pending:
            metric = pending.pop()
            if metric.id in seen:
                continue
            seen.add(metric.id)
            for dependency in metric.dependencies():
                match dependency:
                    case Id(prefix=Prefix.FACT, parts=(_, exp.Table() as fact)):
                        names.add(fact)
            pending.extend(self.metric_components(metric))
        return names

    def dataset_dao(self) -> InMemoryDatasetDAO:
        return InMemoryDatasetDAO(self)

    def entity_dao(self) -> InMemoryEntityDAO:
        return InMemoryEntityDAO(self)

    def constellation_dao(self) -> InMemoryConstellationDAO:
        return InMemoryConstellationDAO(self)

    def _constellation_proxy(
        self, constellation: Constellation, importing: frozenset[exp.Table]
    ) -> InMemoryConstellationProxy:
        """
        `importing` are the constellations importing this one. Imports that would cycle back to
        them, or of missing constellations, are skipped: writing a bundle rejects both.
        """
        name = constellation.name
        imports = tuple(
            (import_, self._constellation_proxy(imported, importing | {name}))
            for import_ in constellation.imports
            if import_.constellation not in importing | {name}
            and (imported := self.constellations.get(import_.constellation)) is not None
        )
        return InMemoryConstellationProxy(
            constellation,
            self.constellation_fields.get(name) or {},
            self.constellation_facts.get(name) or {},
            self.constellation_assignments.get(name) or {},
            imports,
            self,
        )

    def entity_struct_type(self, entity: exp.Table, *, max_depth: int = 1) -> exp.DataType:
        """Describe an entity as a bounded STRUCT, with only keys at the depth limit."""
        if entity not in self.entities:
            raise SchemaError(f"Unknown entity: {entity.sql(self.dialect)}")
        return self.type_resolver.expand_type(ref_type(entity), max_depth=max_depth)

    def _resolve_links(self, ids: Collection[Id]) -> None:
        objects = [self.objects[object_id] for object_id in ids if object_id in self._pending_links]
        if not objects:
            return
        for object_id, links in resolve_links(objects, self.get_objects).items():
            self._links[object_id] = links
            self._pending_links.discard(object_id)
            for link in links:
                self._backlinks[link.target].add(Backlink(source=object_id, label=link.label))

    def _invalidate_links(self, object_id: Id) -> None:
        pending = [object_id]
        seen: set[Id] = set()
        while pending:
            affected = pending.pop()
            if affected in seen:
                continue
            seen.add(affected)
            pending.extend(
                link.source
                for link in self._backlinks.get(affected, ())
                if link.label in (DEPENDENCY_LINK, LOOKUP_LINK)
            )
            self._pending_links.add(affected)
            for link in self._links.pop(affected, ()):
                backlinks = self._backlinks[link.target]
                backlinks.discard(Backlink(source=affected, label=link.label))
                if not backlinks:
                    del self._backlinks[link.target]


@dataclass(frozen=True)
class InMemoryDatasetProxy(DatasetProxy):
    dataset: Dataset
    fields: Mapping[exp.Identifier, Column | Calculation | Relationship]
    registry: InMemoryRegistry

    @property
    def parameters(self) -> dict[exp.Identifier, Parameter]:
        return self.dataset.parameters

    @property
    def primary_key(self) -> DatasetKey | None:
        return self.dataset.primary_key

    @property
    def unique_keys(self) -> tuple[DatasetKey, ...]:
        return self.dataset.unique_keys

    @property
    def permissions(self) -> tuple[Permission, ...]:
        return self.dataset.permissions

    def from_(self, arguments: dict[str, exp.Expr]) -> exp.Expr:
        return self.dataset.from_(arguments)

    @property
    def name(self) -> exp.Table:
        return self.dataset.name

    def column_names(self) -> Collection[exp.Identifier]:
        return sorted(self.fields, key=lambda name: name.name)

    def get_column(self, name: exp.Identifier) -> Column | Calculation | Relationship | None:
        return self.fields.get(name)

    def get_column_type(self, name: exp.Identifier) -> exp.DataType:
        match self.get_column(name):
            # A relationship is typed like a REF column.
            case Column() | Calculation() | Relationship() as field:
                return self.registry.type_resolver.expand_type(
                    self.registry.type_resolver.infer(field.id)
                )
            case _:
                dialect = self.registry.dialect
                raise SchemaError(f"Unknown column: {self.name.sql(dialect)}.{name.sql(dialect)}")

    def get_entity_sources(self) -> Mapping[exp.Table, Source]:
        return self.registry.dataset_entity_sources.get(self.name) or dict[exp.Table, Source]()


@dataclass(frozen=True)
class InMemoryEntityProxy(EntityProxy):
    entity: Entity
    fields: Mapping[exp.Identifier, Attribute]
    sources: Mapping[exp.Table, Source]
    registry: InMemoryRegistry

    @property
    def key(self) -> dict[exp.Identifier, KeyColumn]:
        return self.entity.key

    @property
    def permissions(self) -> tuple[Permission, ...]:
        return self.entity.permissions

    @property
    def name(self) -> exp.Table:
        return self.entity.name

    @property
    def primary_source(self) -> exp.Table | None:
        return self.entity.primary_source

    def column_names(self) -> Collection[exp.Identifier]:
        return self.fields

    def get_column(self, name: exp.Identifier) -> Attribute | None:
        return self.fields.get(name)

    def get_column_type(self, name: exp.Identifier) -> exp.DataType:
        field = self.get_column(name)
        if not field:
            dialect = self.registry.dialect
            raise SchemaError(f"Unknown column: {self.name.sql(dialect)}.{name.sql(dialect)}")

        return self.registry.type_resolver.expand_type(self.registry.type_resolver.infer(field.id))

    def get_source(self, name: exp.Table) -> Source | None:
        return self.sources.get(name)

    def get_sources(self) -> Collection[Source]:
        return list(self.sources.values())


@dataclass(frozen=True)
class ImportedNames(Collection[exp.Identifier]):
    """The names an import lets through, filtered when read instead of copied."""

    import_: Import
    names: Collection[exp.Identifier]

    def __contains__(self, name: object) -> bool:
        return name in self.names and self.import_.includes(cast(exp.Identifier, name))

    def __iter__(self) -> Iterator[exp.Identifier]:
        return filter(self.import_.includes, self.names)

    def __len__(self) -> int:
        return sum(1 for _ in self)


@dataclass(frozen=True)
class InMemoryConstellationProxy(ConstellationProxy):
    """
    A constellation with the fields it imports. Its own fields override imported ones, and a
    later import overrides an earlier one.
    """

    constellation: Constellation
    fields: Mapping[exp.Identifier, Metric | Role]
    facts: Mapping[exp.Table, Fact]
    # Assignments by fact, then role.
    assignments: Mapping[exp.Table, Mapping[exp.Identifier, Assignment]]
    imports: tuple[tuple[Import, InMemoryConstellationProxy], ...]
    registry: InMemoryRegistry

    @property
    def name(self) -> exp.Table:
        return self.constellation.name

    @property
    def permissions(self) -> tuple[Permission, ...]:
        return self.constellation.permissions

    def column_names(self) -> Collection[exp.Identifier]:
        return ComposedSet(
            *(
                ImportedNames(import_, imported.column_names())
                for import_, imported in self.imports
            ),
            self.fields,
        )

    def get_column(self, name: exp.Identifier) -> Metric | Role | None:
        if (field := self.fields.get(name)) is not None:
            return field
        for import_, imported in reversed(self.imports):
            if import_.includes(name) and (field := imported.get_column(name)) is not None:
                return field
        return None

    def get_column_type(self, name: exp.Identifier) -> exp.DataType:
        field = self.get_column(name)
        if not field:
            raise SchemaError(
                f"Unknown column: {self.name.sql(self.registry.dialect)}.{name.sql(self.registry.dialect)}"
            )
        return self.registry.type_resolver.expand_type(
            self.registry.type_resolver.infer(Id(Prefix.FIELD, (self.name, name)))
        )

    def get_assignment(self, fact: exp.Table, role: exp.Identifier) -> Assignment | None:
        if (assignment := self.assignments.get(fact, _NO_ASSIGNMENTS).get(role)) is not None:
            return assignment
        for import_, imported in reversed(self.imports):
            if (
                import_.includes(role)
                and (assignment := imported.get_assignment(fact, role)) is not None
            ):
                return assignment
        return None

    def get_fact(self, name: exp.Table) -> Fact | None:
        return self._all_facts.get(name)

    def fact_names(self) -> Collection[exp.Table]:
        return self._all_facts.keys()

    @cached_property
    def _all_facts(self) -> dict[exp.Table, Fact]:
        # A fact's assignments are merged across imports, so its name must be the same dataset in
        # each.
        facts = dict(self.facts)

        def add(fact: Fact) -> None:
            known = facts.setdefault(fact.name, fact)
            if known.dataset != fact.dataset:
                dialect = self.registry.dialect
                raise SchemaError(
                    f"Fact {fact.name.sql(dialect)} is dataset {known.dataset.sql(dialect)} in "
                    f"constellation {known.constellation.sql(dialect)}, but "
                    f"{fact.dataset.sql(dialect)} in {fact.constellation.sql(dialect)}"
                )

        for import_, imported in self.imports:
            # Imported metrics need their facts, even when the import leaves out their roles.
            read = self.registry.metric_fact_names(imported.included_metrics(import_))
            for fact_name, fact in imported._all_facts.items():  # noqa: SLF001 - the same class
                # A fact comes through when the import includes one of its roles, or a metric
                # that reads it.
                roles = imported.assigned_roles(fact_name)
                if fact_name in read or any(map(import_.includes, roles)):
                    add(fact)
        return facts

    def included_metrics(self, import_: Import) -> list[Metric]:
        """The constellation's metrics that `import_`, an import of it, includes."""
        metrics: list[Metric] = []
        for name in self.column_names():
            if import_.includes(name):
                match self.get_column(name):
                    case Metric() as metric:
                        metrics.append(metric)
        return metrics

    def assigned_roles(self, fact: exp.Table) -> Iterator[exp.Identifier]:
        """Yields the roles the fact named `fact` provides, including imported ones."""
        yield from self.assignments.get(fact, _NO_ASSIGNMENTS)
        for import_, imported in self.imports:
            yield from filter(import_.includes, imported.assigned_roles(fact))


# DAOs: the reference implementations, which loop over the proxies.


def _referring[T: BaseObject](
    registry: InMemoryRegistry,
    targets: Sequence[exp.Table],
    label: str,
    kind: type[T],
    after: str | None,
    limit: int,
) -> list[ResultPage[T]]:
    """For each target, the objects of `kind` linking to it with `label`, by id."""
    ids = [Id(Prefix.TABLE, (target,)) for target in targets]
    found = registry.get_backlinks(ids, labels=[label], types=[kind.__name__])
    pages: list[ResultPage[T]] = []
    for target in ids:
        named: list[tuple[str, T]] = []
        for backlink in found[target]:
            match registry.objects.get(backlink.source):
                case kind() as obj:
                    named.append((backlink.source.text(), obj))
        pages.append(page_of(named, after, limit))
    return pages


def _by_name[T](
    registry: InMemoryRegistry, objects: Mapping[exp.Identifier, T] | Mapping[exp.Table, T]
) -> list[tuple[str, T]]:
    return [(name.sql(registry.dialect), obj) for name, obj in objects.items()]


@dataclass(frozen=True)
class InMemoryDatasetDAO:
    registry: InMemoryRegistry

    def list_fields(
        self, datasets: Sequence[exp.Table], types: Iterable[str], after: str | None, limit: int
    ) -> list[ResultPage[Column | Calculation | Relationship]]:
        wanted = set(types)
        return [
            self.registry.field_page(
                page_of(
                    (
                        (name, field)
                        for name, field in _by_name(
                            self.registry, self.registry.dataset_fields.get(dataset, {})
                        )
                        if type(field).__name__ in wanted
                    ),
                    after,
                    limit,
                )
            )
            for dataset in datasets
        ]

    def list_facts(
        self, datasets: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Fact]]:
        return _referring(self.registry, datasets, DEPENDENCY_LINK, Fact, after, limit)

    def list_entity_sources(
        self, datasets: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Source]]:
        return _referring(self.registry, datasets, DEPENDENCY_LINK, Source, after, limit)

    def list_referenced_by(
        self, datasets: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Relationship]]:
        return _referring(self.registry, datasets, DEPENDENCY_LINK, Relationship, after, limit)


@dataclass(frozen=True)
class InMemoryEntityDAO:
    registry: InMemoryRegistry

    def list_attributes(
        self, entities: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Attribute]]:
        fields = self.registry.entity_fields
        return [
            self.registry.field_page(
                page_of(_by_name(self.registry, fields.get(entity, {})), after, limit)
            )
            for entity in entities
        ]

    def list_sources(
        self, entities: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Source]]:
        sources = self.registry.entity_sources
        return [
            page_of(
                ((source.id.text(), source) for source in sources.get(entity, {}).values()),
                after,
                limit,
            )
            for entity in entities
        ]

    def list_referenced_by(
        self, entities: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Relationship]]:
        return _referring(self.registry, entities, DEPENDENCY_LINK, Relationship, after, limit)

    def list_roles(
        self, entities: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Role]]:
        return [
            self.registry.field_page(page)
            for page in _referring(self.registry, entities, TYPE_LINK, Role, after, limit)
        ]


@dataclass(frozen=True)
class InMemoryConstellationDAO:
    """Pages and lookups of what each constellation resolves to, as a database stores it."""

    registry: InMemoryRegistry
    # Resolved once per DAO, which lives for one call while the registry doesn't change.
    _resolved: dict[exp.Table, Resolved] = dcfield(default_factory=dict)

    def _text(self, name: exp.Table | exp.Identifier) -> str:
        return name.sql(self.registry.dialect)

    def _of(self, constellation: exp.Table) -> Resolved:
        if constellation not in self._resolved:
            self._resolved[constellation] = resolve(self.registry, [constellation])
        return self._resolved[constellation]

    def list_fields(
        self,
        constellations: Sequence[exp.Table],
        types: Iterable[str],
        after: str | None,
        limit: int,
    ) -> list[ResultPage[Metric | Role]]:
        fields = self.registry.constellation_fields
        return [
            self.registry.field_page(
                _typed(_by_name(self.registry, fields.get(name, {})), types, after, limit), name
            )
            for name in constellations
        ]

    def list_facts(
        self, constellations: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Fact]]:
        facts = self.registry.constellation_facts
        return [
            page_of(_by_name(self.registry, facts.get(name, {})), after, limit)
            for name in constellations
        ]

    def list_resolved_fields(
        self,
        constellations: Sequence[exp.Table],
        types: Iterable[str],
        after: str | None,
        limit: int,
    ) -> list[ResultPage[Metric | Role]]:
        pages: list[ResultPage[Metric | Role]] = []
        for name in constellations:
            fields: list[tuple[str, Metric | Role]] = []
            for row in self._of(name).fields:
                match row.field:
                    case Metric() | Role() as field:
                        fields.append((self._text(field.name), field))
            pages.append(self.registry.field_page(_typed(fields, types, after, limit), name))
        return pages

    def list_resolved_facts(
        self, constellations: Sequence[exp.Table], after: str | None, limit: int
    ) -> list[ResultPage[Fact]]:
        return [
            page_of(
                ((self._text(row.fact.name), row.fact) for row in self._of(name).facts),
                after,
                limit,
            )
            for name in constellations
        ]

    def resolve_columns(
        self, keys: Sequence[tuple[exp.Table, exp.Identifier]]
    ) -> list[Metric | Role | None]:
        found: list[Metric | Role | None] = []
        for constellation, name in keys:
            columns: list[Metric | Role] = []
            for row in self._of(constellation).fields:
                match row.field:
                    case Metric() | Role() as field if field.name == name:
                        columns.append(field)
            found.append(
                self.registry.with_resolved_type(columns[0], constellation) if columns else None
            )
        return found

    def resolve_facts(self, keys: Sequence[tuple[exp.Table, exp.Table]]) -> list[Fact | None]:
        found: list[Fact | None] = []
        for constellation, name in keys:
            facts = [row.fact for row in self._of(constellation).facts if row.fact.name == name]
            found.append(facts[0] if facts else None)
        return found

    def list_fact_assignments(
        self, keys: Sequence[tuple[exp.Table, exp.Table]], after: str | None, limit: int
    ) -> list[ResultPage[Assignment]]:
        return [
            page_of(
                (
                    (self._text(row.role), row.assignment)
                    for row in self._of(constellation).assignments
                    if row.fact == fact
                ),
                after,
                limit,
            )
            for constellation, fact in keys
        ]

    def list_role_assignments(
        self, keys: Sequence[tuple[exp.Table, exp.Identifier]], after: str | None, limit: int
    ) -> list[ResultPage[Assignment]]:
        return [
            page_of(
                (
                    (self._text(row.fact), row.assignment)
                    for row in self._of(constellation).assignments
                    if row.role == role
                ),
                after,
                limit,
            )
            for constellation, role in keys
        ]

    def get_metric_facts(self, keys: Sequence[tuple[exp.Table, Metric]]) -> list[list[Fact]]:
        names = metric_fact_names(
            [metric for _, metric in keys],
            self.resolve_columns,
        )
        found: list[list[Fact]] = []
        for (constellation, _), read in zip(keys, names, strict=True):
            ordered = sorted(read, key=self._text)
            facts = self.resolve_facts([(constellation, name) for name in ordered])
            found.append([fact for fact in facts if fact is not None])
        return found

    def get_metric_components(self, metrics: Sequence[Metric]) -> list[list[Metric]]:
        return [
            [
                self.registry.with_resolved_type(component, metric.constellation)
                for component in self.registry.metric_components(metric)
            ]
            for metric in metrics
        ]


def _typed[T: BaseObject](
    named: list[tuple[str, T]], types: Iterable[str], after: str | None, limit: int
) -> ResultPage[T]:
    """The page of `named` whose objects are of `types`."""
    wanted = set(types)
    return page_of(((n, m) for n, m in named if type(m).__name__ in wanted), after, limit)
