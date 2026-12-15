"""Resolve dependency paths against a loaded registry snapshot."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from itertools import batched
from typing import cast

from sqlglot import exp

from metricflow_sql.objects.base import (
    DEPENDENCY_LINK,
    LOOKUP_LINK,
    BaseObject,
    Id,
    Link,
    Path,
    Prefix,
    unqualified_dependencies,
)
from metricflow_sql.objects.constellation import Constellation, Fact, Metric, fact_id
from metricflow_sql.objects.dataset import Calculation, Column, Relationship, Table, View
from metricflow_sql.objects.entity import Attribute, Entity, Source
from metricflow_sql.registry.reference_resolution import (
    resolve_attribute_references,
    resolve_metric_references,
)
from metricflow_sql.utils.ordered_set import OrderedSet
from metricflow_sql.utils.sql import path_names, reference_path


def resolve_links(
    objects: Collection[BaseObject],
    get_objects: Callable[[Collection[Id]], Mapping[Id, BaseObject | None]],
) -> dict[Id, list[Link]]:
    """Combine associations with resolved dependencies, loading definitions in batches.

    `get_objects` must return an entry for every ID, using None for unavailable objects.
    """
    resolver = DependencyResolver(objects)
    loaded: dict[Id, BaseObject | None] = {obj.id: obj for obj in objects}
    while True:
        resolved = resolver.resolve(loaded)
        missing = resolver.required_ids - loaded.keys()
        if not missing:
            break
        for batch_ids in batched(missing, 1000):
            loaded.update(get_objects(batch_ids))

    links_by_id: dict[Id, list[Link]] = {}
    for obj in objects:
        dependencies = resolved[obj.id]
        # Preserve direct-link ordering (including parents), then append resolved paths.
        links = OrderedSet(
            Link(target=dependency, label=DEPENDENCY_LINK)
            for dependency in obj.dependencies()
            if isinstance(dependency, Id) and dependency in dependencies
        )
        links |= obj.associations()
        for target in dependencies:
            links.add(Link(target=target, label=DEPENDENCY_LINK))
        for candidate in resolver.lookup_candidates.get(obj.id, ()):
            if candidate not in dependencies:
                links.add(Link(target=candidate, label=LOOKUP_LINK))
        links_by_id[obj.id] = list(links)
    return links_by_id


@dataclass(frozen=True)
class _Lookup:
    object_id: Id
    members: tuple[exp.Identifier, ...] = ()

    # Follow an entity attribute's expression to find where its path continues.
    follow_expression: bool = False


@dataclass
class _Result:
    # For attribute customer.address = customers.home, targets contains customers.home.
    targets: OrderedSet[Id] = field(default_factory=OrderedSet)

    # Dependencies also include customer.address, the customers dataset, and its entity source.
    dependencies: OrderedSet[Id] = field(default_factory=OrderedSet)
    # A missing preferred source can change an attribute path when that source is added.
    lookups: OrderedSet[Id] = field(default_factory=OrderedSet)

    def include(self, other: _Result, *, targets: bool = True) -> None:
        self.dependencies |= other.dependencies
        self.lookups |= other.lookups
        if targets:
            self.targets |= other.targets


class DependencyResolver:
    """Resolve objects' dependencies using shared reference rules and loaded definitions.

    `resolve` performs no I/O. Supply missing definitions and call it again to continue.
    Definitions already supplied must not change during this resolver's lifetime.
    Paths can continue through entity attributes, but stop at dataset calculations.
    """

    def __init__(self, affected_objects: Collection[BaseObject]) -> None:
        # Names whose existence influenced each object's resolution, including absent names.
        self.lookup_candidates: dict[Id, OrderedSet[Id]] = {}
        self._affected_objects = tuple(affected_objects)
        self._results: dict[_Lookup, _Result] = {}
        self._required_ids: OrderedSet[Id] = OrderedSet()
        self._pending: list[_Lookup] = []
        self._new: list[_Lookup] = []
        self._queued: set[_Lookup] = set()
        self._dependents: dict[_Lookup, OrderedSet[_Lookup]] = defaultdict(OrderedSet)
        self._waiting: dict[Id, OrderedSet[_Lookup]] = defaultdict(OrderedSet)

        # Cache only after all definitions needed to choose a reference's meaning are loaded.
        self._bound_dependencies: dict[Id, OrderedSet[Id | Path]] = {}

    @property
    def required_ids(self) -> OrderedSet[Id]:
        """Definitions needed to bind references and follow paths, including those loaded."""
        return self._required_ids

    def resolve(self, objects: Mapping[Id, BaseObject | None]) -> dict[Id, OrderedSet[Id]]:
        """Return dependencies found so far. None marks a definition known to be unavailable."""
        for object_id in tuple(self._waiting):
            if object_id in objects:
                for lookup in self._waiting.pop(object_id):
                    self._enqueue(lookup, discover=True)
        for obj in self._affected_objects:
            for dependency in self._dependencies(obj, objects) or ():
                if isinstance(dependency, Path):
                    self._result(_Lookup(dependency.base, dependency.path))

        # Revisit only lookups whose inputs grew. Shared suffixes and cycles reuse the
        # same state, rather than rescanning every path whenever one field becomes known.
        while self._new or (self._pending and not self._waiting):
            # Discover missing definitions before propagating partial results up long paths.
            lookup = (self._new or self._pending).pop()
            self._queued.remove(lookup)
            result = self._results[lookup]
            before = len(result.targets), len(result.dependencies), len(result.lookups)
            self._resolve(lookup, result, objects)
            if before != (len(result.targets), len(result.dependencies), len(result.lookups)):
                for dependent in self._dependents.get(lookup, ()):
                    self._enqueue(dependent)

        resolved: dict[Id, OrderedSet[Id]] = {}
        for obj in self._affected_objects:
            dependencies = resolved[obj.id] = OrderedSet()
            for dependency in self._bound_dependencies.get(obj.id, ()):
                match dependency:
                    case Id():
                        dependencies.add(dependency)
                    case Path():
                        result = self._results[_Lookup(dependency.base, dependency.path)]
                        dependencies |= result.dependencies
                        self.lookup_candidates[obj.id] |= result.lookups
        return resolved

    def _dependencies(
        self,
        obj: BaseObject,
        objects: Mapping[Id, BaseObject | None],
        lookup: _Lookup | None = None,
    ) -> OrderedSet[Id | Path] | None:
        cached = self._bound_dependencies.get(obj.id)
        if cached is not None:
            return cached

        ready = True
        candidates: OrderedSet[Id] = OrderedSet()

        def get_object(object_id: Id) -> BaseObject | None:
            nonlocal ready
            self._required_ids.add(object_id)
            candidates.add(object_id)
            if object_id not in objects:
                ready = False
                if lookup is not None:
                    self._waiting[object_id].add(lookup)
            return objects.get(object_id)

        match obj:
            case Attribute():
                dependencies: OrderedSet[Id | Path] = OrderedSet(
                    unqualified_dependencies(obj.entity, obj.expr)
                )
                for reference in resolve_attribute_references(
                    obj.entity,
                    obj.expr,
                    lambda dataset: cast(
                        Source | None, get_object(Id(Prefix.SOURCE, (obj.entity, dataset)))
                    ),
                ):
                    if reference.source is not None:
                        dependencies.add(reference.source.id)
                        dependencies.add(
                            Path(Id(Prefix.TABLE, (reference.source.dataset,)), reference.path)
                        )
                    else:
                        dependencies.add(
                            Path(Id(Prefix.TABLE, (obj.entity,)), path_names(reference.column))
                        )
            case Metric():
                dependencies = OrderedSet[Id | Path]([Id(Prefix.TABLE, (obj.constellation,))])
                dependencies |= unqualified_dependencies(obj.constellation, obj.expr)
                for _, fact, members in resolve_metric_references(
                    obj,
                    obj.expr,
                    lambda name: isinstance(get_object(fact_id(obj.constellation, name)), Fact),
                ):
                    dependencies.add(Path(fact_id(obj.constellation, fact), members))
            case _:
                dependencies = obj.dependencies()

        # A missing source may change namespace precedence once loaded. Never retain
        # provisional dependencies, e.g. both readings of region.sales.amount.
        if not ready:
            return None
        self.lookup_candidates[obj.id] = candidates
        self._bound_dependencies[obj.id] = dependencies
        return dependencies

    def _enqueue(self, lookup: _Lookup, *, discover: bool = False) -> None:
        if lookup not in self._queued:
            self._queued.add(lookup)
            (self._new if discover else self._pending).append(lookup)

    def _result(self, lookup: _Lookup, dependent: _Lookup | None = None) -> _Result:
        self._required_ids.add(lookup.object_id)
        if dependent is not None:
            self._dependents[lookup].add(dependent)
        if lookup not in self._results:
            self._results[lookup] = _Result(dependencies=OrderedSet([lookup.object_id]))
            self._enqueue(lookup, discover=True)
        return self._results[lookup]

    def _resolve(
        self, lookup: _Lookup, result: _Result, objects: Mapping[Id, BaseObject | None]
    ) -> None:
        obj = objects.get(lookup.object_id)
        if obj is None:
            if lookup.object_id not in objects:
                self._waiting[lookup.object_id].add(lookup)
            return
        match obj:
            case Fact():
                result.include(
                    self._result(
                        _Lookup(
                            Id(Prefix.TABLE, (obj.dataset,)),
                            lookup.members,
                            lookup.follow_expression,
                        ),
                        lookup,
                    )
                )
            case Column():
                # profile.city depends on the physical profile column, not a separate city object.
                result.targets.add(obj.id)
            case Calculation():
                # Keep the dependency, but defer traversal through calculation values.
                return
            case Attribute() if lookup.members:
                # Resolve address first, then apply .state to its targets. Never append
                # the caller's suffix to the expression's dependencies: that grows on cycles.
                expression = self._result(_Lookup(obj.id, follow_expression=True), lookup)
                result.include(expression, targets=False)
                for target in tuple(expression.targets):
                    result.include(
                        self._result(
                            _Lookup(target, lookup.members, lookup.follow_expression), lookup
                        )
                    )
            case Attribute() if lookup.follow_expression:
                # Continue through source paths such as customers.current_address. An
                # attribute's other links don't identify the field its expression returns.
                if reference_path(obj.expr) is None:
                    return

                for dependency in self._dependencies(obj, objects, lookup) or ():
                    match dependency:
                        case Id():
                            result.dependencies.add(dependency)
                        case Path():
                            result.include(
                                self._result(
                                    _Lookup(dependency.base, dependency.path, True), lookup
                                )
                            )
                result.lookups |= self.lookup_candidates.get(obj.id, frozenset())
            case _ if not lookup.members:
                result.targets.add(obj.id)
            case Relationship() | Table() | View() | Entity() | Constellation():
                owner = obj.target if isinstance(obj, Relationship) else obj.name
                field_id = Id(Prefix.FIELD, (owner, lookup.members[0]))
                result.include(
                    self._result(
                        _Lookup(field_id, lookup.members[1:], lookup.follow_expression), lookup
                    )
                )
