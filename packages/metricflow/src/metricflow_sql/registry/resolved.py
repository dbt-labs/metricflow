"""
What queries see of each dataset, entity and constellation, with what constellations import: the
answers to the compiler's lookups on their proxies, so a registry can store them when it's
written, and read them back with simple lookups.

- Fields, as `get_column` gives them: a dataset's and an entity's are their own, and a
  constellation's metrics and roles include what it imports.
- A constellation's facts, as `get_fact` gives them.
- A constellation's assignments, as `get_assignment` gives them, for its facts and roles.

A constellation's are resolved by the compiler's `InMemoryConstellationProxy`, so there's one set
of rules.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from sqlglot import exp

from metricflow_sql.objects.base import Id, Prefix
from metricflow_sql.objects.constellation import Assignment, Fact, Metric, Role
from metricflow_sql.objects.dataset import Calculation, Column, Relationship
from metricflow_sql.objects.entity import Attribute
from metricflow_sql.registry.dao import FieldKey

if TYPE_CHECKING:
    # `memory`'s DAOs read through this module.
    from metricflow_sql.registry.memory import InMemoryRegistry

logger = logging.getLogger(__name__)

type Field = Column | Calculation | Relationship | Attribute | Metric | Role


@dataclass(frozen=True)
class ResolvedField:
    table: exp.Table
    field: Field


@dataclass(frozen=True)
class ResolvedFact:
    constellation: exp.Table
    fact: Fact


@dataclass(frozen=True)
class ResolvedAssignment:
    """How a constellation's fact provides one of its roles, by the fact's and the role's names."""

    constellation: exp.Table
    fact: exp.Table
    role: exp.Identifier
    assignment: Assignment


@dataclass
class Resolved:
    fields: list[ResolvedField] = field(default_factory=list)
    facts: list[ResolvedFact] = field(default_factory=list)
    assignments: list[ResolvedAssignment] = field(default_factory=list)


def resolve(registry: InMemoryRegistry, tables: Iterable[exp.Table]) -> Resolved:
    """
    What queries see of `tables`, from `registry`, which must hold each one's definitions and
    what it imports. A table that isn't there has nothing.
    """
    resolved = Resolved()
    for table in tables:
        if table in registry.datasets:
            own = registry.dataset_fields.get(table, {}).values()
            resolved.fields.extend(ResolvedField(table, each) for each in own)
        elif table in registry.entities:
            attributes = registry.entity_fields.get(table, {}).values()
            resolved.fields.extend(ResolvedField(table, each) for each in attributes)
        elif (proxy := registry.get_constellation(table)) is not None:
            for name in proxy.column_names():
                match proxy.get_column(name):
                    case Metric() | Role() as column:
                        resolved.fields.append(ResolvedField(table, column))
            facts = [fact for name in proxy.fact_names() if (fact := proxy.get_fact(name))]
            resolved.facts.extend(ResolvedFact(table, fact) for fact in facts)
            # Only roles it has: a field of another type with a role's name hides the role.
            for fact in facts:
                roles: set[exp.Identifier] = set()
                for role in proxy.assigned_roles(fact.name):
                    match proxy.get_column(role):
                        case Role() if role not in roles and (
                            assignment := proxy.get_assignment(fact.name, role)
                        ):
                            roles.add(role)
                            resolved.assignments.append(
                                ResolvedAssignment(table, fact.name, role, assignment)
                            )
    return resolved


def metric_fact_names(
    metrics: Sequence[Metric],
    resolve_columns: Callable[[Sequence[FieldKey]], Sequence[Metric | Role | None]],
) -> list[set[exp.Table]]:
    """
    For each of `metrics`, the names of the facts it reads, directly or through the metrics it's
    built from, by their dependencies. `resolve_columns` looks a field up in its constellation,
    which may import it; it's called once per level of metrics built from metrics, for them all.
    """
    found: list[set[exp.Table]] = [set() for _ in metrics]
    # Each metric still to read, by the position of the metric it was reached from.
    pending: list[tuple[int, Metric]] = list(enumerate(metrics))
    seen: set[tuple[int, Id]] = set()
    while pending:
        components: list[tuple[int, FieldKey]] = []
        for index, metric in pending:
            if (index, metric.id) in seen:
                continue
            seen.add((index, metric.id))
            for dependency in metric.dependencies():
                match dependency:
                    case Id(prefix=Prefix.FACT, parts=(_, exp.Table() as fact)):
                        found[index].add(fact)
                    case Id(
                        prefix=Prefix.FIELD, parts=(exp.Table() as table, exp.Identifier() as name)
                    ):
                        components.append((index, (table, name)))
        keys = list(dict.fromkeys(key for _, key in components))
        columns = dict(zip(keys, resolve_columns(keys), strict=True)) if keys else {}
        pending = []
        for index, key in components:
            match columns[key]:
                case Metric() as component:
                    pending.append((index, component))
    return found
