"""Reference lookup shared by compilation, type inference, and dependency collection."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass

from sqlglot import exp
from sqlglot.optimizer.scope import find_all_in_scope

from metricflow_sql.objects.base import resolve_dataset_path
from metricflow_sql.objects.constellation import Metric
from metricflow_sql.objects.entity import Source
from metricflow_sql.registry.registry import ConstellationProxy, Registry
from metricflow_sql.utils.sql import column_references, is_shadowed, path_names


@dataclass(frozen=True)
class AttributeReference:
    """A qualified attribute reference, with its entity source when one exists."""

    column: exp.Column | exp.Dot
    dataset: exp.Table

    # None can mean a sibling struct attribute (profile.city) or an unknown name.
    source: Source | None

    # The dataset field and any remaining access, preserving normalized identifiers.
    path: tuple[exp.Identifier, ...]


def resolve_attribute_reference(
    entity_name: exp.Table,
    column: exp.Column | exp.Dot,
    get_source: Callable[[exp.Table], Source | None],
) -> AttributeReference:
    """Use the compiler's namespace precedence to resolve a qualified reference."""
    dataset, path = resolve_dataset_path(
        path_names(column),
        entity_name.args["db"],
        lambda name: get_source(name) is not None,
    )
    return AttributeReference(column=column, dataset=dataset, source=get_source(dataset), path=path)


def resolve_attribute_references(
    entity_name: exp.Table,
    expression: exp.Expr,
    get_source: Callable[[exp.Table], Source | None],
) -> Iterator[AttributeReference]:
    """Resolve source references, excluding local SQL aliases and retaining unresolved paths."""
    for column in column_references(expression):
        if not is_shadowed(column, column.parts[0].name):
            yield resolve_attribute_reference(entity_name, column, get_source)


def resolve_metric_references(
    metric: Metric, expression: exp.Expr, exists: Callable[[exp.Table], bool]
) -> Iterator[tuple[exp.Column | exp.Dot, exp.Table, tuple[exp.Identifier, ...]]]:
    """Bind fact paths in a metric's SQL scope, using its namespace's precedence."""
    for column in find_all_in_scope(expression, exp.Column):
        reference: exp.Column | exp.Dot = column
        while isinstance(reference.parent, exp.Dot):
            reference = reference.parent
        path = path_names(reference)
        if len(path) > 1:
            fact, members = resolve_metric_path(path, metric.namespace, exists)
            yield reference, fact, members


def resolve_metric(
    registry: Registry,
    constellation: ConstellationProxy,
    name: exp.Identifier,
    source: exp.Table | None = None,
) -> Metric | None:
    """Prefer the queried constellation's metric, then its caller's defining constellation."""
    match constellation.get_column(name):
        case Metric() as metric:
            return metric
    if source is not None and (defined := registry.get_constellation(source)) is not None:
        match defined.get_column(name):
            case Metric() as metric:
                return metric
    return None


def resolve_metric_path(
    parts: tuple[exp.Identifier, ...],
    namespace: exp.Identifier,
    exists: Callable[[exp.Table], bool],
) -> tuple[exp.Table, tuple[exp.Identifier, ...]]:
    """
    Splits a metric's read, e.g. `visits.count`, into the name of the fact it reads and the path
    on it. As in SQL, a name `a` in the metric's `namespace` wins over a fact `a.b`.
    """
    return resolve_dataset_path(parts, namespace, exists)
