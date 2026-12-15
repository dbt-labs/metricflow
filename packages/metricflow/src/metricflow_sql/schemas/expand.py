"""
What a fragment leaves out, filled in once every fragment's objects are loaded and merged, as one
fragment can read fields another declares:

- `AllFields`: `*` in an entity's `attributes`, an attribute for each column and calculation of
  the entity's source dataset.
- `NamedField`: a name in an entity's `attributes`, whose field must exist.
- `ImpliedRole`: a role a fact assigns by name, e.g. `status`, which the constellation declares
  if no fragment does.
- Docs: an attribute, role or metric that reads one field, as `fill_docs` describes, takes the
  field's `label` and `description` if it doesn't set them, and each key of its `meta` it
  doesn't set.
"""

from __future__ import annotations

import dataclasses
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from sqlglot import exp

from metricflow_sql.objects.base import BaseObject, Id, Prefix, resolve_dataset_path
from metricflow_sql.objects.constellation import Assignment, Fact, Metric, Role, fact_id
from metricflow_sql.objects.dataset import Calculation, Column, Relationship, Table, View, all_keys
from metricflow_sql.objects.entity import Attribute, Entity
from metricflow_sql.utils.sql import column_paths


@dataclass(frozen=True)
class AllFields:
    """
    `*` in an entity's `attributes`: an attribute for each column and calculation of `dataset`,
    the entity's source in the same definition, in order, but those `excluded` by `!name`. An
    attribute any definition declares replaces the one `*` adds.

    An entity with permissions of its own can't have `*`: they'd replace those of every field it
    reads, so `*` could open fields their own permissions close.
    """

    entity: exp.Table
    dataset: exp.Table
    excluded: frozenset[exp.Identifier]
    # The attribute reading a field, as the fragment would declare it.
    attribute: Callable[[exp.Identifier], Attribute]


@dataclass(frozen=True)
class NamedField:
    """A name in an entity's `attributes`, read by `attribute` as `field`, which must exist."""

    attribute: Id
    field: Id


@dataclass(frozen=True)
class ImpliedRole:
    """A role a fact assigns by name, which the constellation declares if no fragment does."""

    role: Role


type Shorthand = AllFields | NamedField | ImpliedRole

# The fields a member's docs come from.
type _Field = Column | Calculation | Relationship | Attribute


def expand(objects: Iterable[BaseObject | Shorthand]) -> list[BaseObject]:
    """
    `objects`, merged ones included, with their shorthand expanded where it stands, and their
    docs filled in (see `fill_docs`).
    """
    objects = list(objects)
    by_id = {obj.id: obj for obj in objects if isinstance(obj, BaseObject)}
    fields: dict[Id, list[Column | Calculation]] = defaultdict(list)
    for loaded in by_id.values():
        if isinstance(loaded, Column | Calculation):
            fields[Id(Prefix.TABLE, (loaded.dataset,))].append(loaded)

    for loaded in by_id.values():
        if isinstance(loaded, Table | View):
            _check_placeholders(loaded, {field.name for field in fields[loaded.id]})

    expanded: list[BaseObject] = []
    implied: dict[Id, list[Role]] = defaultdict(list)
    for obj in objects:
        match obj:
            case AllFields():
                for attribute in _all_fields(obj, by_id, fields):
                    if attribute.id not in by_id:
                        by_id[attribute.id] = attribute
                        expanded.append(attribute)
            case NamedField():
                if not isinstance(by_id.get(obj.field), Column | Calculation | Relationship):
                    raise ValueError(
                        f"`{obj.attribute.text()}` reads `{obj.field.text()}`, which isn't a field"
                    )
            case ImpliedRole(role=role):
                if role.id not in by_id:
                    by_id[role.id] = role
                    implied[Id(Prefix.TABLE, (role.constellation,))].append(role)
            case _:
                expanded.append(obj)
    return fill_docs(_with_roles(expanded, implied))


def _check_placeholders(dataset: Table | View, names: set[exp.Identifier]) -> None:
    """A dataset's placeholders are its own namespace: one condition each, never a field's name."""
    conditions = [condition for key in all_keys(dataset) for condition in key.conditions()]
    for name in (name for condition in conditions for name in condition.parameters):
        where = f"Placeholder :{name.name} of dataset {dataset.id.text()}"
        if name in names:
            raise ValueError(f"{where} is also the name of a field")
        if sum(name in condition.parameters for condition in conditions) > 1:
            raise ValueError(f"{where} is in more than one condition")


def _all_fields(
    rule: AllFields, by_id: Mapping[Id, BaseObject], fields: Mapping[Id, list[Column | Calculation]]
) -> list[Attribute]:
    """The attributes `rule` adds, as `AllFields` describes."""
    entity, dataset = Id(Prefix.TABLE, (rule.entity,)), Id(Prefix.TABLE, (rule.dataset,))
    where = f"`{entity.text()}` has `*` among its attributes"
    if isinstance(declared := by_id.get(entity), Entity) and declared.permissions:
        raise ValueError(
            f"{where} and permissions of its own, which would replace those of the fields `*` "
            "reads: name its attributes instead"
        )
    names = {field.name for field in fields.get(dataset, [])}
    if not names:
        raise ValueError(f"{where}, but `{dataset.text()}` declares no columns or calculations")
    if unknown := sorted(name.name for name in rule.excluded - names):
        raise ValueError(
            f"`{entity.text()}` leaves `{'`, `'.join(unknown)}` out of "
            f"`*`, but `{dataset.text()}` has no such column or calculation"
        )
    return [
        rule.attribute(field.name) for field in fields[dataset] if field.name not in rule.excluded
    ]


def _with_roles(objects: list[BaseObject], implied: Mapping[Id, list[Role]]) -> list[BaseObject]:
    """`objects`, with each constellation's `implied` roles after the roles it declares."""
    last: dict[Id, int] = {}
    for index, obj in enumerate(objects):
        if obj.id in implied:
            last.setdefault(obj.id, index)
        elif (
            isinstance(obj, Role) and (parent := Id(Prefix.TABLE, (obj.constellation,))) in implied
        ):
            last[parent] = index
    after: dict[int, list[Role]] = defaultdict(list)
    for constellation, roles in implied.items():
        # A constellation no fragment declares fails as it is registered, its roles with it.
        after[last.get(constellation, len(objects) - 1)].extend(roles)
    return [placed for index, obj in enumerate(objects) for placed in (obj, *after.get(index, ()))]


def fill_docs(objects: Iterable[BaseObject]) -> list[BaseObject]:
    """
    `objects`, with the docs of each attribute, role and metric that reads one field filled in
    from the field's:

    - An attribute reading `<source>.<field>`, a column, calculation or relationship of one of
      its entity's sources.
    - A role, from the first column, calculation or relationship of its own name that a fact
      assigns it, e.g. `status` for the role `status`.
    - A metric `AGG(<fact>.<path>)`, e.g. `AGG(orders.customer.revenue)`, from the field at the
      end of the path, through relationships and the attributes reading them.

    Attributes are filled in first, as a metric's path can end at one.
    """
    filled = list(objects)
    by_id = {obj.id: obj for obj in filled}
    for index, obj in enumerate(filled):
        if isinstance(obj, Attribute) and (field := _attribute_field(obj, by_id)) is not None:
            filled[index] = by_id[obj.id] = _with_docs(obj, field)
    role_fields = _role_fields(filled, by_id)
    for index, obj in enumerate(filled):
        if isinstance(obj, Role) and (field := role_fields.get(obj.id)) is not None:
            filled[index] = by_id[obj.id] = _with_docs(obj, field)
    for index, obj in enumerate(filled):
        if isinstance(obj, Metric) and (field := _metric_field(obj, by_id)) is not None:
            filled[index] = by_id[obj.id] = _with_docs(obj, field)
    return filled


def _with_docs[T: (Attribute, Role, Metric)](member: T, field: _Field) -> T:
    filled: dict[str, Any] = {
        "label": member.label if member.label is not None else field.label,
        "description": member.description if member.description is not None else field.description,
        "meta": {**field.meta, **member.meta},
    }
    changes = {key: value for key, value in filled.items() if value != getattr(member, key)}
    return dataclasses.replace(member, **changes) if changes else member


def _attribute_field(attribute: Attribute, by_id: Mapping[Id, BaseObject]) -> _Field | None:
    """
    The column, calculation or relationship that `attribute` reads, as `<source>.<field>`, of a
    source of its entity, e.g. `orders.amount`, or `finance.orders.amount` in another namespace.
    """
    parts = _column_parts(attribute.expr)
    if parts is None or len(parts) < 2:
        return None
    entity = attribute.entity
    dataset, path = resolve_dataset_path(
        tuple(part.copy() for part in parts),
        entity.args["db"].copy(),
        lambda name: Id(Prefix.SOURCE, (entity, name)) in by_id,
    )
    if len(path) != 1 or Id(Prefix.SOURCE, (entity, dataset)) not in by_id:
        return None
    field = by_id.get(Id(Prefix.FIELD, (dataset, path[0])))
    return field if isinstance(field, Column | Calculation | Relationship) else None


def _role_fields(objects: Iterable[BaseObject], by_id: Mapping[Id, BaseObject]) -> dict[Id, _Field]:
    """
    By role, the first column, calculation or relationship of the role's own name, e.g. `status`,
    that a fact assigns it.
    """
    found: dict[Id, _Field] = {}
    for obj in objects:
        if not isinstance(obj, Assignment) or _column_parts(obj.expr) != (obj.role,):
            continue
        role = Id(Prefix.FIELD, (obj.constellation, obj.role))
        fact = by_id.get(fact_id(obj.constellation, obj.fact))
        if role in found or not isinstance(fact, Fact):
            continue
        field = by_id.get(Id(Prefix.FIELD, (fact.dataset, obj.role)))
        if isinstance(field, Column | Calculation | Relationship):
            found[role] = field
    return found


def _column_parts(expr: exp.Expr) -> tuple[exp.Identifier, ...] | None:
    """The names of a column `expr` is exactly, e.g. `orders` and `amount` for `orders.amount`."""
    if not isinstance(expr, exp.Column):
        return None
    parts = tuple(part for part in expr.parts if isinstance(part, exp.Identifier))
    return parts if len(parts) == len(expr.parts) else None


def _metric_field(metric: Metric, by_id: Mapping[Id, BaseObject]) -> _Field | None:
    """The field at the end of the path that `metric`, exactly `AGG(<fact>.<path>)`, reads."""
    # A path of five or more names reads as a `Dot` of a column.
    if type(metric.expr) is not exp.Agg or not isinstance(metric.expr.this, exp.Column | exp.Dot):
        return None
    paths = column_paths(metric.expr)
    if len(paths) != 1 or len(paths[0]) < 2:
        return None
    # As the compiler reads it: `a.b.c` is the fact `a`, or else the fact `b` of namespace `a`.
    fact_name, path = resolve_dataset_path(
        paths[0],
        metric.namespace.copy(),
        lambda name: fact_id(metric.constellation, name) in by_id,
    )
    fact = by_id.get(fact_id(metric.constellation, fact_name))
    if not isinstance(fact, Fact):
        return None
    table = fact.dataset
    for name in path[:-1]:
        member = by_id.get(Id(Prefix.FIELD, (table, name)))
        if isinstance(member, Attribute):
            member = _attribute_field(member, by_id)
        if not isinstance(member, Relationship):
            return None
        table = member.target
    field = by_id.get(Id(Prefix.FIELD, (table, path[-1])))
    return field if isinstance(field, Column | Calculation | Attribute) else None
