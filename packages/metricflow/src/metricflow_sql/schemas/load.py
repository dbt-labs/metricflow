from __future__ import annotations

import functools
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any, assert_never

import msgspec
from sqlglot import exp
from sqlglot.dialects.dialect import NormalizationStrategy

from metricflow_sql.objects.base import (
    DEFAULT_NAMESPACE,
    BaseObject,
    Id,
    Permission,
    Prefix,
    apply_mask,
    in_namespace,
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
    Cardinality,
    Column,
    DatasetKey,
    KeyCondition,
    KeyParameter,
    Parameter,
    Relationship,
    Table,
    View,
)
from metricflow_sql.objects.document_index import DocumentIndex
from metricflow_sql.objects.entity import Attribute, Entity, KeyColumn, Source
from metricflow_sql.objects.field_selector import FieldSelector, field_selector_from_str
from metricflow_sql.objects.wiki import Page
from metricflow_sql.schemas import v1
from metricflow_sql.schemas.expand import AllFields, ImpliedRole, NamedField, Shorthand, expand
from metricflow_sql.utils.normalize import read_identifier, read_table, strategy_of
from metricflow_sql.utils.sql import parse_sql_with_source, ref_target

logger = logging.getLogger(__name__)

# Versioned fragment types, discriminated by the `schema_version` tag field.
# Add future versions here, e.g. `Fragment = v1.Fragment | v2.Fragment`.
Fragment = v1.Fragment


def _field_selectors(
    fields: str | list[str], name: Callable[[str], exp.Identifier]
) -> tuple[FieldSelector, ...]:
    """
    Parses an import's `fields`, one rule or a list of them, e.g. `['*', '!refunds']`, naming
    fields by `name`.
    """
    match fields:
        case str():
            return (field_selector_from_str(fields, name),)
        case _:
            return tuple(field_selector_from_str(text, name) for text in fields)


class _Kind(Enum):
    OBJECT = auto()
    # A dataset's column or calculation, whose mask can read the dataset's other fields.
    FIELD = auto()
    # An attribute, metric or role, whose mask is applied where only its own value is at hand.
    VALUE = auto()
    # A relationship has no value of its own to mask.
    RELATIONSHIP = auto()


def _check_permissions(
    permissions: tuple[Permission, ...], kind: _Kind, where: str, name: exp.Identifier
) -> tuple[Permission, ...]:
    for permission in permissions:
        if permission.mask is not None and kind not in (_Kind.FIELD, _Kind.VALUE):
            raise ValueError(f"{where}: `mask` is only for fields other than relationships")
        if permission.mask is not None and kind is _Kind.VALUE:
            try:
                apply_mask(permission.mask, name, exp.null())
            except ValueError as error:
                raise ValueError(f"{where}: {error}") from error
        for key, value in (("where", permission.where), ("having", permission.having)):
            if value is not None and kind is not _Kind.OBJECT:
                raise ValueError(
                    f"{where}: `{key}` is only for datasets, entities and constellations"
                )
    return permissions


@dataclass(frozen=True)
class Loader:
    """
    Loads fragments into objects, whose names are normalized by `normalization_strategy`, the
    registry's, else by the fragment dialect's own, e.g. `LOWERCASE` for postgres.

    `policies` are the bundle's, by name, as `load_policies` loads each fragment's; a fragment's
    own are available to it either way.
    """

    normalization_strategy: NormalizationStrategy | None = None
    policies: Mapping[str, tuple[Permission, ...]] = field(default_factory=dict)

    def load_policies(self, fragment: Fragment) -> dict[str, tuple[Permission, ...]]:
        match fragment:
            case v1.Fragment():
                return {
                    policy.name: self._permissions(fragment, policy.permissions)
                    for policy in fragment.policies
                }
            case _:
                assert_never(fragment)

    def _permissions(
        self, fragment: v1.Fragment, permissions: list[v1.Permission]
    ) -> tuple[Permission, ...]:
        strategy = self.normalization_strategy or strategy_of(fragment.dialect)

        def sql(text: str | None) -> exp.Expr | None:
            if text is None:
                return None
            return parse_sql_with_source(
                text, dialect=fragment.dialect, normalization_strategy=strategy
            )

        return tuple(
            Permission(
                groups=tuple(permission.groups),
                where=sql(permission.where),
                having=sql(permission.having),
                mask=sql(permission.mask),
            )
            for permission in permissions
        )

    def load_dict(self, fragment: dict[str, Any]) -> list[BaseObject]:
        return self.load(msgspec.convert(fragment, Fragment))

    def load(self, fragment: Fragment) -> list[BaseObject]:
        """A self-contained fragment's objects, with its shorthand expanded (see `expand`)."""
        return expand(self.load_declared(fragment))

    def load_declared(self, fragment: Fragment) -> list[BaseObject | Shorthand]:
        """
        A fragment's objects and its shorthand, which `expand` fills in once every fragment of a
        bundle is loaded and merged, as `load_bundle` does.
        """
        match fragment:
            case v1.Fragment():
                return self.load_v1(fragment)
            case _:
                assert_never(fragment)

    def load_v1(self, fragment: v1.Fragment) -> list[BaseObject | Shorthand]:
        objects: list[BaseObject | Shorthand] = []
        dialect = fragment.dialect
        strategy = self.normalization_strategy or strategy_of(dialect)

        def n(text: str) -> exp.Identifier:
            return read_identifier(text, dialect, strategy)

        def reference(text: str, referrer: exp.Table) -> exp.Table:
            return in_namespace(read_table(text, dialect, strategy), referrer.args["db"])

        default_namespace = n(DEFAULT_NAMESPACE)

        def table(text: str) -> exp.Table:
            return in_namespace(read_table(text, dialect, strategy), default_namespace)

        def sql(text: str) -> exp.Expr:
            """An expression, whose names are normalized."""
            return parse_sql_with_source(text, dialect=dialect, normalization_strategy=strategy)

        policies = {**self.load_policies(fragment), **self.policies}

        def source_field(entity: exp.Table, source: exp.Table, field: exp.Identifier) -> Attribute:
            """
            The attribute of `entity` reading `field` of its source, `source` as the entity names
            it, e.g. `orders.amount`.
            """
            db = source.args.get("db")
            column = exp.column(field.copy(), table=source.this.copy(), db=db and db.copy())
            # Parsed from its text, as a fragment's own expressions are, to keep their source.
            return Attribute(entity=entity, name=field.copy(), expr=sql(column.sql(dialect)))

        def field_where(owner: exp.Table, name: str) -> str:
            return f"`{owner.sql(dialect)}.{n(name).sql(dialect)}`"

        def permissions(
            governed: v1.Governed, kind: _Kind, owner: exp.Table, field: str | None = None
        ) -> tuple[Permission, ...]:
            name = n(field) if field is not None else owner.this
            where = f"`{owner.sql(dialect)}`" if field is None else field_where(owner, field)
            if governed.policy is None:
                own = self._permissions(fragment, governed.permissions or [])
            elif governed.policy in policies:
                own = policies[governed.policy]
            else:
                raise ValueError(f"{where}: Unknown policy '{governed.policy}'")
            return _check_permissions(own, kind, where, name)

        def build_datatype(datatype: str | None) -> exp.DataType | None:
            """Parse a datatype, including REF targets normalized as registry names."""
            if datatype is None:
                return None
            return parse_sql_with_source(
                datatype, dialect=dialect, into=exp.DataType, normalization_strategy=strategy
            )

        def build_key(key: list[str | v1.KeyCondition]) -> DatasetKey:
            """
            Builds a dataset's key. It's validated against the dataset's fields once every
            fragment's are merged, as several fragments can contribute to one dataset.
            """
            parts: list[exp.Identifier | KeyCondition] = []
            for part in key:
                match part:
                    case str():
                        parts.append(n(part))
                    case v1.KeyCondition():
                        on = sql(part.on)
                        # In order of appearance, e.g. `:start <= :as_of` gives start, as_of,
                        # normalized like other names, e.g. `:as_of` names snowflake's `AS_OF`.
                        placeholders = dict.fromkeys(
                            n(placeholder.name) for placeholder in on.find_all(exp.Placeholder)
                        )
                        if not placeholders:
                            raise ValueError(
                                f"Dataset key condition {on.sql(dialect)!r} needs a bound placeholder. "
                                "Combine the bound equality and row filter in one condition, "
                                "for example: sfid = :lookup_sfid AND active."
                            )
                        if part.params is None:
                            parameters = {name: KeyParameter() for name in placeholders}
                        else:
                            parameters = {
                                n(param.name): KeyParameter(datatype=build_datatype(param.datatype))
                                for param in part.params
                            }
                            if parameters.keys() != placeholders.keys() or len(parameters) != len(
                                part.params
                            ):
                                raise ValueError(
                                    f"Dataset key condition {on.sql(dialect)!r}: params must name "
                                    f"each placeholder exactly once. Expected "
                                    f"{sorted(name.name for name in placeholders)}, got "
                                    f"{[n(param.name).name for param in part.params]}."
                                )
                        parts.append(KeyCondition(on=on, parameters=parameters))
                    case _:
                        assert_never(part)
            built = DatasetKey(parts=tuple(parts))
            names = built.names()
            if len(set(names)) != len(names):
                raise ValueError(
                    f"A key's fields and placeholders need distinct names, got "
                    f"{[name.name for name in names]}"
                )
            return built

        def build_dataset(dataset: v1.Dataset) -> Table | View:
            name = table(dataset.name)
            source = dataset.source
            assert source is not None
            dataset_permissions = permissions(dataset, _Kind.OBJECT, name)
            parameters = {
                n(parameter.name): Parameter(
                    datatype=build_datatype(parameter.datatype),
                    # YAML reads `default: NULL` as null.
                    default=(
                        None
                        if parameter.default is msgspec.UNSET
                        else sql("NULL" if parameter.default is None else parameter.default)
                    ),
                )
                for parameter in dataset.parameters
            }
            location = None
            if source.type != "sql":
                assert source.location is not None
                location = parse_sql_with_source(
                    source.location,
                    dialect=dialect,
                    into=exp.Table,
                    normalization_strategy=strategy,
                )
            declared = dataset.primary_key or dataset.key
            primary_key = build_key(declared) if declared else None
            unique_keys = tuple(build_key(parts) for parts in dataset.unique_keys)
            key_names = [
                frozenset(key.names())
                for key in (*((primary_key,) if primary_key else ()), *unique_keys)
            ]
            if len(set(key_names)) != len(key_names):
                raise ValueError(
                    f"Dataset '{name.sql(dialect)}' has two keys with the same fields and "
                    "placeholders"
                )
            if location is None:
                assert source.sql is not None
                view = View(
                    name=name,
                    sql=source.sql,
                    dialect=dialect,
                    parameters=parameters,
                    primary_key=primary_key,
                    unique_keys=unique_keys,
                    label=dataset.label,
                    description=dataset.description,
                    meta=dataset.meta,
                    permissions=dataset_permissions,
                )
                # Render once with the defaults, so a broken template fails at load.
                view.from_({})
                return view
            return Table(
                name=name,
                location=location,
                parameters=parameters,
                primary_key=primary_key,
                unique_keys=unique_keys,
                label=dataset.label,
                description=dataset.description,
                meta=dataset.meta,
                permissions=dataset_permissions,
            )

        for dataset in fragment.datasets:
            name = table(dataset.name)
            # Without a source, the dataset only extends one another fragment defines.
            if dataset.source is None:
                if dataset.parameters:
                    raise ValueError(
                        f"Dataset '{name.sql(dialect)}' declares parameters but no source"
                    )
                if dataset.primary_key or dataset.key or dataset.unique_keys:
                    raise ValueError(f"Dataset '{name.sql(dialect)}' declares a key but no source")
                if dataset.permissions or dataset.policy:
                    raise ValueError(
                        f"Dataset '{name.sql(dialect)}' declares permissions but no source"
                    )
            else:
                objects.append(build_dataset(dataset))
            objects.extend(
                Column(
                    dataset=name,
                    name=n(column.name),
                    datatype=build_datatype(column.datatype),
                    label=column.label,
                    description=column.description,
                    meta=column.meta,
                    permissions=permissions(column, _Kind.FIELD, name, column.name),
                )
                for column in (dataset.source.columns if dataset.source else [])
            )
            objects.extend(
                Calculation(
                    dataset=name,
                    name=n(calculation.name),
                    expr=sql(calculation.expr),
                    datatype=build_datatype(calculation.datatype),
                    label=calculation.label,
                    description=calculation.description,
                    meta=calculation.meta,
                    permissions=permissions(calculation, _Kind.FIELD, name, calculation.name),
                )
                for calculation in dataset.calculations
            )
            objects.extend(
                Relationship(
                    dataset=name,
                    name=n(relationship.name),
                    target=reference(relationship.target, name),
                    key={
                        n(key_column.name): sql(key_column.expr) for key_column in relationship.key
                    },
                    cardinality=(
                        Cardinality(relationship.cardinality) if relationship.cardinality else None
                    ),
                    always_matches=relationship.always_matches,
                    label=relationship.label,
                    description=relationship.description,
                    meta=relationship.meta,
                    permissions=permissions(
                        relationship, _Kind.RELATIONSHIP, name, relationship.name
                    ),
                )
                for relationship in dataset.relationships
            )

        for entity in fragment.entities:
            name = table(entity.name)
            objects.append(
                Entity(
                    name=name,
                    key={
                        n(key_column.name): KeyColumn(
                            datatype=build_datatype(key_column.datatype),
                            optional=key_column.optional,
                        )
                        for key_column in entity.key
                    },
                    label=entity.label,
                    description=entity.description,
                    meta=entity.meta,
                    permissions=permissions(entity, _Kind.OBJECT, name),
                    primary_source=(
                        None
                        if entity.primary_source is None
                        else reference(entity.primary_source, name)
                    ),
                )
            )
            objects.extend(
                Source(
                    dataset=reference(source.dataset, name),
                    entity=name,
                    on=sql(source.on),
                    meta=source.meta,
                )
                for source in entity.sources
            )
            rules = [rule for rule in entity.attributes if isinstance(rule, str)]
            # Where among the rules `*` stands; only exclusions imply it, as in an import.
            star = (
                rules.index("*")
                if "*" in rules
                else 0
                if rules and all(rule.startswith("!") for rule in rules)
                else None
            )
            for attribute in entity.attributes:
                match attribute:
                    case v1.Attribute():
                        objects.append(
                            Attribute(
                                entity=name,
                                name=n(attribute.name),
                                expr=sql(attribute.expr),
                                datatype=build_datatype(attribute.datatype),
                                label=attribute.label,
                                description=attribute.description,
                                meta=attribute.meta,
                                permissions=permissions(
                                    attribute, _Kind.VALUE, name, attribute.name
                                ),
                            )
                        )
                    # An entity reading fields by name has one source, as the fragment checks.
                    case str() if rules.index(attribute) == star:
                        source = entity.sources[0].dataset
                        objects.append(
                            AllFields(
                                entity=name,
                                dataset=reference(source, name),
                                excluded=frozenset(
                                    n(rule[1:]) for rule in rules if rule.startswith("!")
                                ),
                                attribute=functools.partial(
                                    source_field, name, read_table(source, dialect, strategy)
                                ),
                            )
                        )
                    case str() if attribute != "*" and not attribute.startswith("!"):
                        source = entity.sources[0].dataset
                        named = source_field(
                            name, read_table(source, dialect, strategy), n(attribute)
                        )
                        objects.append(named)
                        objects.append(
                            NamedField(
                                attribute=named.id,
                                field=Id(Prefix.FIELD, (reference(source, name), named.name)),
                            )
                        )

        for constellation in fragment.constellations:
            name = table(constellation.name)
            objects.append(
                Constellation(
                    name=name,
                    label=constellation.label,
                    description=constellation.description,
                    meta=constellation.meta,
                    imports=[
                        Import(
                            constellation=reference(import_.constellation, name),
                            fields=_field_selectors(import_.fields, n),
                        )
                        for import_ in constellation.imports
                    ],
                    permissions=permissions(constellation, _Kind.OBJECT, name),
                )
            )
            objects.extend(
                Role(
                    constellation=name,
                    name=n(role.name),
                    datatype=build_datatype(role.datatype),
                    label=role.label,
                    description=role.description,
                    meta=role.meta,
                    permissions=permissions(
                        role,
                        _Kind.RELATIONSHIP
                        if ref_target(build_datatype(role.datatype))
                        else _Kind.VALUE,
                        name,
                        role.name,
                    ),
                )
                for role in constellation.roles
            )
            objects.extend(
                Metric(
                    constellation=name,
                    name=n(metric.name),
                    expr=sql(metric.expr),
                    datatype=build_datatype(metric.datatype),
                    label=metric.label,
                    description=metric.description,
                    meta=metric.meta,
                    permissions=permissions(metric, _Kind.VALUE, name, metric.name),
                )
                for metric in constellation.metrics
            )
            for constellation_fact in constellation.facts:
                assigned = reference(constellation_fact.dataset, name)
                # An alias belongs to the constellation, so it's in the constellation's namespace.
                fact_name = (
                    assigned
                    if constellation_fact.alias is None
                    else exp.table_(n(constellation_fact.alias), db=name.args["db"].copy())
                )
                # Metrics can read a fact even when it has no roles.
                objects.append(
                    Fact(
                        constellation=name,
                        name=fact_name,
                        dataset=assigned,
                        meta=constellation_fact.meta,
                    )
                )
                for assignment in constellation_fact.roles:
                    match assignment:
                        case v1.Assignment():
                            objects.append(
                                Assignment(
                                    constellation=name,
                                    fact=fact_name,
                                    role=n(assignment.name),
                                    expr=sql(assignment.expr),
                                    label=assignment.label,
                                    description=assignment.description,
                                    meta=assignment.meta,
                                )
                            )
                        case str():
                            role = n(assignment)
                            objects.append(
                                Assignment(
                                    constellation=name,
                                    fact=fact_name,
                                    role=role,
                                    expr=sql(exp.column(role.copy()).sql(dialect)),
                                )
                            )
                            objects.append(ImpliedRole(Role(constellation=name, name=role.copy())))

        for page in fragment.pages:
            # A `Bundle` reads a page's file into its `content`, and names the page; a `content`
            # page always has a name.
            if page.content is None or page.name is None:
                raise ValueError(
                    f"Page at `{page.path}` has its content in a file; load it through a `Bundle`"
                )
            objects.append(
                Page(
                    name=page.name,
                    content=page.content,
                    dialect=dialect,
                    normalization_strategy=strategy,
                    label=page.label,
                    description=page.description,
                    meta=page.meta,
                )
            )

        objects.extend(
            DocumentIndex(
                dataset=table(index.source),
                document_id=None if index.id is None else n(index.id),
                title=n(index.title),
                content=n(index.content),
                url=n(index.url),
                label=index.label,
                description=index.description,
                meta=index.meta,
            )
            for index in fragment.indexes
        )
        return objects
