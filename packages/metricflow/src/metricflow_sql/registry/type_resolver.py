from __future__ import annotations

import logging
from collections.abc import Collection, Mapping
from functools import partial
from threading import RLock
from typing import cast, override

from sqlglot import Dialect, MappingSchema, exp
from sqlglot.dialects.dialect import DialectType
from sqlglot.errors import OptimizeError, SchemaError
from sqlglot.optimizer.annotate_types import TypeAnnotator, annotate_types
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.qualify_columns import qualify_outputs, quote_identifiers
from sqlglot.optimizer.resolver import Resolver
from sqlglot.optimizer.scope import find_all_in_scope, traverse_scope

from metricflow_sql.objects.base import Id, Prefix, in_namespace
from metricflow_sql.objects.constellation import Assignment, Metric, Role
from metricflow_sql.objects.dataset import Calculation, Cardinality, Column, Relationship
from metricflow_sql.objects.entity import Attribute
from metricflow_sql.registry.reference_resolution import (
    resolve_attribute_references,
    resolve_metric,
    resolve_metric_references,
)
from metricflow_sql.registry.registry import (
    DatasetProxy,
    EntityProxy,
    Registry,
    relationship_cardinality,
    relationship_target,
)
from metricflow_sql.utils.normalize import exact_identifier, resolve_name
from metricflow_sql.utils.ordered_set import OrderedSet
from metricflow_sql.utils.sql import UNKNOWN, path_names, ref_target, type_or_unknown

logger = logging.getLogger(__name__)


class TypeInferenceCycleError(SchemaError):
    """A field's inferred type depends on itself."""


class TypeResolver:
    def __init__(self, registry: Registry) -> None:
        self.registry = registry
        # Two threads inferring the same field would otherwise look like a dependency cycle.
        self._lock = RLock()
        self._inferred_types: dict[tuple[Id, exp.Table | None], exp.DataType] = {}
        self._schemas: dict[str, InferenceSchema] = {}
        self._type_path: OrderedSet[tuple[Id, exp.Table | None]] = OrderedSet()

        # Cache expanded STRUCTs separately from inferred types that name entities or datasets.
        self._expanded_types: dict[tuple[exp.Table, int], exp.DataType] = {}

    def __reduce__(self) -> tuple[type[TypeResolver], tuple[Registry]]:
        # Spawned compiler workers need their own lock and caches.
        return type(self), (self.registry,)

    def clear(self) -> None:
        with self._lock:
            self._inferred_types.clear()
            self._schemas.clear()
            self._expanded_types.clear()

    def infer(self, field_id: Id) -> exp.DataType:
        """Infer from declarations and dependencies; unsupported objects return UNKNOWN."""
        with self._lock:
            return self._infer(field_id)

    def infer_assignment(self, assignment: Assignment, dataset: exp.Table) -> exp.DataType:
        """The type of a fact's `assignment` for a role, read on its `dataset`."""
        with self._lock:
            return self._expression_type(assignment, dataset)

    def expand_type(self, datatype: exp.DataType, *, max_depth: int = 1) -> exp.DataType:
        """Expand entity and dataset types into STRUCTs: keys at depth 0, fields at depth 1.

        Nested entities and datasets consume depth; STRUCT/ARRAY containers do not.
        """
        if max_depth < 0:
            raise ValueError("max_depth must be non-negative")

        with self._lock:
            return self._expand_type(datatype, max_depth)

    def _infer(self, field_id: Id, *, constellation: exp.Table | None = None) -> exp.DataType:
        """Resolve imported roles and metrics in the constellation being queried."""
        cache_key = (field_id, constellation)
        cached = self._inferred_types.get(cache_key)
        if cached is not None:
            return cached.copy()

        # TODO: this may need to be refactored; it can lead to an N+1 problem for db registries
        field = self.registry.get_objects([field_id])[field_id]

        match field:
            case Column():
                return _declared_type(field.datatype, field.id)
            case Relationship():
                return _declared_type(self._relationship_type(field), field.id)
            case Calculation() | Attribute() | Metric() | Role():
                if field.datatype is not None:
                    return _declared_type(field.datatype, field.id)
            case None:
                # Entity keys and imported fields have no separate stored definition on this owner
                match field_id:
                    case Id(
                        prefix=Prefix.FIELD, parts=(exp.Table() as owner, exp.Identifier() as name)
                    ):
                        entity = self.registry.get_entity(owner)
                        if entity is not None and (key := entity.key.get(name)) is not None:
                            return _declared_type(key.datatype, field_id)

                        constellation_proxy = self.registry.get_constellation(owner)
                        if (
                            constellation_proxy is not None
                            and (member := constellation_proxy.get_column(name)) is not None
                        ):
                            inferred = self._infer(member.id, constellation=owner)
                            self._inferred_types[cache_key] = inferred.copy()
                            return inferred

                return UNKNOWN.copy()
            case _:
                return UNKNOWN.copy()

        match field:
            case Metric() | Role():
                table = constellation = constellation or field.constellation
            case Calculation():
                table = field.dataset
            case Attribute():
                table = field.entity

        # Imports can give one definition several names; detect cycles by its resolved identity.
        cycle_key = (field.id, constellation)
        if cycle_key in self._type_path:
            path = list(self._type_path)
            start = path.index(cycle_key)
            cycle = (*path[start:], cycle_key)
            names = " -> ".join(item.text() for item, _ in cycle)
            raise TypeInferenceCycleError(f"Type inference cycle: {names}")

        self._type_path.add(cycle_key)
        try:
            if isinstance(field, Role):
                inferred = self._role_type(field, table)
            else:
                inferred = self._expression_type(field, table)
            self._inferred_types[cache_key] = inferred
            return inferred.copy()
        finally:
            self._type_path.discard(cycle_key)

    def _relationship_type(self, relationship: Relationship) -> exp.DataType:
        """REF for many-to-one, e.g. `REF(customer)`, ARRAY of REFs for one-to-many."""
        target = relationship_target(self.registry, relationship)
        cardinality = relationship_cardinality(relationship, target, self.registry.dialect)
        if cardinality is Cardinality.MANY_TO_ONE:
            return relationship.datatype
        return exp.DataType(this=exp.DType.ARRAY, expressions=[relationship.datatype], nested=True)

    def _expand_type(self, datatype: exp.DataType, depth: int) -> exp.DataType:
        def expand(node: exp.Expr) -> exp.Expr:
            if isinstance(node, exp.DataType) and (target := ref_target(node)) is not None:
                # At the depth limit, include keys but don't expand entity/dataset-valued keys
                return self._struct_type(target, depth) if depth >= 0 else UNKNOWN.copy()

            return node

        return cast(exp.DataType, datatype.transform(expand))

    def _struct_type(self, target: exp.Table, depth: int) -> exp.DataType:
        cached = self._expanded_types.get((target, depth))
        if cached is not None:
            return cached.copy()

        names: Collection[exp.Identifier]
        entity = self.registry.get_entity(target)

        if entity is not None:
            fields: dict[exp.Identifier, exp.DataType] = {
                name: _declared_type(key.datatype, Id(Prefix.FIELD, (target, name)))
                for name, key in entity.key.items()
            }
            names = sorted(entity.column_names(), key=lambda name: name.name) if depth else ()
        elif (dataset := self.registry.get_dataset(target)) is not None:
            # Key-condition parameters bind predicates; they aren't fields of the target's rows.
            fields = {}
            if depth:
                names = sorted(dataset.column_names(), key=lambda name: name.name)
            else:
                names = dataset.primary_key.fields() if dataset.primary_key else ()
        elif (constellation := self.registry.get_constellation(target)) is not None:
            # A constellation has no key: its roles and metrics, read through a relationship.
            fields = {}
            names = (
                sorted(constellation.column_names(), key=lambda name: name.name) if depth else ()
            )
        else:
            return UNKNOWN.copy()

        for name in names:
            if name in fields:
                continue  # The key takes precedence over an attribute of the same name.
            try:
                fields[name] = self.infer(Id(Prefix.FIELD, (target, name)))
            except (SchemaError, OptimizeError):
                # A cycle or a missing source only makes this member unknown.
                fields[name] = UNKNOWN.copy()

        datatype = (
            exp.DataType(
                this=exp.DType.STRUCT,
                expressions=[
                    exp.ColumnDef(this=name.copy(), kind=self._expand_type(kind, depth - 1))
                    for name, kind in fields.items()
                ],
            )
            if fields
            else UNKNOWN.copy()
        )
        self._expanded_types[target.copy(), depth] = datatype
        return datatype.copy()

    def _role_type(self, role: Role, table: exp.Table) -> exp.DataType:
        constellation = self.registry.get_constellation(table)
        if constellation is None:
            return UNKNOWN.copy()

        previous = None
        mixed_kinds: set[exp.DType] = set()
        for name in constellation.fact_names():
            assignment = constellation.get_assignment(name, role.name)
            if assignment is None:
                continue
            fact = constellation.get_fact(name)
            assert fact is not None
            try:
                datatype = self._expression_type(assignment, fact.dataset)
            except (SchemaError, OptimizeError):
                return UNKNOWN.copy()
            if any(
                t.is_type(exp.DType.UNKNOWN, exp.DType.NULL)
                for t in datatype.find_all(exp.DataType)
            ):
                return UNKNOWN.copy()
            if previous is not None and previous != datatype:
                pair = {previous.this, datatype.this}
                if not (pair <= exp.DataType.NUMERIC_TYPES or pair <= exp.DataType.TEXT_TYPES):
                    return UNKNOWN.copy()
                # A rule between type names cannot account for length, scale or other modifiers.
                if previous != previous.this.into_expr() or datatype != datatype.this.into_expr():
                    return UNKNOWN.copy()
                mixed_kinds.update(pair)
            previous = datatype

        if not mixed_kinds:
            return type_or_unknown(previous)

        dialect = Dialect.get_or_raise(self.registry.dialect)
        rules = dialect.COERCES_TO or TypeAnnotator.COERCES_TO
        # Choose an assigned type that every fact can produce, independent of fact order.
        candidates = mixed_kinds.copy()
        for kind in mixed_kinds:
            candidates.intersection_update({kind, *rules.get(kind, ())})
        return candidates.pop().into_expr() if len(candidates) == 1 else UNKNOWN.copy()

    def _expression_type(
        self, field: Calculation | Attribute | Metric | Assignment, table: exp.Table
    ) -> exp.DataType:
        try:
            return self._annotated_expression_type(field, table)
        except (SchemaError, OptimizeError):
            # Cycles and invalid definitions are the callers' to report.
            raise
        except Exception:
            # A sqlglot bug typing one expression must not fail the fields that read it, or a publish.
            logger.warning("Could not infer the type of %s", field.id.text(), exc_info=True)
            return UNKNOWN.copy()

    def _annotated_expression_type(
        self, field: Calculation | Attribute | Metric | Assignment, table: exp.Table
    ) -> exp.DataType:
        dialect = str(field.expr.meta.get("dialect") or self.registry.dialect)
        schema = self._schemas.get(dialect)
        if schema is None:
            schema = self._schemas[dialect] = InferenceSchema(self, dialect)

        qualified = qualify(
            schema.query_for(field, table),
            schema=schema,
            dialect=dialect,
            validate_qualify_columns=False,
            allow_partial_qualification=True,
        )

        metadata = {
            **schema.dialect.EXPRESSION_METADATA,
            exp.Dot: {"annotator": self._annotate_dot},
            exp.Per: {"annotator": self._annotate_per},
        }
        match field:
            case Calculation() | Assignment() if qualified.find(exp.Placeholder) is not None:
                dataset = self.registry.get_dataset(table)
                assert dataset is not None

                metadata[exp.Placeholder] = {
                    "annotator": partial(
                        self._annotate_placeholder,
                        parameter_types={
                            name.name: parameter.datatype
                            for name, parameter in dataset.parameters.items()
                        },
                    )
                }
            case Metric():
                metadata[exp.Agg] = {
                    "annotator": partial(self._annotate_agg, metric=field, constellation=table)
                }

        annotated = annotate_types(qualified, schema=schema, expression_metadata=metadata)
        return type_or_unknown(annotated.selects[0].type)

    @staticmethod
    def _annotate_placeholder(
        annotator: TypeAnnotator,
        expression: exp.Placeholder,
        *,
        parameter_types: Mapping[str, exp.DataType | None],
    ) -> exp.Placeholder:
        """Use declared parameter types; do not infer types from default values."""
        name = resolve_name(expression.name, parameter_types)
        datatype = type_or_unknown(parameter_types.get(name) if name is not None else None)
        annotator._set_type(expression, datatype)  # noqa: SLF001 - sqlglot's annotator hook API
        return expression

    def _annotate_agg(
        self,
        annotator: TypeAnnotator,
        expression: exp.Agg,
        *,
        metric: Metric,
        constellation: exp.Table,
    ) -> exp.Agg:
        """AGG preserves its dataset calculation's type, or resolves a composed metric."""
        datatype = type_or_unknown(expression.this.type)
        match expression.this:
            case exp.Identifier() as name:
                queried = self.registry.get_constellation(constellation)
                if queried is not None:
                    dependency = resolve_metric(self.registry, queried, name, metric.constellation)
                    if dependency is not None:
                        datatype = self._infer(dependency.id, constellation=constellation)

        annotator._set_type(expression, datatype)  # noqa: SLF001
        return expression

    @staticmethod
    def _annotate_per(annotator: TypeAnnotator, expression: exp.Per) -> exp.Per:
        """PER keeps the type of the aggregate it computes per its columns."""
        return annotator._annotate_by_args(expression, "this")  # noqa: SLF001

    def _annotate_dot(self, annotator: TypeAnnotator, expression: exp.Expr) -> exp.Expr:
        """Resolve one relationship member; SQLGlot handles ordinary struct access."""
        match expression:
            case exp.Dot(expression=exp.Identifier() as member):
                # Through a one-to-many relationship, a path reads each row's field, e.g. in AGG.
                datatype = expression.this.type
                if datatype is not None and datatype.is_type(exp.DType.ARRAY):
                    datatype = datatype.expressions[0] if datatype.expressions else None
                target = ref_target(datatype)
                if target is not None:
                    datatype = self.infer(Id(Prefix.FIELD, (target, exact_identifier(member.name))))
                    annotator._set_type(expression, datatype)  # noqa: SLF001
                    return expression

        annotator.dialect.EXPRESSION_METADATA[exp.Dot]["annotator"](annotator, expression)
        return expression


class InferenceSchema(MappingSchema):
    def __init__(self, resolver: TypeResolver, dialect: str) -> None:
        super().__init__(dialect=dialect, normalize=False)

        self.resolver = resolver
        self._tables: set[exp.Table] = set()

    def query_for(
        self, field: Calculation | Attribute | Metric | Assignment, owner: exp.Table
    ) -> exp.Select:
        registry = self.resolver.registry
        proxy: DatasetProxy | EntityProxy | None
        entity = None

        match field:
            case Metric():
                return self._metric_query(field, owner)
            case Calculation() | Assignment():
                proxy = registry.get_dataset(owner)
            case Attribute():
                proxy = entity = registry.get_entity(owner)

        if proxy is None:
            raise SchemaError(f"Unknown inference scope: {owner.sql(registry.dialect)}")

        expression = field.expr.copy()

        references = (
            list(resolve_attribute_references(entity.name, expression, entity.get_source))
            if entity is not None
            else []
        )
        table = self.table_for(proxy, keys=entity.key if entity is not None else ())
        query = exp.select(expression, copy=False).from_(table, copy=False)

        if entity is not None:
            local_column_ids = _local_column_ids(query, self)

            # Bare names belong to the entity, even if a source also has that field
            for column in find_all_in_scope(query, exp.Column):
                if not column.table:
                    column.set("table", owner.this.copy())
                    column.set("db", owner.args["db"].copy())

            sources: set[exp.Table] = set()
            for reference in references:
                # Leave columns bound by a subquery's own sources alone, e.g. q.profile.city.
                if id(reference.column.find(exp.Column)) in local_column_ids:
                    continue

                if reference.source is not None:
                    table = reference.source.dataset
                    path = reference.path

                    if table not in sources:
                        dataset = registry.get_dataset(table)
                        if dataset is None:
                            raise SchemaError(
                                f"Unknown inference scope: {table.sql(registry.dialect)}"
                            )

                        sources.add(table)
                        query.join(self.table_for(dataset), join_type="CROSS", copy=False)
                else:
                    # profile.city can name a sibling attribute even if a source has profile too.
                    path = path_names(reference.column)
                    if entity.get_column(path[0]) is None and path[0] not in entity.key:
                        continue

                    table = owner

                # COUNT(people.*) needs its source registered, but has no field path to rebuild.
                if reference.column.is_star:
                    continue

                # Bind the column before struct access: ns.people.profile.city
                # means (people.profile).city, not a four-part SQL column name.
                reference.column.replace(_field_access(table, path))

        return query

    def _metric_query(self, metric: Metric, constellation: exp.Table) -> exp.Select:
        query = exp.select(metric.expr.copy(), copy=False)

        # Replace the Column argument in AGG(metric) with the enclosed Identifier to avoid
        # qualification issues. The AGG annotator resolves it in the queried constellation,
        # including overrides of imported dependencies.
        for aggregate in find_all_in_scope(query, exp.Agg):
            match aggregate.this:
                case exp.Column(table="") as column:
                    aggregate.set("this", column.this.copy())

        sources: set[exp.Table] = set()
        registry = self.resolver.registry
        queried = registry.get_constellation(constellation)
        for reference, fact_name, members in list(
            resolve_metric_references(
                metric,
                query,
                lambda name: queried is not None and queried.get_fact(name) is not None,
            )
        ):
            fact = queried.get_fact(fact_name) if queried is not None else None
            if fact is None or (dataset := registry.get_dataset(fact.dataset)) is None:
                continue
            table = fact.dataset

            if table not in sources:
                source = self.table_for(dataset)

                if not sources:
                    query.from_(source, copy=False)
                else:
                    query.join(source, join_type="CROSS", copy=False)

                sources.add(table)

            if not reference.is_star:
                reference.replace(_field_access(table, members))

        return query

    def table_for(
        self, proxy: DatasetProxy | EntityProxy, *, keys: Collection[exp.Identifier] = ()
    ) -> exp.Table:
        name = proxy.name
        if name not in self._tables:
            self.add_table(name, [column.name for column in (*proxy.column_names(), *keys)])
            self._tables.add(name)

        return name.copy()

    @override
    def column_names(
        self,
        table: exp.Table | str,
        only_visible: bool = False,
        dialect: DialectType = None,
        normalize: bool | None = None,
    ) -> list[str]:
        columns = super().column_names(table, only_visible, dialect, normalize)
        if columns:
            return columns

        # A subquery can read a dataset before inference has visited any of its fields.
        source = exp.to_table(table, dialect=dialect or self.dialect, copy=False)
        if source.db and not source.catalog and isinstance(source.this, exp.Identifier):
            name = quote_identifiers(
                exp.table_(source.this.copy(), db=source.args["db"].copy()),
                dialect=self.resolver.registry.dialect,
            )
            if (dataset := self.resolver.registry.get_dataset(name)) is not None:
                self.table_for(dataset)
                return super().column_names(table, only_visible, dialect, normalize)
        return columns

    @override
    def get_column_type(
        self,
        table: exp.Table | str,
        column: exp.Column | str,
        dialect: DialectType = None,
        normalize: bool | None = None,
    ) -> exp.DataType:
        table = exp.to_table(table, dialect=self.dialect, copy=False)
        db = table.args.get("db")
        if db is None:
            return UNKNOWN.copy()
        owner = quote_identifiers(
            exp.table_(table.this, db=db), dialect=self.resolver.registry.dialect
        )
        return self.resolver.infer(Id(Prefix.FIELD, (owner, exact_identifier(column))))


def qualify_references(datatype: exp.DataType, namespace: exp.Identifier) -> None:
    """Qualify REF targets in place using the declaring field's namespace."""
    for node in datatype.find_all(exp.DataType):
        if (target := ref_target(node)) is not None:
            node.set("expressions", [in_namespace(target, namespace)])


def _declared_type(datatype: exp.DataType | None, field_id: Id) -> exp.DataType:
    """Qualify unqualified REF(employee) types using the declaring field's namespace."""
    resolved = type_or_unknown(datatype)
    if (namespace := field_id.parts[0].args.get("db")) is not None:
        qualify_references(resolved, namespace)
    return resolved


def _field_access(table: exp.Table, path: tuple[exp.Identifier, ...]) -> exp.Expr:
    """Bind a source column before traversing its relationship or struct fields."""
    access: exp.Expr = exp.column(
        path[0].copy(), table=table.this.copy(), db=table.args["db"].copy()
    )
    for member in path[1:]:
        access = exp.Dot(this=access, expression=member.copy())
    return access


def _local_column_ids(query: exp.Select, schema: MappingSchema) -> set[int]:
    """Return the ids of columns in query's subqueries that resolve to a local source.

    In (SELECT profile.city FROM (...) q), profile can be a local struct column. The outer
    query is skipped, but scope.columns also includes references from correlated subqueries.
    """
    local_column_ids: set[int] = set()
    for scope in traverse_scope(query):
        if scope.expression is query:
            continue
        # Apply CTE/derived-table column aliases before their parent inspects them.
        if scope.outer_columns:
            qualify_outputs(scope, schema.dialect)
        resolver = Resolver(scope, schema)
        for column in scope.columns:
            if column.parts[0].name in resolver.all_columns:
                local_column_ids.add(id(column))

    return local_column_ids
