from __future__ import annotations

import pickle
import re
from collections.abc import Collection
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event

import pytest
from sqlglot import exp
from sqlglot.errors import SchemaError

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.objects.base import BaseObject, Id
from metricflow_sql.objects.constellation import Constellation, Import, Metric, Role
from metricflow_sql.objects.dataset import Calculation, Column, Parameter, Relationship, Table
from metricflow_sql.objects.entity import Attribute, Entity, KeyColumn, Source
from metricflow_sql.objects.field_selector import IncludeAll
from metricflow_sql.registry.memory import InMemoryDatasetProxy, InMemoryRegistry
from metricflow_sql.registry.type_resolver import TypeResolver
from metricflow_sql.testing import names
from metricflow_sql.testing.sql import parse_sql_with_source
from metricflow_sql.utils.sql import ref_type


@pytest.fixture
def registry() -> InMemoryRegistry:
    result = names.registry()
    result.insert(Table(name=names.table("foo"), location=exp.to_table("physical_foo")))
    result.insert(
        Column(
            dataset=names.table("foo"), name=names.name("a"), datatype=exp.DataType.build("BIGINT")
        )
    )
    result.insert(
        Column(
            dataset=names.table("foo"), name=names.name("b"), datatype=exp.DataType.build("DOUBLE")
        )
    )
    return result


def calculation(name: str, expression: str, datatype: str | None = None) -> Calculation:
    return Calculation(
        dataset=names.table("foo"),
        name=names.name(name),
        expr=parse_sql_with_source(expression, dialect="duckdb"),
        datatype=exp.DataType.build(datatype) if datatype is not None else None,
    )


def lookup(registry: InMemoryRegistry, name: str, dataset: str = "public.foo") -> exp.DataType:
    proxy = registry.get_dataset(names.table(dataset))
    assert proxy is not None
    return proxy.get_column_type(names.name(name))


def test_dependency_chain_is_lazy_and_cached(registry: InMemoryRegistry) -> None:
    # Definitions can arrive in any order. Unused, broken calculations stay untouched.
    registry.insert(calculation("d", "c * 2"))
    registry.insert(calculation("broken", "missing"))
    registry.insert(calculation("c", "a + b"))

    assert lookup(registry, "d") == exp.DataType.build("DOUBLE")

    cached = dict(registry.type_resolver._inferred_types)  # noqa: SLF001
    assert set(cached) == {
        (names.object_id("f:public:foo:c"), None),
        (names.object_id("f:public:foo:d"), None),
    }

    result = lookup(registry, "d")
    assert all(
        registry.type_resolver._inferred_types[key] is value  # noqa: SLF001
        for key, value in cached.items()
    )

    result.set("this", exp.DType.INT)
    assert lookup(registry, "d") == exp.DataType.build("DOUBLE")


def test_unexpected_error_leaves_only_that_field_unknown(
    registry: InMemoryRegistry, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # e.g. a sqlglot annotator bug on one expression must not fail fields that read it, or a publish.
    annotate = TypeResolver._annotated_expression_type  # noqa: SLF001

    def crash_on_one_field(
        resolver: TypeResolver, field: Calculation, table: exp.Table
    ) -> exp.DataType:
        if field.name == names.name("crashes"):
            raise AttributeError("'NoneType' object has no attribute 'type'")
        return annotate(resolver, field, table)

    monkeypatch.setattr(TypeResolver, "_annotated_expression_type", crash_on_one_field)
    registry.insert(calculation("crashes", "a + 1"))
    registry.insert(calculation("reads_it", "crashes"))
    registry.insert(calculation("independent", "a * 2"))

    assert lookup(registry, "crashes").this is exp.DType.UNKNOWN
    assert lookup(registry, "reads_it").this is exp.DType.UNKNOWN
    assert lookup(registry, "independent") == exp.DataType.build("BIGINT")
    assert "Could not infer the type of" in caplog.text


def test_concurrent_reads_of_the_same_calculation(monkeypatch: pytest.MonkeyPatch) -> None:
    inferring = Event()
    contended = Event()

    class PausedRegistry(InMemoryRegistry):
        def get_dataset(self, name: exp.Table) -> InMemoryDatasetProxy | None:
            # Pause the first read while the calculation is on its cycle detection path.
            inferring.set()
            assert contended.wait(5), "The second read never encountered the held resolver lock"
            return super().get_dataset(name)

    source = PausedRegistry(dialect=names.DIALECT, normalization_strategy=names.STRATEGY)
    source.insert(Table(name=names.table("foo"), location=exp.to_table("physical_foo")))
    field = calculation("c", "CAST(1 AS BIGINT)")
    source.insert(field)
    lock = source.type_resolver._lock  # noqa: SLF001

    class ObservedLock:
        def __enter__(self) -> None:
            if not lock.acquire(blocking=False):
                contended.set()
                assert lock.acquire(timeout=5)

        def __exit__(self, *exc_info: object) -> None:
            lock.release()

    monkeypatch.setattr(source.type_resolver, "_lock", ObservedLock())

    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(source.with_resolved_type, field)
        assert inferring.wait(5)
        second = source.with_resolved_type(field)
        assert second.resolved_datatype == "BIGINT"
        assert first.result().resolved_datatype == "BIGINT"


def test_registry_can_be_pickled_after_inference(registry: InMemoryRegistry) -> None:
    registry.insert(calculation("c", "a + b"))
    assert lookup(registry, "c") == exp.DataType.build("DOUBLE")
    restored = pickle.loads(pickle.dumps(registry))
    assert lookup(restored, "c") == exp.DataType.build("DOUBLE")


def test_cached_requests_skip_object_lookup() -> None:
    lookups: list[Id] = []

    class CountingRegistry(InMemoryRegistry):
        def get_objects(
            self, ids: Collection[Id], include_resolved_types: bool = False
        ) -> dict[Id, BaseObject | None]:
            lookups.extend(ids)
            return super().get_objects(ids, include_resolved_types=include_resolved_types)

    source = CountingRegistry(dialect=names.DIALECT, normalization_strategy=names.STRATEGY)
    source.insert(Table(name=names.table("foo"), location=exp.to_table("physical_foo")))
    computed = calculation("c", "CAST(1 AS INT)")
    source.insert(computed)
    source.insert(Constellation(name=names.table("base")))
    metric = Metric(
        constellation=names.table("base"),
        name=names.name("total"),
        expr=parse_sql_with_source("CAST(1 AS INT)"),
    )
    source.insert(metric)
    source.insert(
        Constellation(
            name=names.table("derived"),
            imports=[Import(constellation=names.table("base"), fields=(IncludeAll(),))],
        )
    )
    imported_id = names.object_id("f:public:derived:total")
    for field_id in (computed.id, metric.id, imported_id):
        expected = source.type_resolver.infer(field_id)
        lookups.clear()
        actual = source.type_resolver.infer(field_id)
        assert not lookups
        assert actual == expected
        actual.set("this", exp.DType.TEXT)
        assert source.type_resolver.infer(field_id) == expected

    source.insert(replace(metric, datatype=exp.DataType.build("DOUBLE")))
    assert source.type_resolver.infer(imported_id) == exp.DataType.build("DOUBLE")


def test_changing_a_dependency_invalidates_inferred_types(registry: InMemoryRegistry) -> None:
    field = calculation("c", "a")
    registry.insert(field)
    registry.insert(calculation("d", "c * 2"))

    assert lookup(registry, "d") == exp.DataType.build("BIGINT")
    cached = registry.type_resolver._inferred_types[field.id, None]  # noqa: SLF001

    registry.insert(field)
    assert registry.type_resolver._inferred_types[field.id, None] is cached  # noqa: SLF001

    registry.insert(
        Column(
            dataset=names.table("foo"), name=names.name("a"), datatype=exp.DataType.build("DOUBLE")
        )
    )
    assert lookup(registry, "d") == exp.DataType.build("DOUBLE")


def test_changing_parameter_types_invalidates_inferred_types(registry: InMemoryRegistry) -> None:
    dataset = replace(
        registry.datasets[names.table("foo")],
        parameters={names.name("factor"): Parameter(datatype=exp.DataType.build("INT"))},
    )
    registry.insert(dataset)
    registry.insert(calculation("c", ":factor"))
    registry.insert(calculation("d", "c + 1"))
    assert lookup(registry, "d") == exp.DataType.build("INT")

    registry.insert(
        replace(
            dataset,
            parameters={names.name("factor"): Parameter(datatype=exp.DataType.build("DOUBLE"))},
        )
    )
    assert lookup(registry, "d") == exp.DataType.build("DOUBLE")


def test_changing_only_the_dialect_invalidates_inferred_types(registry: InMemoryRegistry) -> None:
    field = calculation("c", "RANK() OVER (ORDER BY a)")
    registry.insert(field)
    registry.insert(calculation("d", "c"))
    assert lookup(registry, "d") == exp.DataType.build("BIGINT")

    replacement = replace(
        field, expr=parse_sql_with_source("RANK() OVER (ORDER BY a)", dialect="redshift")
    )
    # SQLGlot AST equality ignores metadata, including the source dialect.
    assert replacement == field
    registry.insert(replacement)

    assert lookup(registry, "d") == exp.DataType.build("INT")


@pytest.mark.parametrize("kind", ["calculation", "attribute"])
@pytest.mark.parametrize(
    ("expression", "path"),
    [("c + 1", ("c", "c")), ("d + 1", ("c", "d", "c"))],
)
def test_cycle_failure_cleans_up_and_allows_recovery(
    registry: InMemoryRegistry, kind: str, expression: str, path: tuple[str, ...]
) -> None:
    if kind == "attribute":
        registry.insert(Entity(name=names.table("customer"), key={}))
    fields = {
        name: (
            Attribute(
                entity=names.table("customer"),
                name=names.name(name),
                expr=parse_sql_with_source(sql),
            )
            if kind == "attribute"
            else calculation(name, sql)
        )
        for name, sql in (("c", expression), ("d", "c + 1"))
    }
    for field in fields.values():
        registry.insert(field)
    cycle = " -> ".join(fields[name].id.text() for name in path)

    with pytest.raises(SchemaError, match=re.escape(f"Type inference cycle: {cycle}")):
        registry.type_resolver.infer(fields["c"].id)

    assert not registry.type_resolver._type_path  # noqa: SLF001
    assert not registry.type_resolver._inferred_types  # noqa: SLF001

    registry.insert(replace(fields["c"], datatype=exp.DataType.build("BIGINT")))
    assert registry.type_resolver.infer(fields["d"].id) == exp.DataType.build("BIGINT")


def test_imported_metric_cycle_recovery(registry: InMemoryRegistry) -> None:
    registry.insert(Constellation(name=names.table("base")))
    registry.insert(
        Constellation(
            name=names.table("derived"),
            imports=[Import(constellation=names.table("base"), fields=(IncludeAll(),))],
        )
    )
    for name, sql in (("total", "AGG(part)"), ("part", "AGG(total)")):
        registry.insert(
            Metric(
                constellation=names.table("base"),
                name=names.name(name),
                expr=parse_sql_with_source(sql),
            )
        )
    proxy = registry.get_constellation(names.table("derived"))
    assert proxy is not None
    with pytest.raises(SchemaError, match="Type inference cycle:"):
        proxy.get_column_type(names.name("total"))
    assert not registry.type_resolver._type_path  # noqa: SLF001

    registry.insert(
        Metric(
            constellation=names.table("derived"),
            name=names.name("part"),
            expr=parse_sql_with_source("1"),
            datatype=exp.DataType.build("DOUBLE"),
        )
    )
    updated = registry.get_constellation(names.table("derived"))
    assert updated is not None
    assert updated.get_column_type(names.name("total")) == exp.DataType.build("DOUBLE")


def test_missing_definition_returns_unknown(registry: InMemoryRegistry) -> None:
    assert registry.type_resolver.infer(
        names.object_id("f:public:foo:missing")
    ) == exp.DataType.build("UNKNOWN")


def test_attribute_lookup_is_lazy_and_preserves_inputs(registry: InMemoryRegistry) -> None:
    registry.insert(Entity(name=names.table("customer"), key={}))
    registry.insert(
        Source(entity=names.table("customer"), dataset=names.table("foo"), on=exp.true())
    )
    registry.insert(calculation("c", "a + b"))
    field = Attribute(
        entity=names.table("customer"),
        name=names.name("value"),
        expr=parse_sql_with_source("foo.c + 1", dialect="duckdb"),
    )
    original = field.expr.dump()
    registry.insert(field)
    registry.insert(
        Attribute(
            entity=names.table("customer"),
            name=names.name("unused"),
            expr=parse_sql_with_source("unused"),
        )
    )
    entity = registry.get_entity(names.table("customer"))
    assert entity is not None

    result = entity.get_column_type(names.name("value"))
    assert result == exp.DataType.build("DOUBLE")
    assert set(registry.type_resolver._inferred_types) == {  # noqa: SLF001
        (names.object_id("f:public.foo:c"), None),
        (field.id, None),
    }
    assert field.expr.dump() == original
    assert field.datatype is None


@pytest.mark.parametrize("expression", ["unused", "dependent + 1"])
def test_relationship_type_tolerates_cyclic_attributes(
    registry: InMemoryRegistry, expression: str
) -> None:
    registry.insert(Entity(name=names.table("customer"), key={}))
    registry.insert(
        Source(entity=names.table("customer"), dataset=names.table("foo"), on=exp.true())
    )
    registry.insert(
        Relationship(
            dataset=names.table("foo"),
            name=names.name("customer"),
            target=names.table("customer"),
            key={},
        )
    )
    for name, sql in (("unused", expression), ("dependent", "unused + 1"), ("value", "foo.a")):
        registry.insert(
            Attribute(
                entity=names.table("customer"),
                name=names.name(name),
                expr=parse_sql_with_source(sql),
            )
        )

    assert lookup(registry, "customer").sql() == (
        'ARRAY<STRUCT("dependent" UNKNOWN, "unused" UNKNOWN, "value" BIGINT)>'
    )

    # Struct construction must not cache UNKNOWN in place of the cycle error.
    entity = registry.get_entity(names.table("customer"))
    assert entity is not None
    for name in ("unused", "dependent"):
        with pytest.raises(SchemaError, match="Type inference cycle:"):
            entity.get_column_type(names.name(name))


def test_declaring_a_missing_dependency_invalidates_unknown_type(
    registry: InMemoryRegistry,
) -> None:
    field = calculation("c", "missing + a")
    registry.insert(field)

    assert lookup(registry, "c") == exp.DataType.build("UNKNOWN")
    assert registry.type_resolver._inferred_types[field.id, None] == exp.DataType.build("UNKNOWN")  # noqa: SLF001

    registry.insert(
        Column(
            dataset=names.table("foo"),
            name=names.name("missing"),
            datatype=exp.DataType.build("INT"),
        )
    )
    assert lookup(registry, "c") == exp.DataType.build("BIGINT")


def test_inference_preserves_definitions_and_cached_types(registry: InMemoryRegistry) -> None:
    field = calculation("c", "a + b")
    original = field.expr.dump()

    declared_type = registry.dataset_fields[names.table("public.foo")][names.name("a")].datatype
    assert declared_type is not None

    original_type = declared_type.copy()
    registry.insert(field)

    inferred = registry.type_resolver.infer(field.id)
    inferred.set("this", exp.DType.INT)

    assert lookup(registry, "c") == exp.DataType.build("DOUBLE")
    assert field.datatype is None
    assert field.expr.dump() == original
    assert field.expr.parent is None
    assert all(node.type is None for node in field.expr.walk())
    assert declared_type == original_type
    assert declared_type.parent is None


def test_catalog_names_do_not_affect_inference(registry: InMemoryRegistry) -> None:
    registry.insert(calculation("c", "a + b"))
    registry.insert(calculation("d", "c * 2"))
    cluster = Cluster({"analytics": SemanticCatalog(registry)}, dialect="trino")

    assert cluster.get_column_type("analytics.public.foo", "d") == exp.DataType.build("DOUBLE")
    assert registry.type_resolver.infer(names.object_id("f:public:foo:d")) == exp.DataType.build(
        "DOUBLE"
    )


def test_bounded_types_keep_inference_identity_and_refresh_after_changes() -> None:
    registry = names.registry()
    entity = Entity(
        name=names.table("employee"),
        key={names.name("id"): KeyColumn(datatype=exp.DataType.build("INT"))},
    )
    registry.insert(entity)
    manager = Attribute(
        entity=entity.name,
        name=names.name("manager"),
        expr=exp.null(),
        datatype=ref_type(entity.name),
    )
    registry.insert(manager)
    registry.insert(Constellation(name=names.table("workforce")))
    registry.insert(
        Role(
            constellation=names.table("workforce"),
            name=names.name("employee"),
            datatype=ref_type(entity.name),
        )
    )
    workforce = registry.get_constellation(names.table("workforce"))
    assert workforce is not None

    assert workforce.get_column_type(names.name("employee")) == registry.entity_struct_type(
        entity.name
    )
    assert registry.type_resolver.infer(manager.id) == manager.datatype
    assert registry.entity_struct_type(entity.name, max_depth=2).sql("trino") == (
        'ROW("id" INTEGER, "manager" ROW("id" INTEGER, "manager" ROW("id" INTEGER)))'
    )

    registry.insert(
        replace(entity, key={names.name("id"): KeyColumn(datatype=exp.DataType.build("BIGINT"))})
    )
    assert workforce.get_column_type(names.name("employee")).sql("trino") == (
        'ROW("id" BIGINT, "manager" ROW("id" BIGINT))'
    )


def test_schema_adapters_are_reused_per_definition_dialect(registry: InMemoryRegistry) -> None:
    registry.insert(calculation("c", "a + b"))
    registry.insert(calculation("d", "c * 2"))
    registry.insert(
        replace(calculation("e", "a + 1"), expr=parse_sql_with_source("a + 1", dialect="snowflake"))
    )
    resolver = registry.type_resolver
    assert lookup(registry, "c") == exp.DataType.build("DOUBLE")
    duckdb_schema = resolver._schemas["duckdb"]  # noqa: SLF001

    assert lookup(registry, "d") == exp.DataType.build("DOUBLE")
    assert resolver._schemas["duckdb"] is duckdb_schema  # noqa: SLF001
    assert lookup(registry, "e") == exp.DataType.build("BIGINT")
    assert set(resolver._schemas) == {"duckdb", "snowflake"}  # noqa: SLF001


def test_clearing_resolver_invalidates_cached_types_and_schemas(registry: InMemoryRegistry) -> None:
    registry.insert(calculation("c", "a"))
    resolver = TypeResolver(registry)
    assert resolver.infer(names.object_id("f:public:foo:c")) == exp.DataType.build("BIGINT")

    registry.insert(
        Column(
            dataset=names.table("foo"), name=names.name("a"), datatype=exp.DataType.build("DOUBLE")
        )
    )
    resolver.clear()

    assert not resolver._inferred_types  # noqa: SLF001
    assert not resolver._schemas  # noqa: SLF001
    assert resolver.infer(names.object_id("f:public:foo:c")) == exp.DataType.build("DOUBLE")
