from __future__ import annotations

import logging

import pytest
from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import NormalizationStrategy

from metricflow_sql.testing import names
from metricflow_sql.testing.sql import parse_sql_with_source
from metricflow_sql.utils.normalize import read_table
from metricflow_sql.utils.sql import (
    column_paths,
    get_groupings,
    is_aggregate_expression,
    nest_clauses,
    normalize_group,
    ref_target,
    ref_type,
)
from metricflow_sql.utils.sql import parse_sql_with_source as parse_with_strategy

logger = logging.getLogger(__name__)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("42 + price", []),
        ("t.price", [("t", "price")]),
        ("catalog.schema.t.price", [("catalog", "schema", "t", "price")]),
        ("a.b.c.d.e", [("a", "b", "c", "d", "e")]),
        ("a.b.c.d.e.f.g.h", [("a", "b", "c", "d", "e", "f", "g", "h")]),
        (
            "a.b.c.d.e.f + a.b.c.d.e",
            [("a", "b", "c", "d", "e", "f"), ("a", "b", "c", "d", "e")],
        ),
        ("t.price + t.price", [("t", "price"), ("t", "price")]),
        ("(a.b).c", [("a", "b", "c")]),
        ("udf.score(t.price)", [("t", "price")]),
        ("STRUCT(t.price AS price).price", [("t", "price")]),
        ("(SELECT local.age FROM (SELECT 1 AS age) AS local)", []),
        (
            "customer.age + (SELECT local.age FROM (SELECT 1 AS age) AS local)",
            [("customer", "age")],
        ),
        (
            "(SELECT customer.age FROM (SELECT 1 AS age) AS local)",
            [("customer", "age")],
        ),
        (
            "CASE WHEN orders.amount > 100 "
            "THEN COALESCE(customer.profile.address.city.name, orders.city) ELSE fallback END",
            [
                ("orders", "amount"),
                ("customer", "profile", "address", "city", "name"),
                ("orders", "city"),
            ],
        ),
    ],
)
def test_column_paths(sql: str, expected: list[tuple[str, ...]]) -> None:
    assert [tuple(part.name for part in path) for path in column_paths(parse_one(sql))] == expected


@pytest.mark.parametrize(
    ("datatype", "text"),
    [
        (exp.DataType.build("INT"), "INT"),
        (exp.DataType.build("DECIMAL(10, 2)"), "DECIMAL(10, 2)"),
        (ref_type(names.reference("item")), "REF(item)"),
        (ref_type(names.reference("item")), "ref ( item )"),
    ],
)
def test_datatype_parsing(datatype: exp.DataType, text: str) -> None:
    assert parse_sql_with_source(text, into=exp.DataType) == datatype


@pytest.mark.parametrize(
    ("dialect", "text", "strategy", "expected"),
    [
        (
            "snowflake",
            'REF(Sales."Customer Accounts")',
            NormalizationStrategy.UPPERCASE,
            '"SALES"."Customer Accounts"',
        ),
        (
            "snowflake",
            'REF(Sales."Customer Accounts")',
            NormalizationStrategy.LOWERCASE,
            '"sales"."Customer Accounts"',
        ),
        (
            "bigquery",
            "REF(`Sales`.`Customer's Account`)",
            NormalizationStrategy.CASE_INSENSITIVE_EXCEPT_TABLES,
            '"Sales"."Customer\'s Account"',
        ),
        (
            "duckdb",
            'REF(Sales."Customer Accounts")',
            NormalizationStrategy.CASE_INSENSITIVE,
            '"sales"."customer accounts"',
        ),
    ],
)
def test_reference_type_normalization(
    dialect: str, text: str, strategy: NormalizationStrategy, expected: str
) -> None:
    datatype = parse_with_strategy(
        text, dialect=dialect, into=exp.DataType, normalization_strategy=strategy
    )

    assert ref_target(datatype) == exp.to_table(expected, dialect=names.DIALECT)
    assert datatype.meta == {"sql": text, "dialect": dialect}


def test_nested_reference_preserves_physical_struct_fields() -> None:
    text = 'STRUCT(Member ARRAY<REF(Sales."Customer\'s Account")>, Amount INT)'
    datatype = parse_with_strategy(
        text,
        dialect="snowflake",
        into=exp.DataType,
        normalization_strategy=NormalizationStrategy.UPPERCASE,
    )
    references = [node for node in datatype.find_all(exp.DataType) if node.is_type(exp.DType.REF)]

    assert len(references) == 1
    assert ref_target(references[0]) == exp.to_table(
        '"SALES"."Customer\'s Account"', dialect=names.DIALECT
    )
    assert [field.this for field in datatype.expressions] == [
        exp.Identifier(this="Member", quoted=False),
        exp.Identifier(this="Amount", quoted=False),
    ]
    assert datatype.meta == {"sql": text, "dialect": "snowflake"}


def test_ref_target_distinguishes_objects_and_copies_the_target() -> None:
    target = names.reference("customer")
    datatype = ref_type(target)

    assert ref_target(datatype) == target
    assert ref_target(datatype) is not target
    assert ref_target(exp.DType.OBJECT.into_expr(expressions=[target])) is None
    assert ref_target(exp.DType.STRUCT.into_expr()) is None
    assert ref_target(None) is None


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("price + 1", False),
        ("SUM(price)", True),
        ("COALESCE(SUM(price), 0) / COUNT(*)", True),
        ("(SELECT SUM(price) FROM orders)", False),
        ("price + (SELECT MAX(tax) FROM taxes)", False),
        ("SUM(price) + (SELECT MAX(tax) FROM taxes)", True),
    ],
)
def test_is_aggregate_expression_respects_scope(sql: str, expected: bool) -> None:
    assert is_aggregate_expression(parse_one(sql)) is expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("", [()]),
        ("a, b", [("a", "b")]),
        ("GROUPING SETS ((a, b), (a), ())", [("a", "b"), ("a",), ()]),
        ("CUBE(a, b)", [(), ("a",), ("b",), ("a", "b")]),
        ("ROLLUP(a, b)", [("a", "b"), ("a",), ()]),
        ("a, GROUPING SETS ((b), ())", [("a", "b"), ("a",)]),
        ("GROUPING SETS (((SELECT 1)), ())", [("(SELECT 1)",), ()]),
        ("CUBE(a), ROLLUP(b)", [("b",), (), ("a", "b"), ("a",)]),
    ],
)
def test_normalize_group(sql: str, expected: list[tuple[str, ...]]) -> None:
    group = parse_one(f"GROUP BY {sql}", into=exp.Group) if sql else exp.Group()

    assert normalize_group(group) == [
        tuple(parse_one(expression) for expression in grouping_set) for grouping_set in expected
    ]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("", ()),
        ("a, b", ("a", "b")),
        ("a, GROUPING SETS ((a, b), (a), ()), ROLLUP(c)", ("a", "b", "c")),
    ],
)
def test_get_groupings(sql: str, expected: tuple[str, ...]) -> None:
    group = parse_one(f"GROUP BY {sql}", into=exp.Group) if sql else exp.Group()

    assert get_groupings(group) == frozenset(parse_one(expression) for expression in expected)


def test_get_groupings_does_not_list_a_cubes_grouping_sets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected(group: exp.Group) -> list[tuple[exp.Expr, ...]]:
        raise AssertionError("normalize_group called for a GROUP BY's keys")

    monkeypatch.setattr("metricflow_sql.utils.sql.normalize_group", unexpected)
    group = parse_one("GROUP BY (SELECT 1), CUBE(a, b), ROLLUP(c)", into=exp.Group)

    assert get_groupings(group) == frozenset(map(parse_one, ("(SELECT 1)", "a", "b", "c")))


def test_nest_clauses_moves_them_into_a_derived_table_the_select_reads() -> None:
    select = parse_one("SELECT x, RANK() OVER (ORDER BY SUM(y)) AS r FROM t GROUP BY x")
    assert isinstance(select, exp.Select)
    dimension, aggregate = select.expressions[0], select.find(exp.Sum)
    assert aggregate is not None
    names = {dimension: exp.to_identifier("x"), aggregate: exp.to_identifier("_agg_1")}

    nest_clauses(select, ("from_", "group"), "aggregated", [dimension, aggregate], names)

    assert select.sql() == (
        "SELECT aggregated.x AS x, RANK() OVER (ORDER BY aggregated._agg_1) AS r "
        "FROM (SELECT x AS x, SUM(y) AS _agg_1 FROM t GROUP BY x) AS aggregated"
    )


@pytest.mark.parametrize(
    "target", ["customer", "my table", "a-b", "sales.orders", '"Sales"."Order Items"']
)
@pytest.mark.parametrize("spelling", ["TABLE('{}')", "entity('{}')"])
def test_legacy_reference_datatypes_read_as_the_old_code_read_them(
    target: str, spelling: str
) -> None:
    """Names `3ee6bf3cc` read with `read_table`, in any spelling it stored."""
    strategy = NormalizationStrategy.UPPERCASE

    datatype = parse_with_strategy(
        spelling.format(target),
        dialect="snowflake",
        into=exp.DataType,
        normalization_strategy=strategy,
    )

    assert datatype == ref_type(read_table(target, "snowflake", strategy))
