"""A dataset's `unique_keys`."""

from __future__ import annotations

from collections.abc import Iterator
from copy import deepcopy
from typing import Any

import duckdb
import pytest

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.compiler import Compiler
from metricflow_sql.objects.dataset import Cardinality, Relationship, Table
from metricflow_sql.registry.operation import Batch, Insert
from metricflow_sql.registry.registry import relationship_cardinality, relationship_target
from metricflow_sql.schemas.load import Loader
from metricflow_sql.server.serde import object_to_json
from metricflow_sql.testing import names

# Accounts are keyed by `id`, and also by `sfid` and by their name ignoring case.
FRAGMENT: dict[str, Any] = {
    "schema_version": "v1",
    "bundle": "test",
    "dialect": "duckdb",
    "datasets": [
        {
            "name": "orders",
            "source": {
                "location": "memory.main.orders",
                "columns": [
                    {"name": "id"},
                    {"name": "account_sfid"},
                    {"name": "account_name"},
                    {"name": "amount"},
                ],
            },
            "primary_key": ["id"],
            "calculations": [],
            "relationships": [
                {
                    "name": "account",
                    "target": "accounts",
                    "key": [{"name": "sfid", "expr": "account_sfid"}],
                },
                {
                    "name": "account_by_name",
                    "target": "accounts",
                    "key": [{"name": "lookup", "expr": "account_name"}],
                },
            ],
        },
        {
            "name": "accounts",
            "source": {
                "location": "memory.main.accounts",
                "columns": [{"name": "id"}, {"name": "sfid"}, {"name": "name"}, {"name": "ssn"}],
            },
            "primary_key": ["id"],
            "unique_keys": [["sfid"], [{"on": "lower(:lookup) = lower(name)"}]],
        },
    ],
}


def make_compiler(fragment: dict[str, Any]) -> Compiler:
    registry = names.registry()
    registry.apply(Batch([Insert(o) for o in Loader().load_dict(fragment)]))
    return Compiler(
        cluster=Cluster({"metrics": SemanticCatalog(registry)}),
        catalog="metrics",
        db="public",
        input_dialect="duckdb",
        output_dialect="duckdb",
    )


def cardinality(fragment: dict[str, Any], name: str) -> Cardinality:
    objects = Loader().load_dict(fragment)
    registry = names.registry()
    registry.apply(Batch([Insert(o) for o in objects]))
    relationship = next(o for o in objects if isinstance(o, Relationship) and o.name.name == name)
    return relationship_cardinality(
        relationship, relationship_target(registry, relationship), "duckdb"
    )


def test_binding_another_key_joins_many_to_one(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection
) -> None:
    assert cardinality(fragment, "account") is Cardinality.MANY_TO_ONE
    sql = (
        make_compiler(fragment)
        .compile("SELECT o.account.name, SUM(o.amount) FROM orders AS o GROUP BY 1 ORDER BY 1")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [("Alice", 10), ("Bob", 20)]


def test_binding_a_key_condition_joins_on_it(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection
) -> None:
    assert cardinality(fragment, "account_by_name") is Cardinality.MANY_TO_ONE
    sql = (
        make_compiler(fragment)
        .compile(
            "SELECT o.account_by_name.ssn, SUM(o.amount) FROM orders AS o GROUP BY 1 ORDER BY 1"
        )
        .out_sql
    )
    assert db.execute(sql).fetchall() == [("111", 10), ("222", 20)]


def test_binding_a_field_that_is_no_key_joins_one_to_many(fragment: dict[str, Any]) -> None:
    fragment["datasets"][0]["relationships"][0]["key"] = [{"name": "name", "expr": "account_name"}]
    assert cardinality(fragment, "account") is Cardinality.ONE_TO_MANY


@pytest.fixture
def fragment() -> dict[str, Any]:
    return deepcopy(FRAGMENT)


@pytest.fixture
def db() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as connection:
        connection.execute(
            "CREATE TABLE orders (id INT, account_sfid VARCHAR, account_name VARCHAR, amount INT)"
        )
        connection.execute(
            "CREATE TABLE accounts (id INT, sfid VARCHAR, name VARCHAR, ssn VARCHAR)"
        )
        connection.execute("INSERT INTO orders VALUES (1, 'a', 'ALICE', 10), (2, 'b', 'BOB', 20)")
        connection.execute(
            "INSERT INTO accounts VALUES (1, 'a', 'Alice', '111'), (2, 'b', 'Bob', '222')"
        )
        yield connection


def test_bare_reference_is_the_primary_key(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection
) -> None:
    orders = fragment["datasets"][0]
    orders["relationships"][0]["key"] = [{"name": "id", "expr": "id"}]
    orders["calculations"].append({"name": "account_ref", "expr": "account"})
    sql = (
        make_compiler(fragment)
        .compile(
            "SELECT o.account, o.account_ref, struct_extract(o.account, 'id') FROM orders AS o"
        )
        .out_sql
    )
    assert db.execute(sql).fetchall() == [({"id": 1}, {"id": 1}, 1), ({"id": 2}, {"id": 2}, 2)]


def test_bare_reference_is_the_primary_key_when_another_key_is_bound(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection
) -> None:
    fragment["datasets"][1]["unique_keys"] = [["sfid", "ssn"]]
    relationship = fragment["datasets"][0]["relationships"][0]
    relationship["key"].append({"name": "ssn", "expr": "account_name"})
    db.execute("UPDATE orders SET account_name = CASE id WHEN 1 THEN '111' END")
    compiler = make_compiler(fragment)
    sql = compiler.compile("SELECT o.account FROM orders AS o ORDER BY o.id").out_sql
    assert db.execute(sql).fetchall() == [({"id": 1},), (None,)]

    for group in ("1", "o.account"):
        sql = compiler.compile(
            f"SELECT o.account, SUM(o.amount) FROM orders o GROUP BY {group} ORDER BY 2"
        ).out_sql
        assert db.execute(sql).fetchall() == [({"id": 1}, 10), (None, 20)]


def test_conditioned_key_joins_on_its_condition(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection
) -> None:
    accounts = fragment["datasets"][1]
    del accounts["primary_key"]
    accounts["unique_keys"] = [["id", {"on": "lower(:lookup_sfid) = lower(sfid)"}]]
    relationship = fragment["datasets"][0]["relationships"][0]
    relationship["key"] = [
        {"name": "id", "expr": "id"},
        {"name": "lookup_sfid", "expr": "account_sfid"},
    ]
    db.execute("UPDATE accounts SET sfid = 'a'")
    db.execute("DELETE FROM orders WHERE id = 2")
    sql = (
        make_compiler(fragment)
        .compile("SELECT count(o.account.name), sum(o.amount) FROM orders o")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [(1, 10)]


def test_reference_groups_distinct_targets(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection
) -> None:
    sql = (
        make_compiler(fragment)
        .compile("SELECT o.account, sum(o.amount) FROM orders o GROUP BY 1 ORDER BY 2")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [({"id": 1}, 10), ({"id": 2}, 20)]


@pytest.mark.parametrize("primary", [False, True])
def test_always_matches_reads_the_targets_field(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection, primary: bool
) -> None:
    fragment["datasets"][0]["relationships"][1]["always_matches"] = True
    if primary:
        accounts = fragment["datasets"][1]
        accounts["primary_key"] = accounts["unique_keys"].pop()
    sql = (
        make_compiler(fragment)
        .compile("SELECT o.account_by_name.name FROM orders o ORDER BY o.id")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [("Alice",), ("Bob",)]


@pytest.mark.parametrize(("complete", "expected"), [(False, 2), (True, 1)])
def test_binding_part_of_a_composite_key(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection, complete: bool, expected: int
) -> None:
    fragment["datasets"][1]["unique_keys"] = [["sfid", "ssn"]]
    relationship = fragment["datasets"][0]["relationships"][0]
    if complete:
        relationship["key"].append({"name": "ssn", "expr": "account_name"})
    db.execute("UPDATE accounts SET sfid = 'a'")
    db.execute("DELETE FROM orders WHERE id = 2")
    db.execute("UPDATE orders SET account_name = '111'")
    sql = (
        make_compiler(fragment)
        .compile("SELECT count(o.account.name), sum(o.amount) FROM orders o")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [(expected, 10)]


def test_object_json_unique_keys() -> None:
    specs = {
        obj.id.text(): object_to_json(obj, "duckdb")["spec"] for obj in Loader().load_dict(FRAGMENT)
    }
    assert specs["t:public:accounts"]["unique_keys"][0] == ['"sfid"']


@pytest.mark.parametrize("mixed", [False, True])
def test_reference_is_the_primary_key_whatever_key_is_bound(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection, mixed: bool
) -> None:
    relationship = fragment["datasets"][0]["relationships"][0]
    accounts = fragment["datasets"][1]
    if mixed:
        accounts["unique_keys"] = [["sfid", {"on": "lower(:lookup) = lower(name)"}]]
        relationship["key"].append({"name": "lookup", "expr": "account_name"})
    else:
        accounts["unique_keys"] = [["sfid", "ssn"]]
        relationship["key"].append({"name": "ssn", "expr": "account_name"})
        db.execute("UPDATE orders SET account_name = CASE id WHEN 1 THEN '111' ELSE '222' END")
    db.execute("UPDATE orders SET account_sfid = 'a'")
    db.execute("UPDATE accounts SET sfid = 'a'")
    sql = (
        make_compiler(fragment)
        .compile("SELECT o.account, SUM(o.amount) FROM orders o GROUP BY 1 ORDER BY 2")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [({"id": 1}, 10), ({"id": 2}, 20)]


def test_key_row_filter_needs_a_bound_placeholder(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection
) -> None:
    accounts = fragment["datasets"][1]
    accounts["unique_keys"] = [["sfid", {"on": "name = 'Alice'"}]]
    with pytest.raises(ValueError, match="Combine the bound equality and row filter"):
        Loader().load_dict(fragment)

    accounts["unique_keys"] = [[{"on": "sfid = :lookup_sfid AND name = 'Alice'"}]]
    relationship = fragment["datasets"][0]["relationships"][0]
    relationship["key"][0]["name"] = "lookup_sfid"
    db.execute("UPDATE accounts SET sfid = 'a'")
    db.execute("UPDATE orders SET account_sfid = 'a'")
    sql = (
        make_compiler(fragment)
        .compile("SELECT SUM(o.amount), COUNT(o.account.name) FROM orders o")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [(30, 2)]


@pytest.mark.parametrize("declared", [[], [{"name": "lookup"}, {"name": "extra"}]])
def test_key_params_must_match_condition(
    fragment: dict[str, Any],
    db: duckdb.DuckDBPyConnection,
    declared: list[dict[str, str]],
) -> None:
    accounts = fragment["datasets"][1]
    relationship = fragment["datasets"][0]["relationships"][0]
    relationship["key"].append({"name": "lookup", "expr": "account_name"})
    condition = {"on": "lower(:lookup) = lower(name)", "params": declared}
    accounts["unique_keys"] = [["sfid", condition]]
    with pytest.raises(ValueError, match="params must name each placeholder exactly once"):
        Loader().load_dict(fragment)

    condition["params"] = [{"name": "LOOKUP"}]
    db.execute("UPDATE accounts SET sfid = 'a'")
    db.execute("UPDATE orders SET account_sfid = 'a'")
    sql = (
        make_compiler(fragment)
        .compile("SELECT SUM(o.amount), COUNT(o.account.name) FROM orders o")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [(30, 2)]


def test_bare_reference_is_the_first_key(
    fragment: dict[str, Any], db: duckdb.DuckDBPyConnection
) -> None:
    accounts = fragment["datasets"][1]
    del accounts["primary_key"]
    accounts["unique_keys"] = [
        ["ssn"],
        ["id"],
        ["sfid", {"on": "lower(:lookup) = lower(name)"}],
    ]
    relationship = fragment["datasets"][0]["relationships"][0]
    relationship["key"].append({"name": "lookup", "expr": "account_name"})
    db.execute("UPDATE accounts SET sfid = 'a'")
    db.execute("UPDATE orders SET account_sfid = 'a'")
    sql = (
        make_compiler(fragment)
        .compile("SELECT o.account, SUM(o.amount) FROM orders o GROUP BY 1 ORDER BY 2")
        .out_sql
    )
    assert db.execute(sql).fetchall() == [({"ssn": "111"}, 10), ({"ssn": "222"}, 20)]


def test_reference_role_groups_one_account_bound_through_different_keys() -> None:
    def fact(name: str, column: str, key: str) -> dict[str, Any]:
        return {
            "name": name,
            "source": {
                "location": f"memory.main.{name}",
                "columns": [{"name": column}, {"name": "amount"}],
            },
            "calculations": [{"name": "total", "expr": "SUM(amount)"}],
            "relationships": [
                {
                    "name": "account",
                    "target": "accounts",
                    "key": [{"name": key, "expr": column}],
                }
            ],
        }

    fragment: dict[str, Any] = {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "constellations": [
            {
                "name": "sales",
                "roles": [{"name": "account", "datatype": "REF(accounts)"}],
                "metrics": [
                    {"name": "by_id", "expr": "AGG(by_id.total)"},
                    {"name": "by_sfid", "expr": "AGG(by_sfid.total)"},
                ],
                "facts": [
                    {"dataset": "by_id", "roles": [{"name": "account", "expr": "account"}]},
                    {"dataset": "by_sfid", "roles": [{"name": "account", "expr": "account"}]},
                ],
            }
        ],
        "datasets": [
            fact("by_id", "account_id", "id"),
            fact("by_sfid", "account_sfid", "sfid"),
            {
                "name": "accounts",
                "source": {
                    "location": "memory.main.accounts",
                    "columns": [{"name": "id"}, {"name": "sfid"}],
                },
                "primary_key": ["id"],
                "unique_keys": [["sfid"]],
            },
        ],
    }
    compiler = make_compiler(fragment)
    with duckdb.connect() as db:
        db.execute("CREATE TABLE accounts AS SELECT 1 AS id, 'a' AS sfid")
        db.execute("CREATE TABLE by_id AS SELECT 1 AS account_id, 10 AS amount")
        db.execute("CREATE TABLE by_sfid AS SELECT 'a' AS account_sfid, 5 AS amount")
        sql = compiler.compile(
            "SELECT AGG(by_id), AGG(by_sfid) FROM sales GROUP BY account"
        ).out_sql
        assert db.execute(sql).fetchall() == [(10, 5)]


def test_relationship_names_must_be_a_key_or_fields(fragment: dict[str, Any]) -> None:
    relationship = fragment["datasets"][0]["relationships"][1]
    relationship["key"].append({"name": "nope", "expr": "account_name"})
    with pytest.raises(ValueError, match=r"binds \['nope'\], which aren't"):
        make_compiler(fragment).compile("SELECT o.account_by_name.name FROM orders o")


def test_two_keys_cannot_have_the_same_names(fragment: dict[str, Any]) -> None:
    accounts = fragment["datasets"][1]
    accounts["unique_keys"] = [["id"]]
    with pytest.raises(ValueError, match="two keys with the same fields and placeholders"):
        Loader().load_dict(fragment)
    accounts["unique_keys"] = [["sfid"], ["sfid"]]
    with pytest.raises(ValueError, match="two keys with the same fields and placeholders"):
        Loader().load_dict(fragment)


def test_loader_reads_key_as_primary_key(fragment: dict[str, Any]) -> None:
    accounts = fragment["datasets"][1]
    accounts["key"] = accounts.pop("primary_key")
    accounts_table = {o.id.text(): o for o in Loader().load_dict(fragment)}["t:public:accounts"]
    assert isinstance(accounts_table, Table)
    assert accounts_table.primary_key
    accounts["primary_key"] = ["id"]
    with pytest.raises(ValueError, match="both `key` and `primary_key`"):
        Loader().load_dict(fragment)


def test_binding_part_of_a_conditioned_key_with_its_placeholder(fragment: dict[str, Any]) -> None:
    fragment["datasets"][1]["unique_keys"] = [["sfid", {"on": "lower(:lookup) = lower(name)"}]]
    assert cardinality(fragment, "account_by_name") is Cardinality.ONE_TO_MANY
    fragment["datasets"][0]["relationships"][1]["key"].append(
        {"name": "sfid", "expr": "account_sfid"}
    )
    assert cardinality(fragment, "account_by_name") is Cardinality.MANY_TO_ONE


def test_placeholders_belong_to_one_condition_and_are_no_field(fragment: dict[str, Any]) -> None:
    accounts = fragment["datasets"][1]
    accounts["unique_keys"] = [[{"on": "lower(:name) = lower(name)"}]]
    with pytest.raises(ValueError, match=r"`name`|:name.*also the name of a field"):
        Loader().load_dict(fragment)
    accounts["unique_keys"] = [
        ["sfid", {"on": "lower(:lookup) = lower(name)"}],
        ["ssn", {"on": "lower(:lookup) = lower(name)"}],
    ]
    with pytest.raises(ValueError, match=r":lookup.*more than one condition"):
        Loader().load_dict(fragment)
