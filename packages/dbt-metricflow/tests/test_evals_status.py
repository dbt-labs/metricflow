"""How trials, cases and data tests are decided, as dbt v2 decides them."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, cast

import pytest

pytest.importorskip("dbt.cli.main")
from dbt.adapters.base.relation import BaseRelation
from dbt_common.exceptions import DbtRuntimeError

from dbt_metricflow_sql.client import QueryResult
from dbt_metricflow_sql.evals import data_tests
from dbt_metricflow_sql.evals.run import AssertionResult, case_status, graded_trial


@pytest.mark.parametrize(
    ("graded", "passed", "trials", "min_pass_count", "status"),
    [
        (0, 0, 3, 1, "error"),
        (3, 2, 3, 2, "pass"),
        # The trial that couldn't be graded could have made up the difference.
        (2, 1, 3, 2, "error"),
        (3, 1, 3, 2, "fail"),
    ],
)
def test_a_case_passes_on_its_count_of_passing_trials(
    graded: int, passed: int, trials: int, min_pass_count: int, status: str
) -> None:
    assert case_status(graded, passed, trials, min_pass_count) == status


def test_a_failed_assertion_outranks_an_error() -> None:
    unchecked = AssertionResult("unchecked", "llm_judge", "error", "no key")
    wrong = AssertionResult("wrong", "data_test", "fail", "returned 1 row")
    passed = AssertionResult("right", "data_test", "pass")
    assert graded_trial([unchecked, wrong]) == ("fail", "assertion 'wrong': returned 1 row")
    assert graded_trial([passed, unchecked]) == ("error", "assertion 'unchecked': no key")
    assert graded_trial([passed]) == ("pass", None)


def test_a_failed_data_test_says_what_it_counted() -> None:
    assert data_tests.failed(data_tests.Violations(1, None, None)) == "returned 1 row"
    by_calc = data_tests.Violations(3, "sum(n)", None)
    assert data_tests.failed(by_calc) == "found 3 failures, by its fail_calc `sum(n)`"


@pytest.mark.parametrize(
    ("failures", "counted"),
    [
        (Decimal("2.0"), 2),
        (0.0, 0),
        (10**400, 10**400),
        # dbt fails a test whose `fail_calc` isn't zero, so a fraction is failures, not a pass.
        (0.5, 0.5),
        (Decimal("0.5"), 0.5),
        (float("inf"), "a count isn't a number: inf"),
        (Decimal("NaN"), "a count isn't a number: Decimal('NaN')"),
    ],
)
def test_a_fail_calc_counts_what_dbt_counts(failures: Any, counted: float | str) -> None:
    class _Warehouse:
        adapter_type = "duckdb"

        def query(self, sql: str) -> QueryResult:  # noqa: PLR6301
            return QueryResult(("failures", "rows"), ((failures, 2),), (True, True))

    warehouse = cast(Any, _Warehouse())
    test = data_tests.RenderedTest("select 1 as below", "sum(below)")
    if isinstance(counted, str):
        with pytest.raises(
            data_tests.CheckError, match=counted.replace("(", r"\(").replace(")", r"\)")
        ):
            data_tests.check(warehouse, test)
        return
    violations = data_tests.check(warehouse, test)
    assert violations.failures == counted
    if counted == 0.5:
        assert data_tests.failed(violations) == "found 0.5 failures, by its fail_calc `sum(below)`"


class _SqlServer:
    """A T-SQL warehouse that keeps what runs on it, refusing to create tables if told to."""

    def __init__(self, adapter_type: str, creates: bool = True) -> None:
        self.adapter_type = adapter_type
        self.creates = creates
        self.ran: list[str] = []
        self.limits: list[int | None] = []

    def execute(self, sql: str) -> None:
        self.ran.append(sql)
        if not self.creates and "INTO" in sql:
            raise DbtRuntimeError("CREATE TABLE permission denied")

    def query(self, sql: str, limit: int | None = None) -> QueryResult:
        self.ran.append(sql)
        self.limits.append(limit)
        return QueryResult(("n",), ((1,),), (True,))


_TABLE = "[db].[dbo].[dbt_eval_1]"


@pytest.mark.parametrize("adapter_type", ["sqlserver", "synapse", "fabric"])
@pytest.mark.parametrize(
    ("sql", "into"),
    [
        (
            "with a as (select 1 as n) select n from a order by n",
            f"WITH a AS (SELECT 1 AS n) SELECT n INTO {_TABLE} FROM a ORDER BY n",
        ),
        # `SELECT ... INTO` needs every column named, which other warehouses do for themselves.
        (
            "select count(*), max(n) as top from orders",
            f"SELECT COUNT(*) AS _col_0, MAX(n) AS top INTO {_TABLE} FROM orders",
        ),
        (
            "select n from a union all select n from b order by n",
            f"SELECT n INTO {_TABLE} FROM a UNION ALL SELECT n FROM b ORDER BY n",
        ),
        ("(select top 5 n from a)", f"SELECT TOP 5 n INTO {_TABLE} FROM a"),
        ("select 1 as _col_1, 2", f"SELECT 1 AS _col_1, 2 AS __col_1 INTO {_TABLE}"),
        # In parentheses, its first query can't take the `INTO`, so it's a subquery, whose order
        # T-SQL refuses without `TOP` or `OFFSET`, and a table's rows have none.
        (
            "(select count(*) from t) union (select 2 from u) order by 1",
            f"SELECT * INTO {_TABLE} FROM ((SELECT COUNT(*) AS _col_0 FROM t) UNION (SELECT 2 FROM u))"
            " AS dbt_eval_answer",
        ),
        (
            "(select n from t) union (select 2 from u) order by 1 offset 2 rows",
            f"SELECT * INTO {_TABLE} FROM ((SELECT n FROM t) UNION (SELECT 2 FROM u) ORDER BY 1"
            " OFFSET 2 ROWS) AS dbt_eval_answer",
        ),
    ],
)
def test_sql_server_captures_with_its_own_sql(adapter_type: str, sql: str, into: str) -> None:
    """
    T-SQL has no `CREATE TABLE ... AS` or `LIMIT`, and no `ORDER BY` in a subquery without `TOP`,
    so the agent's rows go `INTO` their table from its own query, and rows are read with `TOP`.
    """
    relation = BaseRelation.create(database="db", schema="dbo", identifier="dbt_eval_1")
    warehouse = _SqlServer(adapter_type)
    captured = data_tests.capture(cast(Any, warehouse), sql, lambda: relation, print)
    data_tests.sample(cast(Any, warehouse), captured, 5)
    assert warehouse.ran == [
        into,
        'select count(*) from "db"."dbo"."dbt_eval_1"',
        'select top 0 * from "db"."dbo"."dbt_eval_1"',
        'select top 5 * from "db"."dbo"."dbt_eval_1"',
    ]


def test_a_sql_server_table_that_isnt_created_is_dbts_failure() -> None:
    """
    Once the agent's query runs as it was checked, as no rewrite of it can fail on its own, and
    only its first row is fetched.
    """
    relation = BaseRelation.create(database="db", schema="dbo", identifier="dbt_eval_1")
    refused = _SqlServer("sqlserver", creates=False)
    sql = "select n from a order by n offset 5 rows"
    with pytest.raises(data_tests.CaptureError, match="permission denied") as error:
        data_tests.capture(cast(Any, refused), sql, lambda: relation, print)
    assert not error.value.agents
    assert refused.ran[1] == "SELECT n FROM a ORDER BY n OFFSET 5 ROWS"
    assert refused.limits == [1]
