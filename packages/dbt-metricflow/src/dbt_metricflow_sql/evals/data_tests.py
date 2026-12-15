"""`data_test` assertions, run on the warehouse, as dbt v2 runs them (dbt v2's `sql.rs`).

The agent's query runs once per trial, into a table in the target's schema (`capture`). Each data
test's SQL renders as a model's SQL does (macros, `var()`, `ref()`, `source()`), with `{{ this }}`
as that table (`render`); a generic test's SQL is a call to its macro, which gets the table as its
`model`. It fails by the rows it returns (`check`), which its failure shows as a data test's does
(`show`). The table is dropped once the trial is graded (`drop`).
"""

from __future__ import annotations

import datetime
import decimal
import json
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, cast

import sqlglot
from dbt.adapters.base.relation import BaseRelation
from dbt.clients.jinja import get_rendered
from dbt_common.exceptions import DbtBaseException
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.dialects.tsql import TSQL

from dbt_metricflow_sql.client import QueryResult
from dbt_metricflow_sql.evals.budget import Rows
from dbt_metricflow_sql.evals.display import format_table, one_line
from dbt_metricflow_sql.evals.project import Renderer
from dbt_metricflow_sql.evals.readonly import NotReadOnly, dialect, read_only
from dbt_metricflow_sql.evals.warehouse import Warehouse

# What a data test counts as its failures when its macro doesn't say: each row.
_DEFAULT_FAIL_CALC = "count(*)"
# How many of a failing data test's rows its failure shows, as many as `dbt test` shows.
SHOWN_ROWS = 10


class CaptureError(Exception):
    """Why the agent's rows couldn't be captured, and whose failure it is."""

    def __init__(self, message: str, *, agents: bool) -> None:
        super().__init__(message)
        # The agent's own (no SQL, SQL that isn't one read-only query, or fails), so its trial
        # fails; else dbt's (no table to name, or the warehouse wouldn't create or read it): it
        # isn't graded.
        self.agents = agents


@dataclass(frozen=True)
class Captured:
    """The rows of one trial's query, kept in the warehouse while the trial is graded."""

    relation: BaseRelation
    row_count: int
    # As the warehouse names them.
    columns: tuple[str, ...]

    def has_column(self, name: str) -> bool:
        """Warehouses fold the case of names they aren't given quoted, so case doesn't count."""
        return any(column.lower() == name.lower() for column in self.columns)


def capture(
    warehouse: Warehouse,
    sql: str | None,
    new_relation: Callable[[], BaseRelation],
    warn: Callable[[str], None],
) -> Captured:
    """
    Checks the agent's query and runs it into a relation of its own, taken from `new_relation`
    only once the query passes. When its rows' count or columns can't be read, the relation is
    dropped again, and `warn` is told if it can't be. What runs is the checked query printed back,
    not `sql` itself: a warehouse can read comments the parser reads differently, and the text
    they hide must not run.
    """
    if sql is None:
        raise CaptureError("the agent gave no SQL", agents=True)
    try:
        query = read_only(sql, warehouse.adapter_type)
    except NotReadOnly as error:
        raise CaptureError(str(error), agents=True) from error
    try:
        relation = new_relation()
    except DbtBaseException as error:
        raise CaptureError(one_line(error), agents=False) from error
    tsql = _tsql(warehouse.adapter_type)
    try:
        warehouse.execute(_create_table_as(relation, query, tsql))
    except DbtBaseException as create_error:
        # Whose failure it is: the agent's query failing alone is the agent's; a warehouse that
        # runs the query but won't create the table (no schema, no permission) is dbt's.
        try:
            if tsql is None:
                warehouse.query(_first(0, f"(\n{query}\n) as dbt_eval_answer", tsql))
            else:
                # As it was checked: T-SQL can't take it as a subquery, and a `TOP 0` or `FETCH`
                # written into it can fail where it doesn't.
                warehouse.query(query, limit=1)
        except DbtBaseException as error:
            raise CaptureError(f"the agent's SQL failed: {one_line(error)}", agents=True) from error
        raise CaptureError(
            f"couldn't create {relation} for the agent's rows: {one_line(create_error)}",
            agents=False,
        ) from create_error
    try:
        try:
            row_count = _count(warehouse.query(f"select count(*) from {relation}"), 0)
        except (DbtBaseException, ValueError) as error:
            raise CaptureError(
                f"couldn't count the agent's rows: {one_line(error)}", agents=False
            ) from error
        try:
            columns = warehouse.query(_first(0, str(relation), tsql)).columns
        except DbtBaseException as error:
            raise CaptureError(
                f"couldn't read the agent's columns: {one_line(error)}", agents=False
            ) from error
    except CaptureError:
        warning = drop(warehouse, relation)
        if warning:
            warn(warning)
        raise
    return Captured(relation, row_count, columns)


def _create_table_as(relation: BaseRelation, query: str, tsql: str | None) -> str:
    """
    The statement that runs the checked `query` into a new table, `relation`. T-SQL has no
    `CREATE TABLE ... AS` everywhere; its `SELECT ... INTO` goes in the query's first `SELECT`,
    whose every column must be named, unless that's in parentheses.
    """
    if tsql is None:
        return f"create table {relation} as\n{query}"
    parsed = sqlglot.parse_one(query, read=tsql)
    # `read_only` checked that it's one.
    assert isinstance(parsed, exp.Query)
    while isinstance(parsed, exp.Subquery) and _bare(parsed):
        parsed = cast("exp.Query", parsed.this)
    first, nested = parsed, False
    while isinstance(first, (exp.SetOperation, exp.Subquery)):
        nested = nested or isinstance(first, exp.Subquery)
        first = first.this
    if isinstance(first, exp.Select):
        first.set("expressions", _named(first.expressions))
    table = exp.to_table(str(relation), dialect=tsql)
    if isinstance(first, exp.Select) and not nested:
        first.set("into", exp.Into(this=table))
        return parsed.sql(dialect=tsql)
    # A subquery, which T-SQL refuses an order without `TOP` or `OFFSET`; a table's rows have none.
    if not parsed.args.get("limit") and not parsed.args.get("offset"):
        parsed.set("order", None)
    select = exp.Select(expressions=[exp.Star()], into=exp.Into(this=table))
    return select.from_(parsed.subquery("dbt_eval_answer")).sql(dialect=tsql)


def _bare(subquery: exp.Subquery) -> bool:
    """Whether `subquery` is only parentheses: no alias, order or limit of its own."""
    return all(value is None for key, value in subquery.args.items() if key != "this")


def _named(columns: list[exp.Expr]) -> list[exp.Expr]:
    """`columns`, each named: `SELECT ... INTO` names a table's columns by them."""
    taken = {column.output_name for column in columns}
    named = []
    for index, column in enumerate(columns):
        if isinstance(column, (exp.Alias, exp.Column, exp.Star)):
            named.append(column)
            continue
        name = f"_col_{index}"
        while name in taken:
            name = f"_{name}"
        taken.add(name)
        named.append(exp.alias_(column, name))
    return named


def _first(rows: int, source: str, tsql: str | None) -> str:
    """The first `rows` of `source`, a relation or an aliased subquery: T-SQL has `TOP`, not `LIMIT`."""
    if tsql is not None:
        return f"select top {rows} * from {source}"
    return f"select * from {source} limit {rows}"


def _tsql(adapter_type: str) -> str | None:
    """sqlglot's dialect for dbt's adapter type if it's T-SQL's, e.g. SQL Server's or Fabric's."""
    name = dialect(adapter_type)
    return name if isinstance(Dialect.get_or_raise(name), TSQL) else None


def sample(warehouse: Warehouse, captured: Captured, limit: int) -> Rows:
    """The first `limit` of the agent's rows, as JSON objects, for graders and the trials file."""
    result = warehouse.query(_first(limit, str(captured.relation), _tsql(warehouse.adapter_type)))
    rows = [
        {column: json_value(value) for column, value in zip(result.columns, row)}
        for row in result.rows
    ]
    return Rows(list(result.columns), rows, captured.row_count)


def drop(warehouse: Warehouse, relation: BaseRelation) -> str | None:
    """Drops a trial's table: None, or a warning of why it couldn't."""
    try:
        warehouse.execute(f"drop table if exists {relation}")
    except DbtBaseException as error:
        return f"couldn't drop {relation}: {one_line(error)}"
    return None


@dataclass(frozen=True)
class RenderedTest:
    sql: str
    # The `fail_calc` its macro sets with `config()`, as `dbt_utils.equal_rowcount` does.
    fail_calc: str | None


class RenderError(Exception):
    pass


def render(
    warehouse: Warehouse, renderer: Renderer, sql: str, package: str, captured: Captured
) -> RenderedTest:
    """
    A data test's SQL, rendered as a model's SQL is, with `this` as the trial's table, so a
    generic test's macro gets it as its `model`. Each test renders in a context of its own, so
    what its macro configures is its own. It renders with a connection open, as a test's macro
    can query the warehouse, as dbt_utils' do.
    """
    config = _TestConfig()
    context = renderer.new_context(package)
    context.update(this=captured.relation, config=config)
    try:
        with warehouse.connection():
            rendered = str(get_rendered(sql, context))
    except DbtBaseException as error:
        raise RenderError(f"the data test's SQL doesn't render: {one_line(error)}") from error
    calc = config.values.get("fail_calc")
    calc = calc.strip() if isinstance(calc, str) else None
    return RenderedTest(
        sql=rendered.strip().rstrip(";").rstrip(),
        fail_calc=calc if calc and calc != _DEFAULT_FAIL_CALC else None,
    )


@dataclass
class _TestConfig:
    """`config` as a test's macro sees it: what it sets with `config(...)`, which `get` reads."""

    values: dict[str, Any] = field(default_factory=dict)

    def __call__(self, *args: Any, **kwargs: Any) -> str:
        for arg in args:
            if isinstance(arg, dict):
                self.values.update(arg)
        self.values.update(kwargs)
        return ""

    def get(self, name: str, default: Any = None, validator: Any = None) -> Any:
        return self.values.get(name, default)

    def require(self, name: str, validator: Any = None) -> Any:
        if name not in self.values:
            raise RenderError(f"the data test needs `{name}` set with `config()`")
        return self.values[name]


@dataclass(frozen=True)
class Violations:
    # The rows it returned, or what its own `fail_calc` makes of them, which may be a fraction.
    failures: float
    fail_calc: str | None
    # The first `SHOWN_ROWS` of them, as a table, when it failed and they could be read.
    shown: str | None


class CheckError(Exception):
    pass


def check(warehouse: Warehouse, test: RenderedTest) -> Violations:
    """How a data test went, as `dbt test` decides: its `fail_calc` over the rows it returns."""
    calc = test.fail_calc or _DEFAULT_FAIL_CALC
    violations = f"(\n{test.sql}\n) as dbt_eval_violations"
    try:
        # A `fail_calc` over no rows is null, which `dbt test` passes.
        counted = warehouse.query(f"select coalesce({calc}, 0), count(*) from {violations}")
        failures, row_count = _number(counted, 0), _count(counted, 1)
    except (DbtBaseException, ValueError) as error:
        raise CheckError(f"the data test's SQL failed: {one_line(error)}") from error
    shown = None
    if failures and row_count:
        try:
            rows = warehouse.query(_first(SHOWN_ROWS, violations, _tsql(warehouse.adapter_type)))
        except DbtBaseException:
            # The failures alone decide the assertion, so rows that can't be read go unshown.
            pass
        else:
            shown = format_table(rows.columns, rows.rows, rows.numeric, count=row_count)
    return Violations(failures, test.fail_calc, shown)


def failed(violations: Violations) -> str:
    """Why a data test failed: the rows it returned, or the failures its `fail_calc` counted."""
    plural = "" if violations.failures == 1 else "s"
    if violations.fail_calc is None:
        return f"returned {violations.failures} row{plural}"
    return f"found {violations.failures} failure{plural}, by its fail_calc `{violations.fail_calc}`"


def _count(result: QueryResult, column: int) -> int:
    """The count in `column` of the one row a count returns, whatever number type it has."""
    count = _number(result, column)
    if not isinstance(count, int):
        raise ValueError(f"a count isn't a whole number: {count}")
    return count


def _number(result: QueryResult, column: int) -> int | float:
    """
    The number in `column` of the one row a count returns, as an int if it's whole: a `fail_calc`
    can come to a fraction, which `dbt test` counts as failures, as dbt v2 doesn't.
    """
    if len(result.rows) != 1 or column >= len(result.columns):
        raise ValueError("a count returned no single value")
    value = result.rows[0][column]
    if isinstance(value, bool) or not isinstance(value, (int, float, decimal.Decimal)):
        raise ValueError(f"a count isn't a number: {value!r}")
    try:
        whole = int(value)
    # NaN or infinity.
    except (ValueError, OverflowError):
        raise ValueError(f"a count isn't a number: {value!r}") from None
    return whole if whole == value else float(value)


def json_value(value: Any) -> Any:
    """A warehouse's value as JSON has it: decimals as numbers, dates as ISO 8601."""
    if isinstance(value, decimal.Decimal):
        if not value.is_finite():
            return str(value)
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, (datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        # JSON has no NaN or infinity: as text, as a decimal's.
        return str(value)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    try:
        json.dumps(value)
    except TypeError:
        return str(value)
    return value
