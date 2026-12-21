"""Converts a Looker explore into a v1 fragment, and LookML that queries it through the server.

    uv run python -m metricflow_sql.converters.lookml ../analytics/shop.model.lkml orders \\
      --connection metricflow \\
      --user-attribute warehouse_schema=analytics --out out/orders

Each view becomes a dataset and a LookML view of the same name, shared by explores, and each
join becomes a relationship to the joined dataset. Each explore reads its base dataset, e.g.

    SELECT accounts.account_facts.tier, AGG(revenue.total_revenue), AGG(accounts.account_count)
    FROM metrics.public.revenue(since => ...) AS revenue

where `accounts.account_facts` is the path of relationships to a joined view. Looker keeps the
explore's join relationships, so it dedupes a joined view's values with symmetric aggregates
over its primary key, as it does on the warehouse. A view another explore joins differently gets
a relationship of its own, e.g. `current_regions__region_history`, and an explore reaching a shared
view through other relationships joins a copy of it read through those. What can't be converted is
left out, and reported.

With `--dbt-yaml`, the datasets are written as a dbt project's schema files instead, one for each
LookML view, which dbt-metricflow-sql reads:

    python -m metricflow_sql.converters.lookml shop.model.lkml --connection metricflow \\
      --out out/lookml --dbt-yaml models/semantic_layer --manifest target/manifest.json

With `--manifest`, a dataset whose table a dbt model, seed, snapshot or source builds reads it as
`{{ ref(...) }}` or `{{ source(...) }}`. dbt reads the YAML's SQL in its warehouse's dialect, so
`--dialect` must be that, e.g. `snowflake`.
"""

from __future__ import annotations

import argparse
import copy
import fnmatch
import functools
import json
import logging
import operator
import re
import textwrap
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time
from pathlib import Path
from typing import Any, cast, override
from urllib.parse import quote
from zoneinfo import ZoneInfo, available_timezones

import lkml
import sqlglot
import yaml
from sqlglot import TokenType, exp
from sqlglot.dialects.dialect import Dialect, NormalizationStrategy
from sqlglot.errors import SqlglotError

from metricflow_sql import __version__
from metricflow_sql.objects.base import DEFAULT_NAMESPACE
from metricflow_sql.utils.normalize import canonical, read_identifier, strategy_of
from metricflow_sql.utils.ordered_set import OrderedSet

logger = logging.getLogger(__name__)

# A column of the view's table, e.g. `${TABLE}.month`, or quoted, e.g. Snowflake's `${TABLE}."MONTH"`.
_TABLE_COLUMN = re.compile(r"\$\{TABLE\}\.(\w+|\"[^\"]+\"|`[^`]+`)")
# A field, e.g. `${month}`, or another view's, e.g. `${accounts.region}`.
_REF = re.compile(r"\$\{(\w+)(?:\.(\w+))?\}")
_EQUALITY = re.compile(r"\$\{(\w+)\.(\w+)\}\s*=\s*\$\{(\w+)\.(\w+)\}")
# Liquid, e.g. `{% if x %}` or `{{ value }}`.
_LIQUID = re.compile(r"\{[{%]")
# A user attribute, e.g. `{{ _user_attributes['schema'] }}`.
_USER_ATTRIBUTE = re.compile(r"\{\{\s*_user_attributes\['(\w+)'\]\s*\}\}")
# A parameter, e.g. `{% parameter since %}`.
_PARAMETER = re.compile(r"\{%\s*parameter\s+(\w+)\s*%\}")
_PARAMETER_JOIN = "join on a Liquid parameter"
# Whether the query reads a field, which Looker knows, e.g. `accounts.region._in_query`.
_QUERY_FLAG = re.compile(r"\b\w+\.(\w+)\._(in_query|is_filtered|is_selected)\b")
# Whether a parameter has a value, which Looker knows, e.g.
# `accounts.mode._parameter_value == 'include'`. Other values stay Liquid, e.g. `'a-b'` or `'A'`,
# which would name their flags like `'a_b'`'s or `'a'`'s, as names don't tell case apart, and
# other spacing, which the view's JSON escapes.
_PARAMETER_VALUE = re.compile(r"\b(?:(\w+)\.)?(\w+)\._parameter_value *== *'([a-z0-9_]+)'")
# An `if` on query flags once they're parameters, e.g. `{% if :region_in_query %} a {% else %} b
# {% endif %}`.
_FLAG_IF = re.compile(
    r"\{%\s*if\s+(:\w+(?:\s+(?:and|or)\s+:\w+)*)\s*%\}(.*?)\{%\s*else\s*%\}(.*?)\{%\s*endif\s*%\}",
    re.DOTALL,
)
# A number filter's comparison and number, e.g. `<>0`, `>=31` or `5`.
_NUMBER_FILTER = re.compile(r"(<>|<=|>=|<|>|=)?\s*(-?\d+(?:\.\d+)?)")
# Looker's string filter syntax beyond one pattern: a list, e.g. `Pro,Enterprise`, an escape,
# e.g. `50^%`, `EMPTY`, or a backtick, which the drill's filter expression quotes with.
_STRING_SYNTAX = re.compile(r"[,^`]|\bEMPTY\b", re.IGNORECASE)
# A custom measure's string filter: any of a list, e.g. `"Usage_Credits",Pro,%terraform%`, each
# quoted, without wildcards, or a pattern with Looker's wildcards `%` and `_`, which are LIKE's; or
# all but one exact value, e.g. `-Freemium`.
_EXACT_VALUE = r'"[^"\\]*"|[^-",%_^`\\\s](?:[^",%_^`\\]*[^",%_^`\\\s])?'
_STRING_VALUE = r'"[^"\\]*"|[^-",^`\\\s](?:[^",^`\\]*[^",^`\\\s])?'
_STRING_VALUES = re.compile(f"-(?:{_EXACT_VALUE})|(?:{_STRING_VALUE})(?:,(?:{_STRING_VALUE}))*")
# A date filter's days: a range, e.g. `2025/02/01 to 2025/04/01`, which leaves out its end, or the
# days `before` one or `after` one, which keeps it; or NULL too, e.g. `null,after 2021/07/31`.
_DAY = r"\d{4}/\d{2}/\d{2}"
_DATE_FILTER = re.compile(
    rf"(?:(?P<null>(?i:null)),)?(?:(?P<low>{_DAY}) to (?P<high>{_DAY})"
    rf"|before (?P<before>{_DAY})|after (?P<after>{_DAY}))"
)
# A date filter on the current period or the one before, e.g. `this week`, or `last month`,
# which Looker also writes `1 month ago for 1 month`.
_RELATIVE_DATE = re.compile(
    r"(?P<qualifier>this|last) (?P<unit>week|month|quarter|year)"
    r"|1 (?P<ago>week|month|quarter|year) ago for 1 (?P=ago)",
    re.I,
)
_UNTRANSLATED = "custom measure filter expression it can't translate"
_SKIPPED_JOIN = "custom measure through a join the explore skips"
_THROUGH_SIBLING = "custom measure on a view read through a sibling"
# A Looker expression's tokens: a string, a field, a number, a name, a comparison or punctuation;
# and its spaces and comments, which it drops.
_EXPRESSION_TOKEN = re.compile(
    r'\s+|#[^\n]*|(?P<string>"(?:[^"\\]|\\.)*")|\$\{(?P<field>\w+\.\w+)\}|(?P<number>\d+)'
    r"|(?P<name>[a-z_]+)|(?P<symbol>>=|<=|!=|[=<>(),])",
    re.IGNORECASE,
)
# A field a table calculation reads, e.g. `${x:total}`, or a comment, a string or a filter
# string, e.g. matches_filter's `` `${x}` ``, whose text stays as it is.
_EXPRESSION_FIELD = re.compile(r'#[^\n]*|"(?:[^"\\]|\\.)*"|`[^`]*`|\$\{(\w+)(:\w+)?\}')
# Where a tile or query names fields, as one, a sort on one, e.g. `x desc 0`, or a mapping's keys.
_FIELD_PATHS = (
    "fields pivots sorts hidden_fields hidden_series hidden_pivots.*.measure_names"
    " filters series_* conditional_formatting.fields y_axes.series.id y_axes.series.axisId"
    " join_fields.field_name"
    " query_fields.measures.name query_fields.measures.suggest_dimension"
)

# The dialect the explores' SQL is in, and the converter writes, unless `convert` is given another.
DEFAULT_DIALECT = "bigquery"
# The converter's own SQL, e.g. a timeframe's, is built as BigQuery's, and transpiles to the dialect.
_BIGQUERY = "bigquery"
# The SQL Looker sends the server, for the converted LookML's.
_LOOKML_DIALECT = "trino"
# Stands in for a reference while LookML's SQL parses, e.g. `${accounts.region}`.
_PLACEHOLDER = "__lookml_{}"
# Stands in for a joined view's field in a join key's field, until it moves to the join's `on`.
_JOINED_PLACEHOLDER = "__joined_{}"
# Prefixes a call of a function an explore's `sql_preamble` defines, e.g. `__preamble_median(...)`,
# so sqlglot reads it as that function's rather than as its own of the name, e.g. `MEDIAN`.
_PREAMBLE_CALL = "__preamble_"


type _Template = Callable[[exp.Expr], exp.Expr]

# Looker offers these when a time dimension group omits timeframes or leaves it empty.
_DEFAULT_TIMEFRAMES = (
    "date",
    "day_of_month",
    "day_of_week",
    "day_of_week_index",
    "day_of_year",
    "hour",
    "hour_of_day",
    "minute",
    "month",
    "month_name",
    "month_num",
    "quarter",
    "quarter_of_year",
    "time",
    "time_of_day",
    "week",
    "week_of_year",
    "year",
)
# Looker offers these when a duration dimension group omits intervals.
_DURATION_INTERVALS = ("day", "hour", "minute", "month", "quarter", "second", "week", "year")

# The SQL Looker writes for a dimension group's timeframe, e.g. `${created_month}`.
_TIMEFRAMES: dict[str, _Template] = {
    "raw": lambda sql: sql,
    # `time` is the underlying datetime, but unlike `raw`, Looker converts it.
    "time": lambda sql: sql,
    "date": lambda sql: exp.func("DATE", sql, dialect=_BIGQUERY),
    "month": lambda sql: exp.func(
        "FORMAT_DATETIME", exp.Literal.string("%Y-%m"), sql, dialect=_BIGQUERY
    ),
}
_COUNT_DISTINCT = sqlglot.parse_one("COUNT(DISTINCT :sql)", read=_BIGQUERY)
# Looker's median for BigQuery; other dialects' is MEDIAN, which sqlglot transpiles.
_MEDIAN = sqlglot.parse_one("APPROX_QUANTILES(:sql, 2)[OFFSET(1)]", read=_BIGQUERY)
_AGGREGATES: dict[str, _Template] = {
    "sum": lambda sql: exp.func("COALESCE", exp.func("SUM", sql), 0),
    "count": lambda sql: exp.func("COUNT", sql),
    "count_distinct": lambda sql: exp.replace_placeholders(_COUNT_DISTINCT, sql=sql),
    "average": lambda sql: exp.func("AVG", sql),
    "max": lambda sql: exp.func("MAX", sql),
    "min": lambda sql: exp.func("MIN", sql),
    "median": lambda sql: exp.replace_placeholders(_MEDIAN, sql=sql),
    "number": lambda sql: sql,
}
# The measures Looker aggregates in the converted LookML, see `_Converter.lookml_measure`.
_VALUE_TYPES = ("sum", "count_distinct", "average", "min", "max")
# Looker dedupes these on `sql_distinct_key` before aggregating.
_DISTINCT_AGGREGATES = ("sum_distinct", "average_distinct", "median_distinct")
# A number filter's comparisons, e.g. `<>0`.
_COMPARISONS: dict[str, Callable[[exp.Expr, exp.Expr], exp.Expr]] = {
    "<>": lambda sql, number: sql.neq(number),
    "<=": operator.le,
    ">=": operator.ge,
    "<": operator.lt,
    ">": operator.gt,
    "=": lambda sql, number: sql.eq(number),
}
# As BigQuery's types, which transpile to the dialect's, e.g. `DOUBLE` for Snowflake's FLOAT64.
_PARAMETER_TYPES = {"date": "DATE", "number": "FLOAT64", "string": "STRING"}
# The joins a relationship can express, and Looker's default.
_RELATIONSHIPS = ("many_to_one", "one_to_one", "one_to_many", "many_to_many")
_DEFAULT_RELATIONSHIP = "many_to_one"
_FIELD_KINDS = ("parameters", "filters", "dimensions", "dimension_groups", "measures")
# By a custom measure's type, the types of the measures Looker aggregates it as when built on, as
# its SQL shows, e.g. a `count_distinct` on a `sum` measure sums.
_AGGREGATED_AS_MEASURE = {
    "count_distinct": ("sum", "count", "average_distinct"),
    "sum_distinct": ("sum",),
}
# The parameters of a measure a custom measure of its name can read in its place.
_REUSABLE_MEASURE = {
    "name",
    "type",
    "sql",
    "filters__all",
    "label",
    "description",
    "value_format",
    "value_format_name",
    "hidden",
    "group_label",
    "view_label",
}
# A measure's parameters that leave its number alone, besides its name and filters.
_MEASURE_PRESENTATION = (
    "name",
    "filters__all",
    "label",
    "description",
    "group_label",
    "group_item_label",
    "view_label",
    "value_format",
    "value_format_name",
    "drill_fields",
    "html",
    "link",
    "hidden",
    "tags",
)
# Each explore can add to these, e.g. a relationship to a view only it joins, or a LookML view's
# field only it converts; the rest must agree.
_UNITED = ("calculations", "relationships", *_FIELD_KINDS, "sets")
# Keys holding lists of field references, e.g. `fields: [accounts.core_fields*]`.
_FIELD_LISTS = ("fields", "drill_fields", "required_fields")


@dataclass(frozen=True)
class Conversion:
    fragment: dict[str, Any]
    """A v1 fragment."""
    lookml: dict[str, str]
    """LookML files, keyed by file name."""
    skipped: dict[str, list[str]]
    """Fields left out, e.g. `revenue.owner_label`, keyed by why."""
    groups: dict[str, dict[str, str]] = field(default_factory=dict)
    """By dataset, the group each calculation is listed under in dbt YAML, keyed by its name: its
    LookML field's `group_label`, or `Aggregates` for a measure's and the value it aggregates."""


class _Skip(Exception):
    pass


class _CopiesDiffer(Exception):
    """Copies of a view, see `convert`, whose fields convert differently from the view's."""

    def __init__(self, copies: set[str]) -> None:
        super().__init__(copies)
        self.copies = copies


type _Resolve = Callable[[str, str, str], exp.Expr]
# A field's calculation, its converted LookML's SQL for a `filter` or a parameter, which Looker
# renders, or why it was skipped.
type _Result = exp.Expr | str | _Skip


@dataclass
class _Converter:
    views: dict[str, dict[str, Any]]
    explore: dict[str, Any]
    user_attributes: dict[str, str]
    dialect: str = DEFAULT_DIALECT
    """The dialect the explore's SQL is in, and the fragment's."""
    relationships: dict[str, str] = field(default_factory=dict)
    """By joined view, e.g. `{region_history: current_regions__region_history}`; else its name."""
    renamed: dict[str, set[str]] = field(default_factory=dict)
    """By view, the fields an explore on it renames as they're named like what it joins, so
    the explores that join the view name them alike."""
    timezone: str | None = None
    """Looker's query timezone, which converts the time dimension groups that don't opt out."""
    looker_converts: bool = False
    """Whether Looker's connection has the timezone, so Looker converts the time fields a query
    reads, and only the references in other fields' SQL convert here."""
    back: dict[str, str] = field(default_factory=dict)
    """By joined view, its relationship back to the base, see `back_explores`."""
    copied: dict[str, str] = field(default_factory=dict)
    """By join with `from`, the view it copies, e.g. `{referral_account: accounts}`."""
    base: str = field(init=False)
    parents: dict[str, str] = field(init=False)
    """The view each joined view hangs off."""
    paths: dict[str, list[str]] = field(init=False)
    """The relationship path from the base view to each view in the explore."""
    dropped: dict[str, str] = field(init=False)
    """Why each skipped join is skipped: its relationship, or a skipped join it hangs off."""
    join_order: dict[str, int] = field(init=False)
    """The explore's declaration order, used when sibling joins choose their host."""
    definitions: dict[tuple[str, str], tuple[str, dict[str, Any]]] = field(init=False)
    """Each view's fields by name, except its dimension groups: Looker names a group's fields by its
    timeframes, e.g. `created_date`, so a dimension can share the group's name."""
    groups: dict[tuple[str, str], dict[str, Any]] = field(init=False)
    """Each view's dimension groups by name."""
    columns: dict[str, OrderedSet[str]] = field(init=False)
    """Every `${TABLE}.col` each view's LookML reads."""
    results: dict[tuple[str, str, bool], _Result] = field(default_factory=dict)
    """By view, field name and whether the field is a dimension group."""
    functions: dict[str, exp.Create | str] = field(default_factory=dict)
    """The temporary functions the explores' `sql_preamble`s define, see `_preambles`."""
    native: frozenset[str] = frozenset()
    """The measures that keep their Looker type, e.g. `revenue.total`, see `lookml_measure`."""
    crossing: dict[tuple[str, str], str] = field(default_factory=dict)
    """By view and measure filtering on other views' fields, how it keeps its type, see
    `lookml_measure`: `fold` or `native`."""
    week_start_day: str = "monday"
    """The model's first day of the week, which Looker's week filters start on."""

    def __post_init__(self) -> None:
        self.base = self.explore.get("view_name", self.explore["name"])
        self.parents, self.paths, self.dropped = {}, {self.base: []}, {}
        joins = self.explore.get("joins", [])
        self.join_order = {join["name"]: index for index, join in enumerate(joins)}
        pending = list(joins)
        while pending:
            deferred = []
            for index, join in enumerate(pending):
                view = join["name"]
                if not join.get("sql_on", "").strip() and self.required(view):
                    self.skip_join_without_predicate(join)
                if _relationship(join) not in _RELATIONSHIPS:
                    self.dropped[view] = f"{_relationship(join)} join"
                    continue
                # The compiler keeps a one-to-many join from double counting by telling the joined
                # rows apart by their key.
                if _relationship(join) == "one_to_many" and not self.primary_key(view):
                    self.dropped[view] = "one_to_many join without a primary key"
                    continue
                if not join.get("sql_on", "").strip():
                    self.skip_join_without_predicate(join)
                    continue
                # A relationship binds the parent's values, not a parameter, which would drop the term.
                if _PARAMETER.search(join["sql_on"]):
                    self.dropped[view] = _PARAMETER_JOIN
                    continue
                parents = {match[1] for match in _REF.finditer(join["sql_on"])} - {view}
                # A relationship hangs off one view, so a key read from several, e.g.
                # `coalesce(${a.account_id}, ${b.account_id}) = ${accounts.id}`, has no relationship.
                if len(parents) == 2 and parents <= self.join_order.keys():
                    # Sibling handling needs both paths. A skipped sibling can't host the join.
                    if not (parents & self.dropped.keys()) and not parents <= self.paths.keys():
                        deferred.append(join)
                        continue
                    if host := self.sibling(join, parents):
                        parents = {host}
                if len(parents) != 1:
                    self.dropped[view] = "join on several views"
                    continue
                (parent,) = parents
                if parent in self.dropped:
                    self.dropped[view] = "joined through a skipped join"
                    continue
                if parent not in self.paths:
                    deferred.append(join)
                    continue
                # Looker counts each row of both views once, by their primary keys, as the compiler
                # does by their keys.
                if _relationship(join) == "many_to_many" and not (
                    self.primary_key(view) and self.primary_key(parent)
                ):
                    self.dropped[view] = "many_to_many join without primary keys"
                    continue
                self.parents[view] = parent
                self.paths[view] = [*self.paths[parent], view]
                if deferred:
                    # A newly resolved parent can unblock an earlier child before a later join
                    # tries to reparent it as a sibling.
                    deferred.extend(pending[index + 1 :])
                    break
            if len(deferred) == len(pending):
                unresolved = []
                for join in sorted(deferred, key=lambda join: join["name"]):
                    parents = sorted(
                        {match[1] for match in _REF.finditer(join["sql_on"])} - {join["name"]}
                    )
                    unresolved.append(f"{join['name']} (parent(s): {', '.join(parents)})")
                raise ValueError(
                    f"Explore '{self.explore['name']}' has unresolved joins: {'; '.join(unresolved)}"
                )
            pending = deferred
        # Resolve dependencies first, but keep later iteration and output in LookML's order.
        self.paths = {
            self.base: [],
            **{
                join["name"]: self.paths[join["name"]]
                for join in joins
                if join["name"] in self.paths
            },
        }
        self.definitions, self.groups = {}, {}
        for view in self.paths:
            for kind, definition in self.fields(view):
                if kind == "dimension_groups":
                    self.groups[(view, definition["name"])] = definition
                else:
                    self.definitions[(view, definition["name"])] = (kind, definition)
        self.columns = {
            view: OrderedSet(
                name
                for text in _strings(self.views[view])
                for column in _TABLE_COLUMN.findall(text)
                if (name := _column_name(column, self.dialect)) is not None
            )
            for view in self.paths
        }

    def skip_join_without_predicate(self, join: dict[str, Any]) -> None:
        """Skip an optional field-only join, or explain why a real join needs a predicate."""
        view = join["name"]
        source = self.views.get(view, {})
        sql = (
            [expression for _, definition in self.fields(view) for expression in _sqls(definition)]
            if source
            else []
        )
        has_external_fields = (
            bool(sql)
            and all(_REF.search(expression) for expression in sql)
            and not any(_TABLE_COLUMN.search(expression) for expression in sql)
            and any(
                match[2] and match[1] != view
                for expression in sql
                for match in _REF.finditer(expression)
            )
        )
        modifiers = join.keys() - {"name", "from", "label", "view_label", "fields", "sql_on", "sql"}
        if join.get("type") == "left_outer":
            modifiers.discard("type")
        if join.get("relationship") == "one_to_one":
            modifiers.discard("relationship")
        has_source = {
            "sql_table_name",
            "derived_table",
            "sql_always_where",
            "sql_always_having",
        } & source.keys()
        has_required_dependency = self.required(view)
        if (
            not has_external_fields
            or has_source
            or modifiers
            or join.get("sql", "").strip()
            or has_required_dependency
        ):
            raise ValueError(
                f"{self.explore['name']}'s join {view}: no convertible predicate. "
                "Expected sql_on for a physical or required join."
            )
        self.dropped[view] = "source-less join without a predicate"

    def required(self, view: str) -> bool:
        return view in self.explore.get("always_join", []) or any(
            view in candidate.get("required_joins", [])
            for candidate in self.explore.get("joins", [])
        )

    def sibling(self, join: dict[str, Any], parents: set[str]) -> str | None:
        """
        The view a join on two sibling views hangs off, e.g.

            join: loyalty_history {
              sql_on: ${customer_history.date} = ${loyalty_history.date}
                and ${loyalty_accounts.id} = ${loyalty_history.loyalty_account_id} ;;
            }

        reads `customer_history` and `loyalty_accounts`, which both join `customers` on its
        customer. `loyalty_accounts`, the view joined later, moves under `customer_history` on
        that customer, so `loyalty_history` hangs off `customer_history` and reads
        `loyalty_accounts.id` through the relationship to it, as Looker's join does.

        The moved view is then reached only through the other, while Looker joins it from the
        parent when a query reads nothing else, so it leaves out rows with no match there, e.g. the
        loyalty accounts of a customer with no history.

        Only when both siblings' joins equate fields with the parent's, the join reads the moved
        view's columns without an `or`, and the moved view has a primary key and no joins of its
        own.
        """
        # Its relationship's key matches both views' fields, where an `or` matches either.
        if (
            self.base in parents
            or not parents <= self.paths.keys()
            or _predicate(join["sql_on"], self.dialect) is None
        ):
            return None
        host, sibling = sorted(parents, key=self.join_order.__getitem__)
        dimensions = {d["name"]: d.get("sql") for d in self.views[sibling].get("dimensions", [])}
        for match in _REF.finditer(join["sql_on"]):
            target, name = _target(join["name"], match)
            if target == sibling and not _TABLE_COLUMN.fullmatch(dimensions.get(name) or ""):
                return None
        parent = self.parents[host]
        on = _equalities(self.join_by_view(sibling)["sql_on"], parent, sibling)
        if on is not None and self.parents[sibling] == host:
            # Moved by an earlier join.
            return host
        host_fields = dict(_equalities(self.join_by_view(host)["sql_on"], parent, host) or [])
        if (
            on is None
            or self.parents[sibling] != parent
            or not all(field in host_fields for field, _ in on)
            or self.primary_key(sibling) is None
            or sibling in self.parents.values()
        ):
            return None
        self.parents[sibling] = host
        self.paths[sibling] = [*self.paths[host], sibling]
        return host

    def check_moved_rows(self, view: str, join: str | None = None) -> None:
        """
        Skips a custom measure whose field in `view`'s rows, or read by `join`'s `sql_on`, reads
        the views `sibling` moves on its path otherwise than Looker's joins do. Looker joins a
        moved view from its own parent, so it has rows the sibling it moves under doesn't match,
        which the converted path leaves out, unless a join after it on the path, or `join`, e.g.
        the one it moves for, equates a column of the sibling's, and so has no row without it. A
        join's own key matches the rows of the path that reaches it.
        """
        if view == join:
            return
        path = self.paths.get(view, [])
        for index, moved in enumerate(path):
            host = self.parents[moved]
            if host in _views_read(self.join_by_view(moved)["sql_on"]):
                continue
            if not any(
                _TABLE_COLUMN.fullmatch(self.name(host, name)[1].get("sql", ""))
                for later in [*path[index + 1 :], *([join] if join else [])]
                for name in _equated_fields(
                    self.join_by_view(later)["sql_on"], later, host, self.dialect
                )
            ):
                raise _Skip(_THROUGH_SIBLING)

    def back_explores(self) -> dict[str, dict[str, Any]]:
        """
        By view joined off the base on its primary key whose fields read the base, the explore on
        the view that joins the base back, e.g. for `items` reading `${orders.user_id}` in

            explore: orders { join: items { sql_on: ${orders.id} = ${items.order_id} ;; } }

        an explore `items` joining `orders` on `${items.order_id} = ${orders.id}`. Each item has one
        order, so its fields read the order's dimensions through that relationship without double
        counting.

        Looker left joins the view, so a base row the view doesn't match still has the base's
        values, where the view reads none: a field reading the base is NULL for an order without
        items, and a measure doesn't count it.
        """
        explores = {}
        for join in self.joins():
            view = join["name"]
            pairs = _equalities(join["sql_on"], self.base, view) or []
            if (
                self.parents[view] == self.base
                and [key for key, _ in pairs] == [self.primary_key(self.base)]
                and (
                    any(
                        _target(view, match)[0] == self.base
                        for match in _REF.finditer(json.dumps(self.views[view]))
                    )
                    # A filter names its field without `${...}`, e.g. `[orders.status: "paid"]`.
                    or any(
                        name.rsplit(".", 1)[0] == self.base
                        for _, field in self.fields(view)
                        for name, _ in self.filters(view, field)
                    )
                )
            ):
                ((key, field),) = pairs
                sql_on = f"${{{view}.{field}}} = ${{{self.base}.{key}}}"
                explores[view] = {"name": view, "joins": [{"name": self.base, "sql_on": sql_on}]}
        return explores

    def joins(self) -> list[dict[str, Any]]:
        """The explore's joins that relationships can express."""
        return [join for join in self.explore.get("joins", []) if join["name"] in self.parents]

    def fields(self, view: str) -> Iterator[tuple[str, dict[str, Any]]]:
        for kind in _FIELD_KINDS:
            for definition in self.views[view].get(kind, []):
                yield kind, definition

    def definition(self, view: str, name: str, kind: str = "") -> tuple[str, dict[str, Any]]:
        """A field's kind and definition, or empty ones when `view` has no such field: the
        dimension group's of that name for `kind` `dimension_groups`, else any other field's."""
        if kind == "dimension_groups":
            group = self.groups.get((view, name))
            return (kind, group) if group else ("", {})
        return self.definitions.get((view, name), ("", {}))

    def result(self, view: str, name: str, kind: str = "") -> _Result:
        """The field's result, a dimension group's for `kind` `dimension_groups`, see
        `definition`."""
        key = (view, name, kind == "dimension_groups")
        if key not in self.results:
            try:
                self.results[key] = self.convert(view, *self.definition(view, name, kind))
            except _Skip as skip:
                self.results[key] = skip
        return self.results[key]

    def convert(self, view: str, kind: str, definition: dict[str, Any]) -> exp.Expr | str:
        match kind:
            case "filters" if "sql" in definition:
                return self.filter_sql(view, definition["sql"])
            # Parameters and filters without SQL stay in Looker as input declarations.
            case "parameters" | "filters":
                return ""
            case "measures":
                return self.measure(view, definition)
            case "dimensions" if "value_of" in definition:
                return self.value(view, definition)
            case _:
                return self.dimension(view, definition, self.reference)

    def value(self, view: str, definition: dict[str, Any]) -> exp.Expr:
        """A measure's hidden value, see `lookml_measure`, with the measure's filters on other
        views' fields when it folds them, read through the relationships as its metric reads them."""
        sql = self.dimension(view, definition, self.reference)
        measure_name = definition["value_of"]
        if self.crossing.get((view, measure_name)) != "fold":
            return sql
        # Only the explores converting the measure read the value, so they agree on its fields.
        if isinstance(skip := self.result(view, measure_name), _Skip):
            raise skip
        _, measure = self.definition(view, measure_name)
        conditions = [
            _condition(self.reference(view, target, field_name), value, self.datatype(name))
            for name, value in self.filters(view, measure)
            for target, _, field_name in [name.rpartition(".")]
            if target != view
        ]
        return exp.case().when(exp.and_(*conditions), sql).else_(exp.null())

    def measure(self, view: str, definition: dict[str, Any]) -> exp.Expr:
        measure_type = definition["type"]
        distinct_key = None
        if measure_type in _DISTINCT_AGGREGATES:
            # Each dataset aggregates at its key's grain before it joins, which is the dedupe
            # Looker does on the primary key; any other key dedupes within the view.
            if "sql_distinct_key" in definition and not (
                self.key(view) and self.is_primary_key(view, definition["sql_distinct_key"])
            ):
                distinct_key = self.translate(view, definition["sql_distinct_key"], self.reference)
            elif not self.key(view):
                raise _Skip(f"{measure_type} without a primary key")
            measure_type = measure_type.removesuffix("_distinct")
        aggregate = _AGGREGATES.get(measure_type)
        if measure_type == "median" and self.dialect != _BIGQUERY:
            aggregate = lambda sql: exp.Median(this=sql)  # noqa: E731
        if aggregate is None:
            raise _Skip(f"measure type {definition['type']}")
        sql = (
            self.translate(view, definition["sql"], self.reference)
            if "sql" in definition
            else exp.Literal.number(1)
        )
        conditions = [
            _condition(self.reference(view, *name.rsplit(".", 1)), value, self.datatype(name))
            for name, value in self.filters(view, definition)
        ]
        if conditions:
            sql = exp.case().when(exp.and_(*conditions), sql).else_(exp.null())
        if distinct_key is not None:
            # Looker counts each key's value once, taking it to be the same on all its rows.
            sql = exp.Per(this=exp.func("MAX", sql), expressions=[distinct_key])
        return aggregate(sql)

    def is_primary_key(self, view: str, sql: str) -> bool:
        """Whether `sql` is the SQL of the view's primary key, e.g. `${id}` or `${TABLE}.id`."""

        def own_columns(_: str, target: str, name: str) -> exp.Expr:
            # Another view's field keeps its view, as its columns can share the key's name.
            if target != view:
                return exp.column(name, target)
            return self.expand(target, name, own_columns)

        primary_key = next(
            definition
            for kind, definition in self.fields(view)
            if kind == "dimensions" and definition.get("primary_key") == "yes"
        )
        return self.translate(view, sql, own_columns) == self.dimension(
            view, primary_key, own_columns
        )

    def dimension(
        self,
        view: str,
        definition: dict[str, Any],
        resolve: _Resolve,
        *,
        convert_timezone: bool = True,
    ) -> exp.Expr:
        """A dimension's SQL as Looker renders it: a `case` one as a CASE, a `date` one as a
        DATE, and a dimension group's as a DATETIME, in the timezone when it converts."""
        if "case" in definition:
            lookml_case = definition["case"]
            if "else" not in lookml_case:
                raise _Skip("case without else")
            sql_case = exp.case()
            for when in lookml_case["whens"]:
                sql_case = sql_case.when(
                    self.translate(view, when["sql"], resolve), exp.Literal.string(when["label"])
                )
            return sql_case.else_(exp.Literal.string(lookml_case["else"]))
        if "sql" not in definition:
            raise _Skip("dimension without sql")
        sql = self.translate(view, str(definition["sql"]), resolve)
        # A date Looker converts stays a time, so Looker can take its date in the timezone.
        if definition.get("type") == "date" and not (
            self.looker_converts and self.converts(definition)
        ):
            return _TIMEFRAMES["date"](sql)
        if definition.get("type") in ("date", "time"):
            # Without a timezone on the connection, Looker converts nothing, so converting here
            # matches what Looker renders. Otherwise the time is one without a timezone, e.g.
            # BigQuery's DATETIME or Snowflake's TIMESTAMP_NTZ.
            if convert_timezone and self.converts(definition) and not self.looker_converts:
                return self.convert_tz(sql)
            return exp.cast(sql, "DATETIME", dialect=_BIGQUERY)
        return sql

    def converts(self, definition: dict[str, Any]) -> bool:
        """Whether Looker converts a time field: a dimension group or a date that doesn't opt
        out, and never a `datatype: date`."""
        return bool(
            self.timezone
            and definition.get("type") in ("time", "date")
            and definition.get("convert_tz") != "no"
            and definition.get("datatype") != "date"
        )

    def convert_tz(self, sql: exp.Expr) -> exp.Expr:
        """A UTC time as a DATETIME in the timezone, i.e. a time without one."""
        assert self.timezone is not None
        zone = exp.Literal.string(self.timezone)
        if self.dialect == _BIGQUERY:
            return exp.func("DATETIME", sql, zone, dialect=_BIGQUERY)
        return exp.ConvertTimezone(
            source_tz=exp.Literal.string("UTC"), target_tz=zone, timestamp=sql
        )

    @staticmethod
    def filters(view: str, measure: dict[str, Any]) -> list[tuple[str, str]]:
        """A measure's `filters`, in either form: `{field, value}` or `[field: value, ...]`, by
        the field's name in the explore, e.g. `revenue.tier`, and once each, as LookML can state
        a filter in both."""
        # Looker only filters the measures that aggregate.
        if measure.get("type") == "number":
            return []
        filters = []
        for entry in measure.get("filters__all", []):
            match entry:
                case {"field": name, "value": value}:
                    filters.append((name, value))
                case list():
                    filters.extend(pair for item in entry for pair in item.items())
        # Looker reads an empty value as any value.
        return list(
            dict.fromkeys(
                (name if "." in name else f"{view}.{name}", value)
                for name, value in filters
                if value
            )
        )

    def datatype(self, name: str) -> str:
        """The type of the field a filter names, e.g. `accounts.region`: a dimension's, or `date`
        for a dimension group's timeframe, e.g. `accounts.closed_quarter`."""
        view, _, field_name = name.rpartition(".")
        kind, definition = self.definition(view, field_name)
        match kind:
            case "dimensions":
                return str(definition.get("type", "string"))
            case "measures":
                return "measure"
        return "date"

    def translate(self, view: str, sql: str, resolve: _Resolve) -> exp.Expr:
        """Parses LookML `sql` into an expression on `view`'s dataset: its `${TABLE}.col` is the
        column, its parameters and query flags placeholders, e.g. `:since`, an `if` on flags a
        CASE, and a reference what `resolve` makes of it."""
        if any(
            self.definition(view, name)[1].get("type") == "unquoted"
            for name in _PARAMETER.findall(sql)
        ):
            raise _Skip("unquoted parameter substitution")
        sql = _PARAMETER_VALUE.sub(lambda match: f":{_value_flag(match)}", sql)
        sql = _QUERY_FLAG.sub(lambda match: f":{_flag(match)}", _PARAMETER.sub(r":\1", sql))
        # Each reference and `if`, by the placeholder standing in for it while the SQL parses.
        nodes: dict[str, exp.Expr] = {}

        def stand_in(node: exp.Expr) -> str:
            name = _PLACEHOLDER.format(len(nodes))
            nodes[name] = node
            return f":{name}"

        def flag_if(match: re.Match[str]) -> str:
            # Liquid has no precedence, and reads `a and b or c` as `a and (b or c)`.
            *rest, last = re.split(r"\s+(and|or)\s+", match[1])
            condition: exp.Expr = exp.var(last)
            for operand, connective in reversed(list(zip(rest[::2], rest[1::2], strict=True))):
                combine = exp.and_ if connective == "and" else exp.or_
                condition = combine(exp.var(operand), condition)
            then, otherwise = (
                self.translate(view, branch, resolve) for branch in match.groups()[1:]
            )
            return stand_in(exp.case().when(condition, then).else_(otherwise))

        def reference(match: re.Match[str]) -> str:
            return stand_in(resolve(view, *_target(view, match)))

        sql = _FLAG_IF.sub(flag_if, sql)
        if _LIQUID.search(sql):
            raise _Skip("Liquid")
        # A column stands in too, so one named like a keyword, e.g. `end`, parses.
        sql = _TABLE_COLUMN.sub(lambda match: stand_in(exp.column(self.column(match[1]))), sql)
        sql = _REF.sub(reference, sql)
        try:
            parsed = sqlglot.parse_one(
                _calls_apart(sql, self.functions, self.dialect), read=self.dialect
            )
        except SqlglotError:
            raise _Skip("SQL it can't parse") from None
        names = {placeholder.name for placeholder in parsed.find_all(exp.Placeholder)}
        # A stand-in the SQL doesn't read as a placeholder, e.g. in a string, can't be replaced.
        if not nodes.keys() <= names:
            raise _Skip("SQL it can't parse")
        # Parameters stay as the fragment reads them, e.g. `:since`, rather than BigQuery's `@since`.
        return exp.replace_placeholders(
            parsed, **{name: nodes.get(name, exp.var(f":{name}")) for name in names}
        ).transform(self.inline_call)

    def inline_call(self, node: exp.Expr) -> exp.Expr:
        """
        A call of a function an explore's `sql_preamble` defines, which the semantic layer
        doesn't run, as the function's body on the call's arguments, cast to the parameters' types
        and the result to the function's, as the warehouse coerces them. A call in the body inlines
        too.
        """
        if not (isinstance(node, exp.Anonymous) and node.name.startswith(_PREAMBLE_CALL)):
            return node
        function = self.functions[node.name.removeprefix(_PREAMBLE_CALL).upper()]
        if isinstance(function, str):
            raise _Skip(f"calls {function}")
        name = function.this.this.name.removeprefix(_PREAMBLE_CALL)
        parameters = function.this.expressions
        if len(node.expressions) != len(parameters):
            raise _Skip(f"calls {name} with {len(node.expressions)} arguments")
        # A function's parameters' names are case-insensitive, e.g. BigQuery's and Snowflake's.
        arguments = {
            parameter.name.lower(): argument
            if parameter.args["kind"].is_type(exp.DataType.Type.VARIANT)
            else exp.cast(argument, parameter.args["kind"])
            for parameter, argument in zip(
                parameters, cast(list[exp.Expr], node.expressions), strict=True
            )
        }

        # A parameter's name can also be a subquery's alias, e.g. `UNNEST(x) AS x`, or qualify a
        # struct's field, e.g. `s.v`, which a call's arguments don't replace.
        aliases = {
            name.name.lower()
            for alias in function.expression.find_all(exp.TableAlias)
            for name in [alias.this, *alias.columns]
            if name
        }
        tables = {column.table.lower() for column in function.expression.find_all(exp.Column)}
        if (aliases | tables) & arguments.keys():
            raise _Skip(f"calls {name}, whose body names a table like a parameter")

        def argument(part: exp.Expr) -> exp.Expr:
            if not (
                isinstance(part, exp.Column) and not part.table and part.name.lower() in arguments
            ):
                return part
            value = arguments[part.name.lower()]
            # A warehouse reads no outer aggregate in a subquery, e.g. `ARRAY_AGG(x)` in
            # `(SELECT AVG(n) FROM UNNEST(ARRAY_AGG(x)) AS n)`, while a call aggregates it first.
            if value.find(exp.AggFunc) and part.find_ancestor(exp.Query):
                raise _Skip(f"calls {name}, whose body reads an aggregate in a subquery")
            return value.copy()

        body = cast(exp.Expr, function.expression).transform(argument)
        if returns := function.find(exp.ReturnsProperty):
            body = exp.cast(body, returns.this)
        try:
            inlined: exp.Expr = body.transform(self.inline_call)
        except RecursionError:
            raise _Skip(f"calls {name}, which calls itself") from None
        return inlined

    def column(self, text: str) -> str:
        """The name of the column `${TABLE}.<text>` reads, see `_column_name`."""
        name = _column_name(text, self.dialect)
        if name is None:
            raise _Skip("reads a column whose name is case-sensitive")
        return name

    def filter_sql(self, view: str, sql: str) -> str:
        """A `filter` field's SQL as the converted LookML writes it, with its columns and
        references read by their views' names. Looker renders its `{% condition %}` into SQL,
        so it stays a template."""
        sql = _TABLE_COLUMN.sub(
            lambda match: _path([*self.lookml_path(view), self.column(match[1])]).sql(
                _LOOKML_DIALECT
            ),
            sql,
        )

        def reference(match: re.Match[str]) -> str:
            return self.path(*_target(view, match)).sql(_LOOKML_DIALECT)

        return _REF.sub(reference, sql)

    def joined_names(self, view: str) -> set[str]:
        """The names of what the explore joins, when `view` is its base."""
        if view != self.base:
            return set()
        return {*self.paths, *self.relationships.values()} - {self.base}

    def calculation(self, view: str, kind: str, name: str) -> str:
        """The dataset field a LookML field converts to, see `_normalized`, renamed when it would
        shadow a column, or, e.g. `orders__users`, a view the explore joins, as the relationship to
        it and its role are named like it."""
        field_name = _normalized(name, self.dialect)
        if field_name in self.renamed.get(view, set()) | self.joined_names(view):
            return f"{view}__{field_name}"
        if kind == "dimensions" and _is_column(self.result(view, name), field_name):
            return field_name
        calculation = (
            _normalized(f"{name}_raw", self.dialect) if kind == "dimension_groups" else field_name
        )
        if calculation in self.columns[view]:
            return f"{calculation}_{kind.removesuffix('s')}"
        return calculation

    def name(self, view: str, name: str) -> tuple[str, dict[str, Any], str, _Template]:
        """The kind and definition of the field a reference reads, its calculation, and the
        template applied to it. As in Looker, `${created}` reads a dimension, and `${created_date}`
        a dimension group's timeframe, even beside a dimension `created`."""
        kind, definition = self.definition(view, name)
        template = _TIMEFRAMES["raw"]
        if kind not in ("dimensions", "measures"):
            group, _, timeframe = name.rpartition("_")
            kind, definition = self.definition(view, group, "dimension_groups")
            if not kind or timeframe not in _TIMEFRAMES:
                raise _Skip("references a field that isn't a dimension or measure")
            name, template = group, _TIMEFRAMES[timeframe]
        if isinstance(self.result(view, name, kind), _Skip):
            raise _Skip("references a skipped field")
        # Looker's own model also converts the times other fields' SQL reads. That SQL runs here,
        # out of the connection's reach, so it converts here, while the time field itself stays UTC
        # for Looker. A date's field is its time too, see `dimension`; a `raw` one never converts.
        if self.looker_converts and self.converts(definition):
            if definition.get("type") == "date":
                template = _TIMEFRAMES["date"]
            if template is not _TIMEFRAMES["raw"]:
                timeframe_template = template
                template = lambda sql: timeframe_template(  # noqa: E731
                    self.convert_tz(
                        exp.func("TIMESTAMP", sql, dialect=_BIGQUERY)
                        if self.dialect == _BIGQUERY
                        else sql
                    )
                )
        return kind, definition, self.calculation(view, kind, name), template

    def reference(self, view: str, target: str, name: str) -> exp.Expr:
        """A reference by name, through the relationships from `view` to `target`."""
        prefix = self.paths[view]
        path = self.paths.get(target)
        if target == self.base and view in self.back:
            kind, definition, calculation, template = self.name(target, name)
            # Only a dimension on the base's own columns: a measure read for each of the view's
            # rows would count its base row as many times.
            if kind != "measures" and all(
                _reads_own_view(self.views[target], sql) for sql in _sqls(definition)
            ):
                return template(_path([self.back[view], calculation]))
        if path is None or path[: len(prefix)] != prefix:
            raise _Skip("references a view it doesn't join")
        _, _, calculation, template = self.name(target, name)
        return template(_path([*self.relationship_path(path[len(prefix) :]), calculation]))

    def relationship_name(self, view: str) -> str:
        return self.relationships.get(view, view)

    def relationship_path(self, views: list[str]) -> list[str]:
        return [self.relationship_name(view) for view in views]

    def dataset_name(self, view: str) -> str:
        """A copy reads the dataset of the view it copies, which has the same fields."""
        return self.copied.get(view, view)

    def path(self, view: str, name: str) -> exp.Expr:
        """A reference as the converted LookML writes it, e.g. `accounts.account_facts.region`."""
        _, _, calculation, template = self.name(view, name)
        return template(_path([*self.lookml_path(view), calculation]))

    def lookml_path(self, view: str) -> list[str]:
        """How the converted LookML reads a view from the base dataset: the base by its name, a
        joined view through its relationships, e.g. `accounts.account_facts`."""
        return [view] if view == self.base else self.relationship_path(self.paths[view])

    def inline(self, view: str, target: str, name: str) -> exp.Expr:
        """A reference expanded to its columns, since join keys can't read calculations."""
        return self.expand(target, name, self.inline)

    def expand(self, view: str, name: str, resolve: _Resolve) -> exp.Expr:
        """The field's SQL on its view's columns, with its references what `resolve` makes of them."""
        kind, definition, _, template = self.name(view, name)
        # A dimension group's raw timeframe is the UTC timestamp used as a join key. Its other
        # timeframes follow Looker's connection-timezone conversion when Looker isn't converting.
        raw = kind == "dimension_groups" and name.endswith("_raw")
        return template(self.dimension(view, definition, resolve, convert_timezone=not raw))

    def parameters(self, view: str) -> dict[str, tuple[str, dict[str, Any]]]:
        """The parameters `view`'s LookML reads, by name: the Liquid Looker renders as their
        argument, and their definition. A query flag is one too, e.g. `region_in_query` for
        `accounts.region._in_query`, or `mode_is_include` for
        `accounts.mode._parameter_value == 'include'`, and NULL when false."""
        lookml = json.dumps(self.views[view])
        # The explore reads them, so by their view, e.g. `accounts.min_employees`.
        parameters = {
            name: (
                f"{{% parameter {view}.{name} %}}",
                _parameter(self.definition(view, name)[1], self.dialect),
            )
            for name in _PARAMETER.findall(lookml)
            if self.definition(view, name)[1].get("type") != "unquoted"
        }
        for match in _QUERY_FLAG.finditer(lookml):
            parameters[_flag(match)] = (
                f"{{% if {match[0]} %}}TRUE{{% else %}}NULL{{% endif %}}",
                {"datatype": "BOOL", "default": None},
            )
        # Looker renders a filter's Liquid itself, see `filter_sql`.
        for match in _PARAMETER_VALUE.finditer(json.dumps(_without(self.views[view], "filters"))):
            target, name, value = match[1] or view, match[2], match[3]
            condition = f"{target}.{name}._parameter_value == '{value}'"
            # Other clients leave it out, which is NULL, as Looker's is when false.
            flag: dict[str, Any] = {"datatype": "BOOL", "default": None}
            # Clients other than Looker leave it out, so it's TRUE for the parameter's default.
            # Looker quotes a string parameter's value, e.g. `'include'`, so only an unquoted one's
            # can match.
            definition = self.definition(target, name)[1]
            if definition.get("type") == "unquoted" and definition.get("default_value") == value:
                flag["default"] = "TRUE"
            parameters[_value_flag(match)] = (
                f"{{% if {condition} %}}TRUE{{% else %}}NULL{{% endif %}}",
                flag,
            )
        return parameters

    def resolve_user_attributes(self, sql: str) -> str:
        return _USER_ATTRIBUTE.sub(lambda match: self.user_attributes[match[1]], sql)

    def calculations(self, view: str) -> dict[str, exp.Expr]:
        calculations = {}
        for kind, definition in self.fields(view):
            match self.result(view, definition["name"], kind):
                case exp.Expr() as result:
                    calculation = self.calculation(view, kind, definition["name"])
                    if not _is_column(result, calculation):
                        calculations[calculation] = result
        for join in self.joins():
            if join["name"] != view:
                continue
            for match in _REF.finditer(join["sql_on"]):
                target, name = _target(join["name"], match)
                if target == view and (utc_raw := self.utc_raw_calculation(view, name)):
                    calculations[utc_raw[0]] = utc_raw[1]
        return calculations

    def utc_raw_calculation(self, view: str, name: str) -> tuple[str, exp.Expr] | None:
        """UTC SQL for a parameterized field that references a converting raw timeframe."""
        if self.looker_converts or not self.timezone:
            return None

        def is_converting_raw(target: str, field: str) -> bool:
            direct_kind = self.definition(target, field)[0]
            group, separator, timeframe = field.rpartition("_")
            kind, definition = self.definition(target, group, "dimension_groups")
            return (
                direct_kind not in ("dimensions", "measures")
                and separator == "_"
                and timeframe == "raw"
                and kind == "dimension_groups"
                and self.converts(definition)
            )

        converts_raw = is_converting_raw(view, name)

        def expand_reference(source: str, target: str, field: str) -> exp.Expr:
            nonlocal converts_raw
            if target != view:
                return self.reference(source, target, field)
            converts_raw = converts_raw or is_converting_raw(target, field)
            return self.expand(target, field, expand_reference)

        sql = self.expand(view, name, expand_reference)
        if not converts_raw or not any(
            isinstance(node, exp.Var) and node.name.startswith(":")
            for node in sql.find_all(exp.Var)
        ):
            return None

        occupied = set(self.columns[view])
        for field_kind, definition in self.fields(view):
            result = self.result(view, definition["name"], field_kind)
            if isinstance(result, exp.Expr):
                field_name = definition["name"]
                occupied.update(
                    {
                        self.calculation(view, field_kind, field_name),
                        _normalized(field_name, self.dialect),
                        _normalized(f"{view}__{field_name}", self.dialect),
                    }
                )
        base = _normalized(f"__metricflow_utc_{name}", self.dialect)
        calculation, suffix = base, 1
        while calculation in occupied:
            suffix += 1
            calculation = f"{base}_{suffix}"
        return calculation, sql

    def field_docs(self, view: str) -> dict[str, dict[str, Any]]:
        """Each converted field's LookML `label` and `description`, and `meta.hidden` when Looker
        hides it, by the name of the dataset field it converts to."""
        docs: dict[str, dict[str, Any]] = {}
        for kind, definition in self.fields(view):
            if isinstance(self.result(view, definition["name"], kind), _Skip):
                continue
            name = self.calculation(view, kind, definition["name"])
            docs[name] = _docs(definition)
            # A dimension that reads its column documents it in every explore, so the views
            # explores share agree even where one renames the field, e.g. `items__products`.
            column = _normalized(definition["name"], self.dialect)
            if kind == "dimensions" and _is_column(self.result(view, definition["name"]), column):
                docs.setdefault(column, docs[name])
        return docs

    def dataset(self, view: str) -> dict[str, Any]:
        calculations = self.calculations(view)
        docs = self.field_docs(view)
        definition = self.views[view]
        source: dict[str, Any]
        parameters = {name: parameter for name, (_, parameter) in self.parameters(view).items()}
        if "derived_table" in definition:
            derived_sql = definition["derived_table"]["sql"]
            unquoted = [
                name
                for name in _PARAMETER.findall(derived_sql)
                if self.definition(view, name)[1].get("type") == "unquoted"
            ]
            if unquoted:
                raise ValueError(
                    f"{view}'s derived_table uses unquoted parameter {unquoted[0]}, "
                    "which can't be bound in source SQL"
                )
            sql = self.resolve_user_attributes(derived_sql)
            sql = _QUERY_FLAG.sub(_flag, _PARAMETER.sub(r"{{ \1 }}", sql))
            source = {"type": "sql", "sql": sql}
        else:
            location = self.resolve_user_attributes(definition["sql_table_name"])
            # A dataset has one location, so the explore or a join can't read another table.
            node = self.explore if view == self.base else self.join_by_view(view)
            override = self.resolve_user_attributes(node.get("sql_table_name", location))
            if override != location:
                raise ValueError(
                    f"{self.explore['name']} reads {view} from {override}, not {location}"
                )
            source = {"location": location}
        source["columns"] = [
            {"name": column, **docs.get(column, {})} for column in self.columns[view]
        ]
        return {
            **_docs(definition, view=self.dataset_name(view)),
            "source": source,
            "primary_key": self.key(view),
            "parameters": _named(parameters),
            "calculations": [
                {"name": name, "expr": expr.sql(self.dialect), **docs.get(name, {})}
                for name, expr in calculations.items()
            ],
        }

    def primary_key(self, view: str) -> str | None:
        """The name of the view's `primary_key: yes` dimension."""
        for kind, definition in self.fields(view):
            if kind == "dimensions" and definition.get("primary_key") == "yes":
                return str(definition["name"])
        return None

    def key(self, view: str) -> list[str]:
        """The field of the view's `primary_key: yes` dimension, or none when it's skipped."""
        name = self.primary_key(view)
        if name is None or isinstance(self.result(view, name), _Skip):
            return []
        return [self.calculation(view, "dimensions", name)]

    def join(self, join: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """
        Bind parent expressions to the joined dataset's columns or key condition.

        A parent field that reads the joined view, e.g. `coalesce(${TABLE}.day, ${accounts.day})`,
        can't be a key, which reads only its own dataset: `on` reads it instead, with a key for each
        of its columns and parameters, e.g. `coalesce(:revenue__day, day)`.
        """
        view = join["name"]
        key: dict[str, exp.Expr] = {}

        def add_key(name: str, expr: exp.Expr) -> exp.Expr:
            """`:name`, or a name apart from another key's, e.g. a field and a column `day`."""
            key_name, suffix = name, 1
            while key.get(key_name, expr) != expr:
                suffix += 1
                key_name = f"{name}_{suffix}"
            key[key_name] = expr
            return exp.var(f":{key_name}")

        def bind(_: str, target: str, name: str) -> exp.Expr:
            if target == view:
                sql = self.inline(view, view, name)
                # A key's placeholders are what the relationship binds, so the joined view's own
                # parameters stay in its calculation, which reads them.
                if any(
                    isinstance(node, exp.Var) and node.name.startswith(":")
                    for node in sql.find_all(exp.Var)
                ):
                    field = self.name(view, name)
                    if utc_raw := self.utc_raw_calculation(view, name):
                        return field[3](exp.column(utc_raw[0]))
                    return field[3](exp.column(field[2]))
                return sql
            host = self.parents[view]
            if self.parents.get(target) == host:
                # A sibling, see `sibling`, read through the relationship to it.
                relationship = self.relationship_name(target)
                sql = self.inline(target, target, name).transform(
                    lambda node: (
                        exp.column(node.name, relationship)
                        if isinstance(node, exp.Column)
                        else node
                    )
                )
                return add_key(f"{target}__{name}", sql)
            if target == self.parents.get(host):
                # A view moved under its sibling, see `sibling`, reads its parent's field on it.
                fields = dict(_equalities(self.join_by_view(host)["sql_on"], target, host) or [])
                return add_key(f"{target}__{name}", self.inline(host, host, fields[name]))
            joined: dict[str, exp.Expr] = {}

            def read_joined(_: str, reference: str, field_name: str) -> exp.Expr:
                if reference != view:
                    return self.expand(reference, field_name, read_joined)
                placeholder = _JOINED_PLACEHOLDER.format(len(joined))
                joined[placeholder] = self.inline(view, view, field_name)
                return exp.var(f":{placeholder}")

            sql = self.expand(target, name, read_joined)
            if not joined:
                # Named apart from `accounts.account_id`, which reads the joined row, NULL when
                # the join doesn't match.
                return add_key(f"{target}__{name}", sql)

            def bind_parent(node: exp.Expr) -> exp.Expr:
                # The joined dataset has neither the parent's columns nor its parameters, e.g.
                # `:since`.
                if isinstance(node, exp.Column):
                    return add_key(f"{target}__{node.name}", node.copy())
                # A parameter is `:since`; a bare `Var` is a keyword, e.g. `MONTH`.
                parameter = node.name.removeprefix(":") if isinstance(node, exp.Var) else None
                if parameter and parameter != node.name and parameter not in joined:
                    return add_key(f"{target}__{parameter}", node.copy())
                return node

            sql = sql.transform(bind_parent)
            return sql.transform(
                lambda node: (
                    joined.get(node.name.removeprefix(":"), node)
                    if isinstance(node, exp.Var)
                    else node
                )
            )

        on = self.translate(view, join["sql_on"], bind)
        relationship_key = [
            {"name": name, "expr": expr.sql(self.dialect)} for name, expr in key.items()
        ]
        many = _relationship(join) in ("one_to_many", "many_to_many")
        if many and not self.key(view):
            raise _Skip(f"{_relationship(join)} join on a primary key that doesn't convert")
        return {"on": on.sql(self.dialect), "many": many}, relationship_key

    def join_by_view(self, view: str) -> dict[str, Any]:
        return next(join for join in self.joins() if join["name"] == view)

    def joins_by_view(self) -> dict[str, tuple[dict[str, Any], list[dict[str, Any]]]]:
        """Each joined view's `join`; one that can't convert fails the explore."""
        joins = {}
        for join in self.joins():
            try:
                joins[join["name"]] = self.join(join)
            except _Skip as skip:
                raise ValueError(f"{self.explore['name']}'s join {join['name']}: {skip}") from None
        return joins

    def reach(self, view: str, targets: set[str]) -> str | None:
        """How the explore joins `targets` beneath `view`: `to_one` when only through to-one
        joins, else `to_many`, or None when it doesn't join them all beneath it."""
        prefix = self.paths[view]
        joined = []
        for target in targets:
            path = self.paths.get(target)
            if path is None or path[: len(prefix)] != prefix:
                return None
            joined += path[len(prefix) :]
        if all(
            _relationship(self.join_by_view(name)) in ("many_to_one", "one_to_one")
            for name in joined
        ):
            return "to_one"
        return "to_many"

    def lists(self, view: str, name: str) -> bool:
        """Whether the explore lets a query read `view`'s field `name`: its join's `fields:` list
        it, or there's none."""
        join = next((join for join in self.joins() if join["name"] == view), None)
        if join is None or "fields" not in join:
            return True
        names = {d["name"] for kind, d in self.fields(view) if kind != "dimension_groups"}
        sets = {entry["name"]: entry["fields"] for entry in self.views[view].get("sets", [])}
        return name in _selected_fields(view, join["fields"], names, sets)

    def skipped(self) -> dict[str, list[str]]:
        skipped: dict[str, list[str]] = {}
        for view in self.paths:
            for kind, definition in self.fields(view):
                result = self.result(view, definition["name"], kind)
                if isinstance(result, _Skip):
                    skipped.setdefault(str(result), []).append(f"{view}.{definition['name']}")
        # A measure's hidden value reads the measure's SQL, so it's reported with the measure.
        return {
            reason: [
                name
                for name in names
                if not (name.endswith("_value") and name.removesuffix("_value") in names)
            ]
            for reason, names in skipped.items()
        }

    def prune(self, view: str, entries: list[str], *, omitted_joins: bool = False) -> list[str]:
        """Drops references to skipped fields from a list of field references."""

        def is_skipped(entry: str) -> bool:
            target, _, name = entry.lstrip("-").rpartition(".")
            if omitted_joins and target in self.dropped:
                return True
            key = (target or view, name)
            # A bare name is the dimension's, else a dimension group's of that name.
            group = key not in self.definitions and key in self.groups
            return isinstance(self.results.get((*key, group)), _Skip)

        return [entry for entry in entries if not is_skipped(entry)]

    def prune_lists(
        self, view: str, node: dict[str, Any], *, omitted_joins: bool = False
    ) -> dict[str, Any]:
        return {
            key: self.prune(view, value, omitted_joins=omitted_joins)
            if key in _FIELD_LISTS
            else value
            for key, value in node.items()
        }

    def sql_table_name(self, catalog: str) -> str:
        """`metrics.public.revenue(since => {% parameter revenue.since %})`, the explore's base
        dataset, which reads the joined views through its relationships."""
        arguments = [
            exp.Kwarg(this=exp.to_identifier(name), expression=exp.var(argument))
            for view in self.paths
            for name, (argument, _) in self.parameters(view).items()
        ]
        dataset = exp.to_identifier(self.dataset_name(self.base))
        table = exp.Table(
            this=exp.Anonymous(this=dataset, expressions=arguments) if arguments else dataset,
            db=exp.to_identifier(DEFAULT_NAMESPACE),
            catalog=exp.to_identifier(catalog),
        )
        # Named, and quoted, as a table is, rather than as a function, e.g. `REVENUE(...)`.
        return table.sql(_LOOKML_DIALECT, normalize_functions=False)

    def lookml_view(self, view: str) -> dict[str, Any]:
        converted: dict[str, Any] = {"name": view}
        for kind, declared in self.fields(view):
            name = declared["name"]
            if isinstance(self.result(view, name, kind), _Skip):
                continue
            definition = self.prune_lists(view, declared)
            path = _path([*self.lookml_path(view), self.calculation(view, kind, name)])
            match kind:
                case "dimensions" | "dimension_groups":
                    definition.pop("case", None)
                    definition.pop("value_of", None)
                    definition["sql"] = path.sql(_LOOKML_DIALECT)
                case "measures" if (
                    f"{view}.{name}" in self.native
                    and (measure := self.lookml_measure(view, definition)) is not None
                ):
                    definition = measure
                case "measures":
                    filters = self.filters(view, definition)
                    definition = {
                        **_without(definition, "filters__all"),
                        "type": "number",
                        "sql": exp.func("AGG", path).sql(_LOOKML_DIALECT),
                    }
                    # The drill link only exists with drill fields, and a measure's own `html`
                    # is kept.
                    if filters and definition.get("drill_fields") and "html" not in definition:
                        definition["html"] = _drill_html(filters)
                case "filters" if "sql" in definition:
                    definition["sql"] = self.result(view, name)
            converted.setdefault(kind, []).append(definition)
        sets = [self.prune_lists(view, s) for s in self.views[view].get("sets", [])]
        if sets:
            converted["sets"] = sets
        return converted

    def lookml_measure(self, view: str, definition: dict[str, Any]) -> dict[str, Any] | None:
        """
        A `native` measure, which a dashboard's custom measure is built on, with its Looker type
        over its value's hidden dimension, e.g. `type: sum` over `annual_revenue_value`: Looker
        filters a custom measure only on a measure it aggregates itself, and refuses or silently
        drops the filter on a `number`. Looker then writes a plain aggregate, e.g.
        `SUM(revenue.annual_revenue_value)`, deduped with symmetric aggregates across joins, and
        applies its filters. A count counts the view's primary key, as Looker does across a join,
        and a distinct measure keyed on the primary key keeps its type and key, as the converted
        view has that key too.

        A filter on another view's field, see `_crossing`, keeps the type only over the value the
        conversion adds. It folds into the value when that view is joined to-one, as the value
        then reads one row of it, and the drill link carries it. Else it stays for Looker to apply
        through its join, when every explore that lets a query read the measure joins that view
        beneath the measure's view, as its metric reads it.

        None for any other measure, which stays a `number` over its metric, or a sum or average on
        a view whose primary key is skipped.
        """
        # The conversion adds a value only for a measure it reads, and a distinct measure's only
        # when it's keyed on the primary key, see `_convert`.
        generated = (
            self.definition(view, _value_name(definition["name"]))[1].get("value_of")
            == definition["name"]
        )
        measure_type = definition.get("type")
        if measure_type in _DISTINCT_AGGREGATES and generated and self.key(view):
            measure_type = measure_type.removesuffix("_distinct")
        match measure_type:
            case "count" if (key := self.primary_key(view)) and self.key(view):
                measure = {**definition, "type": "count_distinct", "sql": f"${{{key}}}"}
            # Looker dedupes a sum or an average across joins on the view's primary key, which
            # the converted view lacks when its key is skipped, so those stay metrics.
            case "sum" | "average" if self.primary_key(view) and not self.key(view):
                return None
            case measure_type if measure_type in _VALUE_TYPES:
                value = _value_name(definition["name"])
                # The view's own dimension of that name, unless it's the measure's SQL, reads
                # something else, see `convert`.
                found, dimension = self.definition(view, value)
                if (
                    not found
                    or dimension.get("sql") != definition.get("sql")
                    or isinstance(self.result(view, value), _Skip)
                ):
                    return None
                measure = {**definition, "sql": f"${{{value}}}"}
            case _:
                return None
        filters = self.filters(view, definition)
        own = [(name, value) for name, value in filters if name.rpartition(".")[0] == view]
        if len(own) == len(filters):
            return measure
        # A view's own dimension named like the value can read the SQL differently, e.g. as a
        # date, where filtering it here differs from the metric.
        if not generated:
            return None
        match self.crossing.get((view, definition["name"])):
            case "fold":
                measure = _without(measure, "filters__all")
                if own:
                    measure["filters__all"] = [[{name: value} for name, value in own]]
                if measure.get("drill_fields") and "html" not in measure:
                    measure["html"] = _drill_html([f for f in filters if f not in own])
                return measure
            case "native":
                return measure
            case _:
                return None

    def custom_measure(self, custom: _Custom, case_sensitive: bool) -> dict[str, Any]:
        """A dashboard's custom measure on a native measure as a `number` over its metric,
        filtered as Looker filters it, e.g. `AGG(opportunities.amount) FILTER (WHERE ...)`.
        Looker aggregates it as its measure where its own `type` differs as
        `_AGGREGATED_AS_MEASURE` lists. On a `number`, which Looker can't filter, it's that
        measure, whatever its `type`, as Looker writes the measure's SQL, required fields too."""
        view, name, definition, _ = self.operand(custom.field["based_on"])
        filtered = custom.field.get("filter_expression") or any(
            value is not None and value != ""
            for value in (custom.field.get("filters") or {}).values()
        )
        custom_type, base_type = custom.field.get("type"), definition.get("type")
        if base_type != "number" or filtered:
            if self.lookml_measure(view, definition) is None:
                raise _Skip("custom measure on a measure Looker doesn't aggregate")
            if custom_type != base_type and base_type not in _AGGREGATED_AS_MEASURE.get(
                custom_type, ()
            ):
                raise _Skip("custom measure of another type than its measure's")
        if isinstance(self.result(view, name, "measures"), _Skip):
            raise _Skip("custom measure on a skipped measure")
        # A join listing its fields lists the measure too, see `_convert`.
        join = next((join for join in self.joins() if join["name"] == view), {})
        if not _lists_view(self.explore.get("fields"), view) or f"-{view}*" in join.get(
            "fields", []
        ):
            raise _Skip("custom measure on a view whose fields the explore lists")
        timezone = custom.timezone or self.timezone
        filters = {
            field: value
            for field, value in (custom.field.get("filters") or {}).items()
            if value is not None and value != ""
        }
        conditions = [
            self.custom_condition(field, str(value), case_sensitive, timezone)
            for field, value in filters.items()
        ]
        expression = custom.field.get("filter_expression")
        parsed = _parse_expression(expression) if expression else None
        if parsed:
            conditions.append(self.expression(parsed, timezone, case_sensitive))
        # Its metric matches its measure's string filters regardless of case, as Looker does only
        # where they aren't case sensitive.
        for filtered, _ in self.filters(view, definition):
            if self.datatype(filtered) == "string" and not self.lowers(filtered, case_sensitive):
                raise _Skip("custom measure on a measure filtered case sensitively")
        # A `number`'s metric reads the metrics of the measures it reads, which match a string
        # filter with LOWER, where Looker's SQL for the number writes UPPER.
        measures, seen = [(view, definition)], {(view, name)}
        while measures:
            measure_view, measure = measures.pop()
            if measure is not definition and any(
                self.datatype(filtered) == "string"
                for filtered, _ in self.filters(measure_view, measure)
            ):
                raise _Skip("custom measure on a number reading a measure that filters a string")
            if measure.get("type") == "number":
                for match in _REF.finditer(measure.get("sql") or ""):
                    read = _target(measure_view, match)
                    kind, read_definition = self.definition(*read)
                    if kind == "measures" and read not in seen:
                        seen.add(read)
                        measures.append((read[0], read_definition))
        # The semantic layer reads a joined field without the join's `sql_where`, or an inner
        # join's dropped rows, which Looker applies to the whole query. A reference to the joined
        # view in the measure's filter makes Looker join the converted view, and its `sql_where`.
        fields = [custom.field["based_on"], *filters, *_expression_fields(parsed)]
        joins = {join["name"]: join for join in self.joins()}

        def joined(liquid: bool) -> set[str]:
            """The joins Looker adds for its fields, with the fields their `sql_on` and
            `sql_where` read, through SQL with Liquid only if `liquid`."""
            # Each field, and the join whose `sql_on` reads it, if any, only to match its rows.
            pending: list[tuple[str, str | None]] = [(field, None) for field in fields]
            reaching: list[str] = []
            read_fields: set[tuple[str, str | None]] = set()
            reached: set[str] = set()
            while pending or reaching:
                if not pending:
                    if (each := reaching.pop()) not in reached:
                        if each not in joins:
                            raise _Skip(_SKIPPED_JOIN)
                        reached.add(each)
                        sqls = ((joins[each]["sql_on"], each), (joins[each].get("sql_where"), None))
                        for sql, consuming_join in sqls:
                            if sql and (liquid or not re.search(r"\{\{|\{%", sql)):
                                reads = _read_fields(each, sql)
                                pending += [(field, consuming_join) for field in reads]
                        for read_view in joins[each].get("required_joins", []):
                            if read_view not in self.paths:
                                raise _Skip(_SKIPPED_JOIN)
                            self.check_moved_rows(read_view)
                            reaching += self.paths[read_view]
                    continue
                if (read := pending.pop()) in read_fields:
                    continue
                read_fields.add(read)
                field, consuming_join = read
                field_view, _, field_name = field.rpartition(".")
                self.check_moved_rows(field_view, consuming_join)
                reaching += self.paths.get(field_view, [])
                kind, definition = self.definition(field_view, field_name)
                if not kind:
                    group = field_name.rpartition("_")[0]
                    _, definition = self.definition(field_view, group, "dimension_groups")
                for sql in _sqls(definition):
                    if liquid or not re.search(r"\{\{|\{%", sql):
                        targets = _read_fields(field_view, sql)
                        pending += [(target, consuming_join) for target in targets]
                if kind == "measures":
                    filtered = self.filters(field_view, definition)
                    pending += [(name, consuming_join) for name, _ in filtered]
            return reached

        # Liquid may leave a view its SQL reads unread, and its join with it.
        certain, possible = joined(liquid=False), joined(liquid=True)
        # Looker joins the measure's own view's joins for it, with those the converted joins
        # require, see `lookml_explore`.
        inner_wheres = {
            each: where
            for each, join in joins.items()
            if (where := self.inner_join_where(join).get("sql_where"))
        }
        own: set[str] = set()
        requiring = list(self.paths[view])
        while requiring:
            if (each := requiring.pop()) not in own:
                if each not in joins:
                    raise _Skip(_SKIPPED_JOIN)
                own.add(each)
                required = self.required_joins(joins[each], set(inner_wheres))
                requiring += required.get("required_joins", [])
        wheres = []
        for each in sorted(possible | own):
            join = joins[each]
            # Its relationship has no row for the view's unmatched rows a full outer join keeps.
            if join.get("type") == "full_outer":
                raise _Skip("custom measure through a full outer join")
            inner = join.get("type") == "inner"
            where = inner_wheres.get(each) if inner else join.get("sql_where")
            # Another join's `sql_where` it copies must read that join's view, without Liquid,
            # wherever Looker joins it.
            copied = where if each not in own else None
            if (inner and not where) or (
                copied
                and (
                    f"${{{each}." not in copied
                    or re.search(r"\{\{|\{%", copied)
                    or each not in certain
                )
            ):
                raise _Skip("custom measure filter on a join that drops rows")
            if copied:
                wheres.append(copied)
        aggregate = exp.func("AGG", self.path(view, name))
        sql: exp.Expr = aggregate
        if conditions:
            sql = exp.Filter(this=sql, expression=exp.Where(this=exp.and_(*conditions)))
        # Its SQL reads fields by path, so LookML syntax in it can only come from a filter's
        # value: `;;` would end its `sql` block, `{{` or `{%` start Liquid, `${` read a field.
        written = sql.sql(_LOOKML_DIALECT)
        if re.search(r";;|\{\{|\{%|\$\{", written):
            raise _Skip("custom measure filter on a value LookML's SQL can't hold")
        if wheres:
            kept = [exp.paren(exp.and_(*conditions)).sql(_LOOKML_DIALECT)] if conditions else []
            kept += [f"({where})" for where in wheres]
            written = f"{aggregate.sql(_LOOKML_DIALECT)} FILTER(WHERE {' AND '.join(kept)})"
        # Without a format of its own, it takes its measure's.
        formats = ("value_format", "value_format_name")
        formatted = custom.field if any(custom.field.get(key) for key in formats) else definition
        # Looker groups by a number's required fields, so it converts only with all of them.
        required = (definition.get("required_fields") or []) if base_type == "number" else []

        def converted(entry: str) -> bool:
            target, _, field_name = entry.rpartition(".")
            kind, _ = self.definition(target or view, field_name)
            return bool(kind) and not isinstance(self.result(target or view, field_name), _Skip)

        if not all(map(converted, required)):
            raise _Skip("custom measure on a measure whose required fields are skipped")
        return {
            "name": custom.field["measure"],
            **({"label": custom.field["label"]} if custom.field.get("label") else {}),
            **{key: formatted[key] for key in formats if formatted.get(key)},
            "type": "number",
            "sql": written,
            **({"required_fields": required} if required else {}),
        }

    def reuses_view_measure(self, custom: _Custom, measure: dict[str, Any]) -> bool:
        """Whether the custom measure's view has a measure of its name that counts what it does:
        its measure's aggregate, with its measure's filters and its own, e.g. a `count` filtered
        `is_solved: yes` for a custom measure filtering `tickets.count` on `tickets.is_solved`, and,
        where its tile shows it, with its converted `measure`'s label and format. Not one a custom
        measure is built on, which Looker aggregates rather than its metric, nor one filtering a
        string, as a measure's metric and a custom measure match case by different rules. Not one
        with a parameter outside `_REUSABLE_MEASURE`, e.g. `html` or `drill_fields`, which change
        what its tile shows, nor one in an explore or join that lists its fields, which may leave
        it out. Not one whose filter reads a join's `sql_where`, see `custom_measure`, which the
        view's measure doesn't make Looker join."""
        view, _, name = custom.field["based_on"].rpartition(".")
        kind, candidate = self.definition(view, custom.field["measure"])
        join = next((join for join in self.joins() if join["name"] == view), {})
        if (
            kind != "measures"
            or "${" in measure["sql"]
            or custom.field.get("filter_expression")
            or f"{view}.{custom.field['measure']}" in self.native
            or candidate.keys() - _REUSABLE_MEASURE
            or any("fields" in node for node in (self.explore, join))
        ):
            return False
        _, base_measure = self.definition(view, name)
        filters = set(self.filters(view, base_measure)) | {
            (field, str(value))
            for field, value in (custom.field.get("filters") or {}).items()
            if value is not None and value != ""
        }
        if any(self.datatype(field) == "string" for field, _ in filters):
            return False
        shown = custom.field["measure"] in (custom.query.get("fields") or [])
        return (
            _without(candidate, *_MEASURE_PRESENTATION)
            == _without(base_measure, *_MEASURE_PRESENTATION)
            and set(self.filters(view, candidate)) == filters
            and not (
                shown
                and any(
                    candidate.get(key) != measure.get(key)
                    for key in ("label", "value_format", "value_format_name")
                )
            )
        )

    def operand(self, field: str) -> tuple[str, str, dict[str, Any], str]:
        """A field a custom measure reads, e.g. `orders.closed_month`: its view, name, definition
        and a dimension group's timeframe."""
        view, _, name = field.rpartition(".")
        kind, definition = self.definition(view, name)
        group, _, timeframe = name.rpartition("_")
        if not kind:
            kind, definition = self.definition(view, group, "dimension_groups")
            if timeframe not in (definition.get("timeframes") or _DEFAULT_TIMEFRAMES):
                kind = ""
        if not kind:
            raise _Skip("custom measure on a field it can't read")
        return view, name, definition, timeframe if kind == "dimension_groups" else ""

    def custom_condition(
        self, field: str, value: str, case_sensitive: bool, timezone: str | None
    ) -> exp.Expr:
        view, name, definition, timeframe = self.operand(field)
        datatype = self.datatype(field)
        if datatype == "date" and (days := _DATE_FILTER.fullmatch(value)):
            try:
                ends = {
                    end: date(*map(int, day.split("/")))
                    for end, day in (
                        ("low", days["low"] or days["after"]),
                        ("high", days["high"] or days["before"]),
                    )
                    if day
                }
            except ValueError:
                raise _Skip("custom measure filter on a date it can't translate") from None
            # Looker starts a day at its midnight in the query's timezone, which a day can skip
            # or repeat when its clocks change.
            if (
                self.converts(definition)
                and _is_zone(timezone)
                and not all(_regular_midnight(day, timezone) for day in ends.values())
            ):
                raise _Skip("custom measure filter on a date it can't translate")
            # Looker filters a time it shows unconverted, e.g. in UTC, by its date, month or year
            # from the days' UTC midnights, e.g. `TIMESTAMP('2023-02-01 00:00:00')`.
            if (
                timeframe in ("date", "month", "year")
                and definition.get("convert_tz") == "no"
                and self.converts({**definition, "convert_tz": "yes"})
                and _is_zone(timezone)
            ):
                moment = self.timeframe(view, definition, "raw")
                bounds = {
                    end: exp.cast(
                        exp.Literal.string(f"{day} 00:00:00"), "DATETIME", dialect=_BIGQUERY
                    )
                    for end, day in ends.items()
                }
            else:
                moment = self.day(field, timezone, filtered=True)
                bounds = {
                    end: exp.cast(exp.Literal.string(str(day)), "DATE") for end, day in ends.items()
                }
            low, high = bounds.get("low"), bounds.get("high")
            within = exp.and_(
                *([moment.copy() >= low] if low else []), *([moment.copy() < high] if high else [])
            )
            return exp.or_(moment.is_(exp.null()), within) if days["null"] else within
        # Looker filters the period from its first day in the query's timezone, e.g. `last month`
        # from the first of the month before, to the first day of the period after. Its weeks
        # start on Mondays unless the model says otherwise.
        if datatype == "date" and (period := _RELATIVE_DATE.fullmatch(value)):
            unit = (period["unit"] or period["ago"]).upper()
            if (
                not _is_zone(timezone)
                or (unit == "WEEK" and self.week_start_day != "monday")
                or (self.converts(definition) and not _regular_midnights(timezone))
            ):
                raise _Skip("custom measure filter on a date it can't translate")
            today = exp.func("CURRENT_DATE", exp.Literal.string(timezone), dialect=_BIGQUERY)
            current = _truncated(today, unit)
            if period["ago"] or period["qualifier"].lower() == "last":
                current = exp.DateAdd(
                    this=current, expression=exp.Literal.number(-1), unit=exp.var(unit)
                )
            # Looker filters a week's underlying date before truncating it to the week.
            if timeframe == "week":
                field = f"{view}.{definition['name']}_date"
                if self.operand(field)[2:] != (definition, "date"):
                    raise _Skip("custom measure filter on a date it can't translate")
            return _truncated(self.day(field, timezone, filtered=False), unit).eq(current)
        column = self.path(view, name)
        if datatype != "string" or value.lower() in ("null", "-null"):
            return _condition(column, value, datatype)
        values = re.findall(_STRING_VALUE, value.removeprefix("-"))
        # Looker reads NULL in a list as the field being NULL, e.g. `HVR,NULL`.
        if (
            not _STRING_VALUES.fullmatch(value)
            or re.search(r"\b(?i:empty)\b", value)
            or (value.startswith("-") and any(v.lower() == "null" for v in values))
        ):
            raise _Skip("custom measure filter on a string it can't translate")
        # Looker writes `UPPER(x) = UPPER('v')`, and `LIKE` for an unquoted value with a wildcard.
        insensitive = self.lowers(field, case_sensitive)

        def text(node: exp.Expr) -> exp.Expr:
            return exp.func("UPPER", node) if insensitive else node

        def matches(v: str) -> exp.Expr:
            pattern = not v.startswith('"') and re.search("[%_]", v)
            literal = text(exp.Literal.string(v.strip('"')))
            return text(column).like(literal) if pattern else text(column).eq(literal)

        matched = exp.or_(
            *(column.copy().is_(exp.null()) if v.lower() == "null" else matches(v) for v in values)
        )
        if value.startswith("-"):
            return exp.or_(exp.not_(matched), column.is_(exp.null()))
        return matched

    def lowers(self, field: str, case_sensitive: bool) -> bool:
        """Whether Looker matches a string field's filters regardless of case: as the field says,
        else its explore, else the model, `case_sensitive`."""
        _, _, definition, _ = self.operand(field)
        sensitive = definition.get("case_sensitive", self.explore.get("case_sensitive"))
        return not case_sensitive if sensitive is None else str(sensitive) == "no"

    def timeframe(self, view: str, group: dict[str, Any], timeframe: str) -> exp.Expr:
        """A dimension group's timeframe, unless another field takes its name."""
        name = f"{group['name']}_{timeframe}"
        if self.definition(view, name)[0]:
            raise _Skip("custom measure filter on a time named like another field")
        return self.path(view, name)

    def day(self, field: str, timezone: str | None, *, filtered: bool) -> exp.Expr:
        """The day of a time field, or a month's, unless `filtered`, in the tile's `timezone`:
        converted to it, if Looker converts the field. A `filtered` one's days are known only then."""
        view, name, definition, timeframe = self.operand(field)
        timeframes = ("date",) if filtered else ("date", "month")
        if (
            definition.get("type") not in ("time", "date")
            or (timeframe or "date") not in timeframes
        ):
            raise _Skip("custom measure filter on a time it can't read")
        if (timezone != self.timezone) if self.converts(definition) else filtered:
            raise _Skip("custom measure filter on a time in another timezone")
        # A converted `type: date` dimension's day is the UTC one, see `dimension`.
        if not timeframe and self.converts(definition) and not self.looker_converts:
            raise _Skip("custom measure filter on a time it can't read")
        return self.timeframe(view, definition, "date") if timeframe else self.path(view, name)

    def expression(self, parsed: Any, timezone: str | None, case_sensitive: bool) -> exp.Expr:
        """A custom measure's filter expression, as `_parse_expression` reads it, as SQL, as Looker writes it: ANDs, ORs and NOTs
        of yesno fields and of comparisons, e.g. `${opportunities.stage} != "Won"`,
        `contains(${issues.labels}, "bug")`, `substring(${opportunities.stage_name},0,1) = "6"`,
        `extract_months(${revenue.month_month}) = 4`, `${issues.created_date} >= date(2020,7,15)`
        or `${quota.period_month} < trunc_months(now())`."""
        now = ("call", "now", [])
        this_month = ("call", "trunc_months", [now])

        def column(field: str) -> exp.Expr:
            return self.path(*self.operand(field)[:2])

        def text(field: str, node: exp.Expr) -> exp.Expr:
            # Looker matches a string field regardless of case as its filters do.
            return exp.func("UPPER", node) if self.lowers(field, case_sensitive) else node

        def moment(field: str) -> exp.Expr:
            day = self.day(field, timezone, filtered=False)
            return _month(day) if self.operand(field)[3] == "month" else day

        def current_month(field: str) -> exp.Expr:
            # Looker's `now()` is in the query's timezone for a field it converts, else in UTC.
            if not _is_zone(timezone):
                raise _Skip(_UNTRANSLATED)
            zone = timezone if self.converts(self.operand(field)[2]) else "UTC"
            if not _regular_midnights(zone):
                raise _Skip(_UNTRANSLATED)
            return _month(exp.func("CURRENT_DATE", exp.Literal.string(zone), dialect=_BIGQUERY))

        def today() -> exp.Expr:
            return exp.func("CURRENT_DATE", exp.Literal.string(timezone), dialect=_BIGQUERY)

        def utc_midnight(node: tuple[Any, ...]) -> exp.Expr:
            match node:
                case ("field", field):
                    _, _, definition, timeframe = self.operand(field)
                    if (
                        timeframe == "date"
                        and definition.get("convert_tz") == "no"
                        and self.timezone
                        and _is_zone(timezone)
                    ):
                        day = self.day(field, timezone, filtered=False)
                        midnight = exp.func("TIMESTAMP", day, dialect=_BIGQUERY)
                        zone = exp.Literal.string(timezone)
                        return exp.func("DATE", midnight, zone, dialect=_BIGQUERY)
            raise _Skip(_UNTRANSLATED)

        def condition(node: tuple[Any, ...]) -> exp.Expr:
            match node:
                case ("or", operands):
                    return exp.or_(*map(condition, operands))
                case ("and", operands):
                    return exp.and_(*map(condition, operands))
                case ("not", inner):
                    return exp.not_(condition(inner))
                case ("field", field) if self.datatype(field) == "yesno":
                    return column(field)
                case ("call", "is_null", [("field", field)]):
                    return column(field).is_(exp.null())
                case ("call", "contains", [("field", field), ("string", part)]) if self.datatype(
                    field
                ) == "string" and not re.search("[%_]", part):
                    pattern = exp.Literal.string(f"%{part}%")
                    return text(field, column(field)).like(text(field, pattern))
                # Another value's text matches case sensitively.
                case (
                    "call",
                    "contains",
                    [
                        ("call", "coalesce", [("field", field), ("string", default)]),
                        ("string", part),
                    ],
                ) if (  # fmt: skip
                    self.datatype(field) == "string" and not re.search("[%_]", part)
                ):
                    coalesced = exp.func("COALESCE", column(field), exp.Literal.string(default))
                    return coalesced.like(exp.Literal.string(f"%{part}%"))
                case (symbol, left, right) if symbol in _COMPARISONS:
                    return compare(symbol, left, right)
            raise _Skip(_UNTRANSLATED)

        def compare(symbol: str, left: Any, right: Any) -> exp.Expr:
            op = _COMPARISONS[symbol]
            match symbol, left, right:
                case "=" | "<>", ("field", field), ("string", value) if (
                    self.datatype(field) == "string"
                ):
                    return op(text(field, column(field)), text(field, exp.Literal.string(value)))
                # Looker's substring counts from 1, as BigQuery's SUBSTR, which reads 0 as 1.
                case "=", (
                    "call",
                    "substring",
                    [("field", field), ("number", 0 | 1), ("number", 1)],
                ), ("string", char) if (  # fmt: skip
                    self.datatype(field) == "string"
                ):
                    return exp.func("SUBSTR", column(field), 1, 1).eq(exp.Literal.string(char))
                case "=", ("call", "extract_months", [("field", field)]), ("number", month) if (
                    1 <= month <= 12
                ):
                    day = self.day(field, timezone, filtered=False)
                    return exp.Extract(this=exp.var("MONTH"), expression=day).eq(month)
                case "=", ("call", "trunc_months", [("field", field)]), _ if right == this_month:
                    day = self.day(field, timezone, filtered=False)
                    return _month(day).eq(current_month(field))
                case _, ("field", field), _ if right == this_month:
                    return op(moment(field), current_month(field))
                # `diff_days(a, b)` counts the days from a to b, and Looker reads an unconverted
                # day as its UTC midnight in the query's timezone, e.g. the evening before in
                # America/Los_Angeles, and `now()` as the time there.
                case _, ("call", "diff_days", [first, second]), ("number", number) if (
                    first == now
                ) != (second == now):
                    start, end = (today() if n == now else utc_midnight(n) for n in (first, second))
                    days = exp.DateDiff(this=end, expression=start, unit=exp.var("DAY"))
                    return op(days, exp.Literal.number(number))
                # Looker compares from midnight in the query's timezone, so only the day of a
                # field it converts compares as it does.
                case _, ("field", field), (
                    "call",
                    "date",
                    [("number", y), ("number", m), ("number", d)],
                ) if (  # fmt: skip
                    self.converts(self.operand(field)[2])
                ):
                    try:
                        day = date(y, m, d)
                    except (ValueError, OverflowError):
                        raise _Skip(_UNTRANSLATED) from None
                    if not _is_zone(timezone) or not _regular_midnight(day, timezone):
                        raise _Skip(_UNTRANSLATED)
                    return op(moment(field), exp.cast(exp.Literal.string(str(day)), "DATE"))
            raise _Skip(_UNTRANSLATED)

        return condition(parsed)

    def lookml_explore(self, catalog: str) -> dict[str, Any]:
        explore = {
            **self.prune_lists(self.base, self.explore, omitted_joins=True),
            "sql_table_name": self.sql_table_name(catalog),
        }
        # Without its `from`: a join from another view has a converted view of its own, whose
        # fields read the join, where `from`'s view would read the view it copies. `convert` sets
        # `from` to a view's copy for an explore reaching it through other relationships.
        wheres = {join["name"]: self.inner_join_where(join) for join in self.joins()}
        inner = {view for view, where in wheres.items() if where}
        explore["joins"] = [
            {
                **self.prune_lists(
                    join["name"],
                    _without(join, "sql_on", "sql_table_name", "from"),
                    omitted_joins=True,
                ),
                "sql": "",
                **wheres[join["name"]],
                **self.required_joins(join, inner),
            }
            for join in self.joins()
        ]
        return explore

    def inner_join_where(self, join: dict[str, Any]) -> dict[str, str]:
        """
        For an inner join, a `sql_where` that drops the rows it drops. The semantic layer joins
        every view as a left join, where a row without a match has NULL in each of the view's
        columns, and so in a field the join equates that reads only a column, e.g.
        `${accounts.id} IS NOT NULL`. Looker adds `sql_where` only to queries that use the join,
        as it adds the join itself. The join's own `sql_where` still applies.
        """
        if join.get("type") != "inner":
            return {}
        view = join["name"]
        for name in _equated_fields(join["sql_on"], self.parents[view], view, self.dialect):
            # A timeframe reads its dimension group's column.
            definition = self.name(view, name)[1]
            if _TABLE_COLUMN.fullmatch(definition.get("sql", "")):
                where = f"${{{view}.{name}}} IS NOT NULL"
                if own := join.get("sql_where"):
                    where = f"({own}) AND {where}"
                return {"sql_where": where}
        return {}

    def required_joins(self, join: dict[str, Any], inner: set[str]) -> dict[str, list[str]]:
        """
        The joins a join's `sql_on` reads, and the `inner` joins its view is reached through, with
        their `sql_where`. Looker finds them in the `sql_on`, which the converted joins don't have,
        and would otherwise take each join to hang off the base and dedupe its sums with symmetric
        aggregates.
        """
        view = join["name"]
        reads = [_target(view, match)[0] for match in _REF.finditer(join["sql_on"])]
        through = [parent for parent in self.paths[view][:-1] if parent in inner]
        joins = [
            parent
            for parent in [*reads, *through]
            if parent in self.paths and parent not in (view, self.base)
        ]
        required = list(dict.fromkeys([*join.get("required_joins", []), *joins]))
        return {"required_joins": required} if required else {}

    def skipped_joins(self) -> dict[str, list[str]]:
        skipped: dict[str, list[str]] = {}
        for view, reason in self.dropped.items():
            skipped.setdefault(reason, []).append(view)
        return skipped


def _value_name(measure: str) -> str:
    """The hidden dimension a measure Looker aggregates reads, see `lookml_measure`."""
    return f"{measure}_value"


@dataclass(frozen=True)
class _Custom:
    """A custom measure on a field, e.g. `revenue.total`, in a dashboard tile's query, its own or
    one it merges, in the query's timezone. `shared` if another of the tile's fields has its name."""

    dashboard: Path
    tile: dict[str, Any]
    query: dict[str, Any]
    field: dict[str, Any]
    timezone: str | None
    shared: bool


def _custom_measures(documents: dict[Path, list[dict[str, Any]]]) -> Iterator[_Custom]:
    for dashboard, definitions in documents.items():
        for definition in definitions:
            for tile in definition.get("elements", []):
                queries = [tile, *tile.get("merged_queries", [])]
                zone = tile.get("query_timezone") or definition.get("query_timezone")
                entries = [(q, e) for q in queries for e in q.get("dynamic_fields") or []]
                names = Counter(
                    e.get("measure") or e.get("dimension") or e.get("table_calculation")
                    for _, e in entries
                )
                for query, entry in entries:
                    if "measure" in entry and "based_on" in entry:
                        own = query.get("query_timezone") or zone
                        shared = names[entry["measure"]] > 1
                        yield _Custom(dashboard, tile, query, entry, own, shared)


def _field_names(view: dict[str, Any]) -> set[str]:
    """The names a view's fields take, and their aliases, a dimension group's by its timeframes or
    intervals, e.g. `created_date` or `days_open`."""
    names: set[str] = set()
    for kind in _FIELD_KINDS:
        for definition in view.get(kind, []):
            for name in [definition["name"], *definition.get("alias", [])]:
                names.add(name)
                if kind == "dimension_groups":
                    names |= {
                        f"{name}_{t}" for t in definition.get("timeframes") or _DEFAULT_TIMEFRAMES
                    }
                    names |= {
                        f"{i}s_{name}" for i in definition.get("intervals") or _DURATION_INTERVALS
                    }
    return names


def _lists_view(fields: list[str] | None, view: str) -> bool:
    """Whether an explore's or join's `fields` list a field `view` adds."""
    listed = fields is None or bool({"ALL_FIELDS*", f"{view}*"} & set(fields))
    return listed and f"-{view}*" not in (fields or [])


def _expression_fields(node: Any) -> Iterator[str]:
    """The fields a filter expression `_parse_expression` read reads, e.g. `opportunities.stage`."""
    match node:
        case ("field", str(field)):
            yield field
        case tuple() | list():
            for part in node:
                yield from _expression_fields(part)


def _is_zone(timezone: str | None) -> bool:
    """Whether `timezone` names a zone, rather than e.g. the viewer's, `user_timezone`."""
    return timezone in available_timezones()


def _month(day: exp.Expr) -> exp.Expr:
    return _truncated(day, "MONTH")


def _regular_midnight(day: date, timezone: str | None) -> bool:
    """Whether `day` starts at a midnight its clocks neither skip nor repeat in `timezone`."""
    midnight = datetime.combine(day, time(), ZoneInfo(timezone or "UTC"))
    return midnight.utcoffset() == midnight.replace(fold=1).utcoffset()


@functools.cache
def _regular_midnights(timezone: str) -> bool:
    """Whether every day from 1970 to 2100 starts at a regular midnight in `timezone`."""
    first, last = date(1970, 1, 1).toordinal(), date(2100, 1, 1).toordinal()
    return all(_regular_midnight(date.fromordinal(day), timezone) for day in range(first, last))


def _truncated(day: exp.Expr, unit: str) -> exp.Expr:
    """`day`'s period's first day, a week's a Monday's, e.g. `DATE_TRUNC(day, WEEK(MONDAY))`."""
    period = exp.WeekStart(this=exp.var("MONDAY")) if unit == "WEEK" else exp.var(unit)
    return exp.func("DATE_TRUNC", day, period, dialect=_BIGQUERY)


def _parse_expression(source: str) -> tuple[Any, ...]:
    """A Looker filter expression as a tree of tuples: `("or" | "and", [operands])`,
    `("not", operand)`, a comparison, e.g. `(">=", left, right)`, `("call", name, [arguments])`,
    `("field", "view.name")`, `("string", text)` or `("number", n)`. NOT binds tightest, then AND."""
    tokens: list[tuple[str, Any]] = []
    position = 0
    while position < len(source):
        token = _EXPRESSION_TOKEN.match(source, position)
        if token is None:
            raise _Skip(_UNTRANSLATED)
        position = token.end()
        match token.lastgroup, token[token.lastgroup or 0]:
            case None, _:
                pass
            case "string", value if "\\" not in value:
                tokens.append(("string", value[1:-1]))
            case "number", value if len(value) <= 9:
                tokens.append(("number", int(value)))
            # Looker's logical operators are upper case, its functions any case.
            case "name", value:
                tokens.append(("name", value if value in ("AND", "OR", "NOT") else value.lower()))
            case "symbol", value:
                tokens.append(("symbol", "<>" if value == "!=" else value))
            case "field", value:
                tokens.append(("field", value))
            case _:
                raise _Skip(_UNTRANSLATED)
    tokens.append(("end", None))
    index = depth = 0

    def take(*expected: tuple[str, Any]) -> tuple[str, Any] | None:
        nonlocal index
        if tokens[index] in expected:
            index += 1
            return tokens[index - 1]
        return None

    def either(kind: str, operand: Callable[[], tuple[Any, ...]]) -> tuple[Any, ...]:
        operands = [operand()]
        while take(("name", kind.upper())):
            operands.append(operand())
        return (kind, operands) if len(operands) > 1 else operands[0]

    def disjunction() -> tuple[Any, ...]:
        return either("or", lambda: either("and", negation))

    def negation() -> tuple[Any, ...]:
        nonlocal depth
        negations = 0
        while take(("name", "NOT")):
            negations += 1
        # NOTs nest like parentheses, so they share the limit.
        if depth + negations > 50:
            raise _Skip(_UNTRANSLATED)
        depth += negations
        node = comparison()
        depth -= negations
        for _ in range(negations):
            node = ("not", node)
        return node

    def comparison() -> tuple[Any, ...]:
        left = operand()
        if symbol := take(*(("symbol", op) for op in _COMPARISONS)):
            return (symbol[1], left, operand())
        return left

    def operand() -> tuple[Any, ...]:
        nonlocal depth
        # Deeper nesting than any real expression's would exhaust the recursion limit.
        if depth == 50:
            raise _Skip(_UNTRANSLATED)
        depth += 1
        node = term()
        depth -= 1
        return node

    def term() -> tuple[Any, ...]:
        nonlocal index
        kind, value = tokens[index]
        index += 1
        if (kind, value) == ("symbol", "("):
            node = disjunction()
        elif kind == "name" and value not in ("AND", "OR", "NOT") and take(("symbol", "(")):
            if take(("symbol", ")")):
                return ("call", value, [])
            arguments = [disjunction()]
            while take(("symbol", ",")):
                arguments.append(disjunction())
            if not take(("symbol", ")")):
                raise _Skip(_UNTRANSLATED)
            return ("call", value, arguments)
        elif kind in ("field", "string", "number"):
            return (kind, value)
        else:
            raise _Skip(_UNTRANSLATED)
        if not take(("symbol", ")")):
            raise _Skip(_UNTRANSLATED)
        return node

    tree = disjunction()
    if tokens[index][0] != "end":
        raise _Skip(_UNTRANSLATED)
    return tree


def _tile_names(tile: dict[str, Any]) -> set[str]:
    """The names a tile's queries, its own and those it merges, give their fields, e.g. `v.y`."""
    queries = [tile, *tile.get("merged_queries", [])]
    return {
        *(f for q in queries for f in q.get("fields") or []),
        *(
            e.get("measure") or e.get("dimension") or e.get("table_calculation")
            for q in queries
            for e in q.get("dynamic_fields") or []
        ),
    }


def _pivots(tile: dict[str, Any]) -> bool:
    """Whether one of a tile's queries pivots, so its columns name their pivot's values."""
    return any(q.get("pivots") for q in [tile, *tile.get("merged_queries", [])])


def _column_fields(column: str, names: set[str]) -> list[str]:
    """The names a pivoted column, which names its pivot's value before its field, e.g.
    `2026-01_x`, may end in."""
    return [name for name in names if column.endswith(f"_{name}")]


def _ambiguous_columns(node: dict[str, Any]) -> set[str]:
    """The names a pivoted tile's or query's columns may each name more than one of, e.g. `x` and
    `y_x` for `EU_y_x`, or `eu_x` and `x` for `eu_x`."""
    if not _pivots(node):
        return set()
    names, ambiguous = _tile_names(node), set[str]()
    for column in node.get("column_order") or []:
        if isinstance(column, str):
            readings = set(_column_fields(column, names))
            if column in names:
                readings.add(column)
            if len(readings) > 1:
                ambiguous |= readings
    return ambiguous


def _rename(node: dict[str, Any], renames: dict[str, str], source: dict[str, str]) -> None:
    """Renames the custom measures a tile or query names, e.g. `pro_arr`, to the fields they
    became, e.g. `revenue.pro_arr`, where it names fields: a merged query's source fields by
    `source`'s."""

    def field(value: Any, renames: dict[str, str] = renames) -> Any:
        if isinstance(value, dict):
            return {field(key, renames): item for key, item in value.items()}
        if isinstance(value, list):
            return [field(item, renames) for item in value]
        if not isinstance(value, str):
            return value
        # A pivoted series names its pivot's value before the field, e.g. `EU - x`.
        pivot, dash, last = value.rpartition(" - ")
        if dash:
            return f"{pivot}{dash}{renames.get(last, last)}"
        name, space, rest = value.partition(" ")
        return f"{renames.get(name, name)}{space}{rest}"

    # A pivoted column's field is the one name of the tile it ends in; one that ends in two, e.g.
    # `x` and `v.y_x`, stays as it is.
    known, pivots = {*renames, *_tile_names(node)}, _pivots(node)

    def column(value: Any) -> Any:
        if isinstance(value, list):
            return [column(item) for item in value]
        if not isinstance(value, str) or value in known or not pivots:
            return field(value)
        ends = _column_fields(value, known)
        if len(ends) == 1 and ends[0] in renames:
            return f"{value.removesuffix(ends[0])}{renames[ends[0]]}"
        return value

    def expression(value: Any) -> Any:
        rename = lambda m: f"${{{renames[m[1]]}{m[2] or ''}}}" if m[1] in renames else m[0]  # noqa: E731
        return _EXPRESSION_FIELD.sub(rename, value) if isinstance(value, str) else value

    def walk(value: Any, path: Sequence[str], rename: Callable[..., Any]) -> None:
        for item in value if isinstance(value, list) else [value]:
            if not isinstance(item, dict):
                continue
            for key in item:
                # A pivot's value may be a number, e.g. `2025`.
                if not fnmatch.fnmatchcase(str(key), path[0]):
                    continue
                if path[1:]:
                    walk(item[key], path[1:], rename)
                else:
                    item[key] = rename(item[key])

    for path in _FIELD_PATHS.split():
        walk(node, path.split("."), field)
    walk(node, ["column_order"], column)
    walk(node, ["join_fields", "source_field_name"], lambda value: field(value, source))
    for path in ("dynamic_fields", "query_fields.table_calculations"):
        walk(node, [*path.split("."), "expression"], expression)
    walk(node, ["filter_expression"], expression)
    walk(node, ["dynamic_fields", "filter_expression"], expression)


class _DashboardDumper(yaml.SafeDumper):
    """Writes repeated values out in full, and quotes a string that starts like a number, e.g.
    `1,603`, which Looker's Ruby YAML reads as one."""

    def __init__(self, stream: Any, **options: Any) -> None:
        options |= {"explicit_start": True, "sort_keys": False, "allow_unicode": True, "width": 120}
        super().__init__(stream, **options)

    @override
    def ignore_aliases(self, data: Any) -> bool:
        return True

    @override
    def represent_str(self, data: str) -> yaml.ScalarNode:
        style = "'" if re.match(r"[-+.\d]", data) else None
        return self.represent_scalar("tag:yaml.org,2002:str", data, style=style)


_DashboardDumper.add_representer(str, _DashboardDumper.represent_str)


def _dataset_fields(dataset: dict[str, Any]) -> Iterator[str]:
    for members in (dataset["source"]["columns"], dataset["calculations"]):
        yield from (cast(str, member["name"]) for member in members)


def _selected_fields(
    view: str, entries: list[str], all_fields: set[str], sets: dict[str, list[str]]
) -> set[str]:
    """Apply exclusions to the union of included fields, resolving each set in its own scope."""
    included: set[str] = set()
    excluded: set[str] = set()
    if entries and all(entry.startswith("-") for entry in entries):
        included.update(all_fields)
    for entry in entries:
        target, _, name = entry.removeprefix("-").rpartition(".")
        if target and target != view:
            continue
        selected = excluded if entry.startswith("-") else included
        if name == "ALL_FIELDS*":
            selected.update(all_fields)
        elif name.endswith("*") and name[:-1] in sets:
            selected.update(_selected_fields(view, sets[name[:-1]], all_fields, sets))
        else:
            selected.add(name)
    return included - excluded


def _bind_join(
    dataset: dict[str, Any],
    relationship: dict[str, Any],
    unique_keys: set[frozenset[str]],
    condition_keys: dict[str, tuple[list[Any], dict[str, str]]],
    dialect: str,
) -> None:
    """Bind simple equalities directly. Keep other ON predicates together on an alternate key."""
    join = relationship.pop("join")
    relationship["cardinality"] = "one_to_many" if join["many"] else "many_to_one"
    on = sqlglot.parse_one(join["on"], read=dialect).unnest()
    terms = list(on.flatten()) if isinstance(on, exp.And) else [on]
    # The relationship binds these; any other placeholder is the target's own parameter.
    bindings = {binding["name"] for binding in relationship["key"]}
    direct: dict[str, str] = {}
    conditions = []
    for term in terms:
        match term.unnest():
            case (
                exp.EQ(this=exp.Placeholder() as p, expression=exp.Column() as c)
                | exp.EQ(this=exp.Column() as c, expression=exp.Placeholder() as p)
            ) if (
                not c.table
                and p.name in bindings
                and p.name not in direct
                and c.name not in direct.values()
            ):
                direct[p.name] = c.name
            case _:
                conditions.append(term)
    params = {p.name for term in conditions for p in term.find_all(exp.Placeholder)}
    # A target-only filter belongs to this join. Bind it together with the equalities
    # so another relationship to the same dataset cannot pick up the filter.
    if params & direct.keys() or any(not term.find(exp.Placeholder) for term in conditions):
        direct = {}
        conditions = [on]

    # A key used by a different explore can cover this join even when its rows fan out.
    # In that case bind the entire predicate through its own placeholders. The target's
    # primary key stays unbound, so the relationship counts each target row separately.
    bound = {direct.get(part["name"], part["name"]) for part in relationship["key"]}
    isolate = join["many"] and any(key <= bound for key in unique_keys)
    if isolate:
        direct = {}
        conditions = [on]

    keys = dataset.setdefault("unique_keys", [])

    def key_of(predicate: exp.Expr | None) -> list[Any]:
        key: list[Any] = list(direct.values())
        if predicate is not None:
            on = predicate.transform(
                lambda node: exp.var(f":{node.name}") if isinstance(node, exp.Placeholder) else node
            )
            key.append({"on": on.sql(dialect)})
            if join["many"]:
                key.extend(field for field in dataset["primary_key"] if field not in key)
        return key

    predicate = exp.and_(*conditions) if conditions else None
    if predicate is not None and (
        unbound := sorted({p.name for p in predicate.find_all(exp.Placeholder)} - bindings)
    ):
        raise ValueError(
            f"Join {relationship['name']}'s sql_on reads {unbound}, which the relationship "
            "can't bind"
        )
    key = key_of(predicate)
    renames = direct.copy()
    if predicate is not None and key not in keys:
        written = json.dumps(key)
        if written not in condition_keys:
            # A placeholder belongs to one condition of a dataset and is never a field's name.
            clashing = {name.lower() for name in _dataset_fields(dataset)} | {
                p.name.lower()
                for other in keys
                for part in other
                if isinstance(part, dict)
                for p in sqlglot.parse_one(part["on"], read=dialect).find_all(exp.Placeholder)
            }
            names = sorted({p.name for p in predicate.find_all(exp.Placeholder)})
            taken = clashing | {name.lower() for name in names}
            condition_renames: dict[str, str] = {}
            for name in names:
                if name.lower() in clashing:
                    suffix = len(keys) + 2
                    while f"{name}_{suffix}".lower() in taken:
                        suffix += 1
                    condition_renames[name] = f"{name}_{suffix}"
                    taken.add(condition_renames[name].lower())
            condition_keys[written] = (
                key_of(
                    predicate.transform(
                        lambda node: (
                            exp.Placeholder(this=condition_renames[node.name])
                            if isinstance(node, exp.Placeholder) and node.name in condition_renames
                            else node
                        )
                    )
                ),
                condition_renames,
            )
        key, condition_renames = condition_keys[written]
        renames |= condition_renames
    if (conditions or not join["many"]) and key != dataset["primary_key"] and key not in keys:
        keys.append(key)
    for binding in relationship["key"]:
        binding["name"] = renames.get(binding["name"], binding["name"])
    if not join["many"] and not conditions:
        unique_keys.add(frozenset(binding["name"] for binding in relationship["key"]))


def _key_names(key: list[Any], dialect: str) -> set[str]:
    """The fields and placeholders of a converted key."""
    names: set[str] = set()
    for part in key:
        if isinstance(part, str):
            names.add(part)
        else:
            on = sqlglot.parse_one(part["on"], read=dialect)
            names.update(placeholder.name for placeholder in on.find_all(exp.Placeholder))
    return names


def _split_keyless_lookups(
    datasets: dict[str, Any],
    measured: set[str],
    dialect: str,
) -> None:
    """
    Give a lookup of a view without a primary key a dataset of its own, keyed by that lookup, when
    the view's first lookup wouldn't identify the rows it reaches. Looker trusts a `many_to_one`
    join only within its explore, so a lookup one explore declares unique needn't be unique in
    another, while a dataset's rows are counted by its first key in all of them. Only a view with
    measures that convert counts its rows. A first key of fields counts them by those fields, so
    a lookup on a subset of them needs no copy. A key with a condition never gives a grain to a
    joined measure, which then fails rather than counting wrong, so a lookup with a condition
    behind a first key with one needs no copy either, while a lookup of fields gets its own grain.
    """
    for name in list(datasets):
        dataset = datasets[name]
        if (
            name not in measured
            or dataset["primary_key"]
            or len(dataset.get("unique_keys", [])) < 2
        ):
            continue
        lookups: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        for parent, other in list(datasets.items()):
            for relationship in other.get("relationships", []):
                if relationship["target"] == name:
                    bound = {binding["name"] for binding in relationship["key"]}
                    key = next(k for k in dataset["unique_keys"] if _key_names(k, dialect) == bound)
                    lookups.setdefault(json.dumps(key), []).append((parent, relationship))
        if len(lookups) < 2:
            continue
        (first, *others) = lookups
        first_key = json.loads(first)
        first_fields = all(isinstance(part, str) for part in first_key)
        for written in others:
            key = json.loads(written)
            fields = all(isinstance(part, str) for part in key)
            if (fields and first_fields and set(key) <= set(first_key)) or not (
                fields or first_fields
            ):
                continue
            parent, relationship = lookups[written][0]
            logger.warning(
                "%s has no primary key and explores look it up by different keys, so each lookup "
                "reads a copy of it: give it a primary key in LookML",
                name,
            )
            copy_name = f"{name}__{parent}"
            if copy_name in datasets:
                copy_name = f"{copy_name}__{relationship['name']}"
            base, suffix = copy_name, 2
            while copy_name in datasets:
                copy_name, suffix = f"{base}_{suffix}", suffix + 1
            datasets[copy_name] = {**copy.deepcopy(dataset), "unique_keys": [key]}
            for _, relationship in lookups[written]:
                relationship["target"] = copy_name
            dataset["unique_keys"].remove(key)


def _crossing(converters: list[_Converter]) -> dict[tuple[str, str], str]:
    """
    By view and measure filtering on other views' fields, how it keeps its type across the
    explores, see `_Converter.lookml_measure`: `fold` when every explore joining those views
    beneath the measure's view joins them to-one, `native` when every explore that lets a query
    read the measure joins them beneath it, or neither.

    The value reads the same fields in every explore, as explores share its dataset, so it folds
    them only when every explore can. A value named like a column reads it as is, as a folded one
    would be renamed, see `_Converter.calculation`, onto what may be another field's name.
    """
    seen: dict[tuple[str, str], list[tuple[str | None, bool]]] = {}
    columns: set[tuple[str, str]] = set()
    for converter in converters:
        for view in converter.paths:
            for measure in converter.views[view].get("measures", []):
                targets = {
                    name.rpartition(".")[0] for name, _ in converter.filters(view, measure)
                } - {view}
                if targets:
                    seen.setdefault((view, measure["name"]), []).append(
                        (converter.reach(view, targets), converter.lists(view, measure["name"]))
                    )
                    if (
                        _normalized(_value_name(measure["name"]), converter.dialect)
                        in converter.columns[view]
                    ):
                        columns.add((view, measure["name"]))
    crossing = {}
    for key, ways in seen.items():
        reached = [reach for reach, _ in ways if reach]
        if reached and all(reach == "to_one" for reach in reached) and key not in columns:
            crossing[key] = "fold"
        elif all(reach for reach, listed in ways if listed):
            crossing[key] = "native"
    return crossing


def _back_name(explore: str, view: str) -> str:
    """The name of the explore on `view` joining `explore`'s base back, see
    `_Converter.back_explores`."""
    return f"{explore}__{view}"


def _copy_name(view: str, path: tuple[str, ...]) -> str:
    """A view's copy for explores that reach it through other relationships, named by them, e.g.
    `accounts__contacts` for `contacts.accounts`."""
    return "__".join([view, *(path[:-1] if path[-1] == view else path)])


def _merge_member(collection: dict[str, Any], name: str, member: dict[str, Any]) -> None:
    collection[name] = _merged(collection[name], member, name) if name in collection else member


def _merged(old: dict[str, Any], new: dict[str, Any], name: str) -> dict[str, Any]:
    merged = {**old, **new}
    for key in merged:
        if key in _UNITED:
            members = {member["name"]: member for member in old.get(key, [])}
            for new_member in new.get(key, []):
                member = new_member
                old_member = members.get(member["name"])
                if key == "sets" and old_member is not None:
                    # A field an explore skips, e.g. as it filters on a view the explore doesn't
                    # join, is left out of its sets there, but the view, and so its sets, keep it.
                    fields = list(dict.fromkeys([*old_member["fields"], *member["fields"]]))
                    member = members[member["name"]] = {**member, "fields": fields}
                if members.setdefault(member["name"], member) != member:
                    raise ValueError(
                        f"Explores convert `{name}.{key}.{member['name']}` differently"
                    )
            merged[key] = list(members.values())
        elif old.get(key) != new.get(key):
            raise ValueError(f"Explores convert `{name}.{key}` differently")
    return merged


def _extended(explores: dict[str, dict[str, Any]], explore: dict[str, Any]) -> dict[str, Any]:
    """`explore` merged onto the explores it extends, in order, as Looker merges them: the later
    one's parameters win, and named members, e.g. joins, merge by name."""
    merged: dict[str, Any] = {}
    for parents in explore.get("extends__all", []):
        for parent in parents:
            # Only the abstract explore itself is `extension: required`.
            parent_explore = _without(_extended(explores, explores[parent]), "extension")
            merged = _overridden(merged, parent_explore)
    return _overridden(merged, _without(explore, "extends__all"))


def _overridden(old: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    merged = {**old, **new}
    for key, members in new.items():
        if isinstance(members, list) and all(
            isinstance(member, dict) and "name" in member for member in members
        ):
            by_name = {member["name"]: member for member in old.get(key, [])}
            for member in members:
                by_name[member["name"]] = {**by_name.get(member["name"], {}), **member}
            merged[key] = list(by_name.values())
    return merged


def _relationship(join: dict[str, Any]) -> str:
    return str(join.get("relationship", _DEFAULT_RELATIONSHIP))


def _flag(match: re.Match[str]) -> str:
    """A query flag's parameter, e.g. `region_in_query` for `accounts.region._in_query`."""
    return f"{match[1]}_{match[2]}"


def _value_flag(match: re.Match[str]) -> str:
    """A parameter value's flag, e.g. `mode_is_include` for
    `accounts.mode._parameter_value == 'include'`."""
    return f"{match[2]}_is_{match[3]}"


def _docs(definition: dict[str, Any], **origin: str) -> dict[str, Any]:
    """A LookML object's `label` and `description`, `meta.hidden` when Looker hides it, and its
    `origin` in `meta.lookml`, e.g. a dataset's view, `{view: accounts}`."""
    meta: dict[str, Any] = {"lookml": origin} if origin else {}
    if definition.get("hidden") == "yes":
        meta["hidden"] = True
    docs: dict[str, Any] = {"meta": meta} if meta else {}
    for key in ("label", "description"):
        if isinstance(definition.get(key), str) and definition[key].strip():
            docs[key] = definition[key].strip()
    return docs


def _named(collection: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """A fragment's named collection, e.g. `[{name: orders, ...}]` for `{orders: {...}}`."""
    return [{"name": name, **member} for name, member in collection.items()]


def _without(node: dict[str, Any], *keys: str) -> dict[str, Any]:
    return {k: v for k, v in node.items() if k not in keys}


def _equalities(sql_on: str, parent: str, view: str) -> list[tuple[str, str]] | None:
    """
    A join's `sql_on` as pairs of the parent's field and the view's, when it only equates them,
    e.g. `${customers.id} = ${loyalty_accounts.customer_id}` is `[(id, account_id)]`.
    """
    pairs: list[tuple[str, str]] = []
    for term in re.split(r"\s+and\s+", sql_on, flags=re.IGNORECASE):
        match = _EQUALITY.fullmatch(term)
        if match is None:
            return None
        sides = {match[1]: match[2], match[3]: match[4]}
        if sides.keys() != {parent, view}:
            return None
        pairs.append((sides[parent], sides[view]))
    return pairs


def _predicate(sql: str, dialect: str) -> tuple[exp.Expr, dict[str, tuple[str, str]]] | None:
    """A join's `sql_on` parsed, with each `${view.field}` a column named for it, and the view and
    field by column name; None when it doesn't parse or has an `or`, which can match a row where
    one side is NULL, outside its strings and comments."""
    refs: dict[str, tuple[str, str]] = {}
    # Named apart from every identifier the SQL has, in any case.
    prefix = "__ref"
    while prefix in sql.lower():
        prefix += "_"

    def column(match: re.Match[str]) -> str:
        name = f"{prefix}{len(refs)}"
        refs[name] = (match[1], match[2] or "")
        return name

    try:
        tree = sqlglot.parse_one(_REF.sub(column, sql), read=dialect)
    except sqlglot.errors.SqlglotError:
        return None
    return None if any(tree.find_all(exp.Or)) else (tree, refs)


def _equated_fields(sql_on: str, parent: str, view: str, dialect: str) -> list[str]:
    """
    The view's fields a join's `sql_on` equates with its parent's, in order, among any other
    terms it ANDs, e.g. `id` in `${outreach.id} = ${participants.id} and ${participants.type} =
    "x"`. Empty for a `sql_on` `_predicate` can't read.
    """
    if (parsed := _predicate(sql_on, dialect)) is None:
        return []
    tree, refs = parsed
    terms: list[exp.Expr] = [tree]
    fields: list[str] = []
    while terms:
        term = terms.pop().unnest()
        if isinstance(term, exp.And):
            terms.extend((term.right, term.left))
        elif isinstance(term, exp.EQ) and all(
            isinstance(side, exp.Column) and not side.table and side.name in refs
            for side in (term.left, term.right)
        ):
            sides = dict(refs[side.name] for side in (term.left, term.right))
            if sides.keys() == {parent, view}:
                fields.append(sides[view])
    return fields


def _target(view: str, match: re.Match[str]) -> tuple[str, str]:
    """A reference's view and field: `${accounts.region}`'s, or `${region}`'s on `view`."""
    first, second = cast(tuple[str, str | None], match.group(1, 2))
    return (first, second) if second else (view, first)


def _reads_own_view(view: dict[str, Any], sql: str) -> bool:
    """Whether `sql` reads only `view`'s columns, through the dimensions it references too, e.g.
    not `${amount_usd}` when that dimension reads `${accounts.fx_rate}`. A timeframe, e.g.
    `${created_date}`, reads its dimension group's."""
    dimensions = {definition["name"]: definition for definition in view.get("dimensions", [])}
    groups = {definition["name"]: definition for definition in view.get("dimension_groups", [])}
    seen: set[str] = set()

    def reads_own_view(sql: str) -> bool:
        for match in _REF.finditer(sql):
            target, field = _target(view["name"], match)
            if target != view["name"]:
                return False
            if field == "TABLE" or field in seen:
                continue
            seen.add(field)
            group, _, timeframe = field.rpartition("_")
            definition = dimensions.get(field) or (
                groups.get(group) if timeframe in _TIMEFRAMES else None
            )
            if definition is None or not all(reads_own_view(text) for text in _sqls(definition)):
                return False
        return True

    return reads_own_view(sql)


def _views_read(sql: str) -> set[str]:
    """The views `sql` references, e.g. `accounts` for `${accounts.region}`."""
    return {match[1] for match in _REF.finditer(sql) if match[2]}


def _read_fields(view: str, sql: str) -> list[str]:
    """The fields `sql` on `view` references, e.g. `accounts.region` for `${accounts.region}`."""
    targets = (_target(view, match) for match in _REF.finditer(sql))
    return [".".join(target) for target in targets if target[1] not in ("TABLE", "SQL_TABLE_NAME")]


def _sqls(definition: dict[str, Any]) -> list[str]:
    """A dimension's SQL, including its `case`'s conditions and a duration's start and end."""
    whens = definition.get("case", {}).get("whens", [])
    return [
        *(definition[key] for key in ("sql", "sql_start", "sql_end") if key in definition),
        *(when["sql"] for when in whens if "sql" in when),
    ]


def _preambles(explores: list[dict[str, Any]], dialect: str) -> dict[str, exp.Create | str]:
    """
    The temporary functions the explores' `sql_preamble`s define, which Looker runs before each
    query, by name in upper case, as warehouses read a function's name: each SQL one, which its
    calls inline, see `_Converter.inline_call`, else the reason its calls are skipped. A view's
    fields convert once for every explore that reads it, so each explore's calls read them all.
    """

    def temporary(sql: str) -> list[exp.Create]:
        return [
            statement
            for statement in sqlglot.parse(sql, read=dialect)
            if isinstance(statement, exp.Create)
            and statement.kind == "FUNCTION"
            and statement.find(exp.TemporaryProperty)
        ]

    functions: dict[str, exp.Create | str] = {}
    for explore in explores:
        preamble = explore.get("sql_preamble", "")
        try:
            names = {function.this.this.name.upper() for function in temporary(preamble)}
            # Again, so a body reads its calls of the others as `translate` does.
            statements = temporary(_calls_apart(preamble, names, dialect))
        except SqlglotError:
            logger.warning("%s's sql_preamble can't be parsed, so it's left out", explore["name"])
            continue
        for statement in statements:
            name = statement.this.this.name.removeprefix(_PREAMBLE_CALL)
            language = statement.find(exp.LanguageProperty)
            function: exp.Create | str = (
                f"{name}, a {language.name} function in its explore's sql_preamble"
                if language and language.name.upper() != "SQL"
                else statement
            )
            if functions.setdefault(name.upper(), function) != function:
                functions[name.upper()] = (
                    f"{name.lower()}, which explores' sql_preambles define differently"
                )
    return functions


def _calls_apart(sql: str, functions: Iterable[str], dialect: str) -> str:
    """`sql` with its calls of `functions`, by name in upper case, renamed, see `_PREAMBLE_CALL`."""
    names = set(functions)
    if not names:
        return sql
    tokens = Dialect.get_or_raise(dialect).tokenize(sql)
    for previous, token, following in reversed(
        list(zip([None, *tokens[:-1]], tokens, [*tokens[1:], None], strict=True))
    ):
        if (
            token.token_type == TokenType.VAR
            and token.text.upper() in names
            and following is not None
            and following.token_type == TokenType.L_PAREN
            # Not a function of a dataset, e.g. `udfs.median(...)`.
            and (previous is None or previous.token_type != TokenType.DOT)
        ):
            sql = sql[: token.start] + _PREAMBLE_CALL + token.text + sql[token.end + 1 :]
    return sql


def _normalized(name: str, dialect: str) -> str:
    """
    A LookML name as the bundle reads the fragment's names, by its dialect's normalization, e.g.
    `qualify_for_x_day_policy` for BigQuery's `qualify_for_X_day_policy`, so a field and the
    column it reads are one name as they are to the bundle. Looker's own names are case-sensitive,
    so the converted LookML keeps them. A dialect that ignores case reads a name in lower case as
    it reads it in any other, e.g. Snowflake's `ORDER_ID` as `order_id`, so the name is in lower
    case, as Looker writes its own.
    """
    strategy = strategy_of(dialect)
    normalized = read_identifier(name, dialect, strategy).name
    return normalized if strategy is NormalizationStrategy.CASE_SENSITIVE else normalized.lower()


def _column_name(text: str, dialect: str) -> str | None:
    """
    The name of a column of the view's table, as `_normalized` writes it, e.g. `id` for
    Snowflake's `"ID"`, or None for a quoted one whose case the dialect keeps, e.g. Snowflake's
    `"Id"`, which no name in lower case reads.
    """
    if text[0] not in '"`':
        return _normalized(text, dialect)
    strategy = strategy_of(dialect)
    name = read_identifier(text, dialect, strategy).name
    if strategy is NormalizationStrategy.CASE_SENSITIVE:
        return name
    return name.lower() if read_identifier(name.lower(), dialect, strategy).name == name else None


def _strings(value: Any) -> Iterator[str]:
    """Every string in a parsed LookML value, e.g. each field's SQL."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)


def _path(parts: list[str]) -> exp.Expr:
    """A column through relationships, e.g. `revenue.accounts.region`, of any length."""
    return exp.column(*reversed(parts[:4]), fields=parts[4:] or None)


def _is_column(result: _Result, name: str) -> bool:
    """Whether a field's calculation is just its dataset's column `name`."""
    match result:
        case exp.Column(table="") if result.name == name:
            return True
    return False


def _condition(sql: exp.Expr, value: str, datatype: str) -> exp.Expr:
    """A filter expression on a field of `datatype` as SQL, as Looker writes it:
    `<>0` on a number is `x <> 0`, which drops NULLs, while `-Free_%` on a string keeps them.
    What else Looker's syntax can say is skipped, e.g. a date's `3 months ago`."""
    is_null = sql.is_(exp.null())
    match value.lower():
        case "null":
            return is_null
        case "not null" if datatype == "string":
            raise _Skip("filter on a string")
        case "-null" | "not null":
            return exp.not_(is_null)
    # Looker reads `yes,` as `yes`: it drops the empty value after the comma.
    if datatype == "yesno" and value.lower() in ("yes", "yes,", "no"):
        return sql if value.lower() != "no" else exp.not_(exp.func("COALESCE", sql, exp.false()))
    if datatype == "number" and (match := _NUMBER_FILTER.fullmatch(value)):
        return _COMPARISONS[match[1] or "="](sql, exp.Literal.number(match[2]))
    if datatype == "string" and not _STRING_SYNTAX.search(value):
        negated = value.startswith("-")
        pattern = exp.Literal.string(value[1:] if negated else value)
        # Case insensitive, as the model sets `case_sensitive: no`.
        like = exp.func("LOWER", sql).like(exp.func("LOWER", pattern))
        return exp.or_(exp.not_(like), is_null) if negated else like
    raise _Skip(f"filter on a {datatype}")


def _drill_html(filters: list[tuple[str, str]]) -> str:
    """A converted measure's value, linked to its drill with its `filters` added, since Looker
    adds an aggregate measure's filters to its drill, and the converted are numbers. The link
    keeps one `f[...]` per field, so a field the query filters too takes the measure's filter as
    an expression, as Looker's drill does, e.g. `matches_filter(${revenue.tier}, `-Free_%`)`.
    Looker's Liquid can't `capture` the expression's parts to join them, so it starts with
    `yes`."""
    fields = "".join(
        f"{{% unless {name}._is_filtered %}}&f[{name}]={quote(value, safe='')}{{% endunless %}}"
        for name, value in filters
    )
    expressions = "".join(
        f"{{% if {name}._is_filtered %}}"
        f"{quote(f' AND matches_filter(${{{name}}}, `{value}`)', safe='')}"
        "{% endif %}"
        for name, value in filters
    )
    any_filtered = " or ".join(f"{name}._is_filtered" for name, _ in filters)
    return (
        f'<a href="{{{{ link }}}}{fields}'
        f"{{% if {any_filtered} %}}&filter_expression=yes{expressions}{{% endif %}}"
        '">{{ rendered_value }}</a>'
    )


def _parameter(definition: dict[str, Any], dialect: str) -> dict[str, Any]:
    # Looker reads a parameter without a type as a string.
    kind = definition.get("type", "string")
    datatype = exp.DataType.build(_PARAMETER_TYPES[kind], dialect=_BIGQUERY).sql(dialect)
    # NULL for clients other than Looker, which leave it out.
    parameter: dict[str, Any] = {"datatype": datatype, "default": None}
    if "default_value" in definition:
        value = definition["default_value"]
        literal = exp.Literal.number(value) if kind == "number" else exp.Literal.string(value)
        parameter["default"] = literal.sql(dialect)
    return parameter


def _included(model: Path, patterns: list[str], include: tuple[Path, ...]) -> Iterator[Path]:
    """The view files `patterns` match, as Looker reads them: `*.view` is `*.view.lkml`, and
    `/x/*` and `//project/x/*` start at the model's and another project's directory."""
    for declared in patterns:
        directories: tuple[Path, ...] = (model.parent,)
        pattern = declared
        if pattern.startswith("//"):
            directories, pattern = include, pattern[2:].partition("/")[2]
        if not pattern.endswith(("*", ".lkml")):
            pattern += ".lkml"
        for directory in directories:
            yield from (
                p for p in directory.glob(pattern.lstrip("/")) if p.name.endswith(".view.lkml")
            )


def convert(
    model: Path,
    explores: list[str],
    *,
    user_attributes: dict[str, str],
    connection: str,
    include: tuple[Path, ...] = (),
    model_name: str | None = None,
    group_label: str | None = None,
    dashboards: tuple[Path, ...] = (),
    catalog: str = "metrics",
    timezone: str | None = None,
    looker_converts: bool = False,
    dialect: str = DEFAULT_DIALECT,
) -> Conversion:
    """Converts `explores` of `model`, or all of them, reading the views it includes: from the
    model's directory, and another project's, e.g. `//shared/*.view.lkml`, from `include`'s.
    `group_label` replaces the explores', e.g. to list them apart from the model's. `dialect` is
    the one the LookML's SQL is in, Looker's connection's, e.g. `snowflake`, and the fragment's.

    Each measure becomes a `number` over its metric, e.g. `AGG(revenue.total)`, so Looker's SQL
    reads as the semantic layer's. `dashboards` read the converted explores, and a measure one of
    their custom measures is built on keeps its Looker type, e.g. `sum`, so Looker can filter it.
    Such a custom measure becomes a measure of its own on the view, its metric filtered, e.g.
    `AGG(revenue.total) FILTER (WHERE ...)`, which the tile reads instead, unless its filters
    can't be written exactly: then it stays on the tile, and `skipped` lists it.

    A join with `from`, e.g. `join: referral_account { from: accounts }`, reads its view's
    dataset, unless the view's fields convert differently for it, e.g. as one reads a join under
    it by another relationship: then the model converts again, the join with a dataset of its
    own, as Looker reads it."""
    apart: set[str] = set()
    while True:
        try:
            return _convert(
                model,
                explores,
                user_attributes=user_attributes,
                connection=connection,
                include=include,
                model_name=model_name,
                group_label=group_label,
                dashboards=dashboards,
                catalog=catalog,
                timezone=timezone,
                looker_converts=looker_converts,
                dialect=dialect,
                apart=apart,
            )
        except _CopiesDiffer as differ:
            apart |= differ.copies


def _convert(
    model: Path,
    explores: list[str],
    *,
    user_attributes: dict[str, str],
    connection: str,
    include: tuple[Path, ...],
    model_name: str | None,
    group_label: str | None,
    dashboards: tuple[Path, ...],
    catalog: str,
    timezone: str | None,
    looker_converts: bool,
    dialect: str,
    apart: set[str],
) -> Conversion:
    """`convert`, the joins with `from` in `apart` with datasets of their own."""
    parsed = lkml.load(model.read_text())
    views = {
        view["name"]: view
        for path in _included(model, parsed.get("includes", []), include)
        for view in lkml.load(path.read_text()).get("views", [])
    }
    for view in views.values():
        for dimension in view.get("dimensions", []):
            # Looker reads a dimension without SQL as its view's column of its name.
            if "sql" not in dimension and "case" not in dimension:
                dimension["sql"] = f"${{TABLE}}.{dimension['name']}"
        # A measure Looker can aggregate, e.g. `type: sum`, aggregates its value's hidden
        # dimension in the converted LookML when it's native, see `lookml_measure`. Each gets it,
        # native or not, so the fragment is the same whichever dashboards convert with it. Only
        # one reading its own view, which every explore converts alike.
        taken = {
            definition["name"]
            for kind in ("dimensions", "dimension_groups", "measures", "filters", "parameters")
            for definition in view.get(kind, [])
        }
        primary_key = next(
            (d["name"] for d in view.get("dimensions", []) if d.get("primary_key") == "yes"), None
        )
        # What a value's calculation can collide with once normalized or renamed.
        named = {
            *(_normalized(name, dialect) for name in _TABLE_COLUMN.findall(json.dumps(view))),
            *(_normalized(name, dialect) for name in taken),
        }
        for measure in view.get("measures", []):
            value = _value_name(measure["name"])
            measure_type = measure.get("type")
            # A distinct measure keyed on the primary key aggregates its value too, see
            # `_Converter.lookml_measure`; not one named like a column or field, as its
            # calculation would be renamed or normalized onto another field's, see
            # `_Converter.calculation`.
            if (
                measure_type in _DISTINCT_AGGREGATES
                and _normalized(value, dialect) not in named
                and primary_key
                and measure.get("sql_distinct_key", f"${{{primary_key}}}").strip()
                == f"${{{primary_key}}}"
            ):
                measure_type = measure_type.removesuffix("_distinct")
            if (
                measure_type in _VALUE_TYPES
                and "sql" in measure
                and value not in taken
                and _reads_own_view(view, measure["sql"])
            ):
                view.setdefault("dimensions", []).append(
                    {
                        "name": value,
                        "hidden": "yes",
                        "sql": measure["sql"],
                        "value_of": measure["name"],
                    }
                )
    by_name = {definition["name"]: definition for definition in parsed["explores"]}
    selected = [
        _extended(by_name, definition)
        for definition in parsed["explores"]
        if (not explores or definition["name"] in explores)
        and definition.get("extension") != "required"
    ]
    # Looker reads a join with `from`, e.g. `join: referral_account { from: accounts }`, as a copy
    # of that view under the join's name, so the copy is a view of its own, reading the view's
    # dataset unless it's `apart`.
    copied: dict[str, str] = {}
    for definition in selected:
        for join in definition.get("joins", []):
            if join.get("from", join["name"]) != join["name"] and join["name"] not in views:
                views[join["name"]] = {**copy.deepcopy(views[join["from"]]), "name": join["name"]}
                if join["name"] not in apart:
                    copied[join["name"]] = join["from"]
    source_model = model.name.removesuffix(".model.lkml")
    documents = {dashboard: yaml.safe_load(dashboard.read_text()) or [] for dashboard in dashboards}
    # By explore, the custom measures the dashboards' queries on the model build.
    customs: dict[str, list[_Custom]] = {}
    for custom in _custom_measures(documents):
        if custom.query.get("model") == source_model:
            customs.setdefault(custom.query.get("explore", ""), []).append(custom)
    native = frozenset(c.field["based_on"] for by_explore in customs.values() for c in by_explore)
    # The custom measures that become measures of their own, with the explore and view they're on.
    # Each also says whether it reads its view's measure of its name, which counts the same.
    generated: list[tuple[_Custom, str, str, dict[str, Any], bool]] = []
    case_sensitive = parsed.get("case_sensitive") != "no"

    def skip(custom: _Custom, reason: str) -> None:
        skipped.setdefault(reason, []).append(f"{custom.dashboard.name}: {custom.field['measure']}")

    functions = _preambles(selected, dialect)
    # What each explore's joins are, to name what explores join differently.
    drafts = {
        definition["name"]: _Converter(
            views,
            definition,
            user_attributes,
            dialect=dialect,
            timezone=timezone,
            looker_converts=looker_converts,
            copied=copied,
            functions=functions,
        )
        for definition in selected
    }
    # A view reading its explore's base joins it back, as an explore on the view does, so both
    # name and key the relationship alike.
    backs = {explore: draft.back_explores() for explore, draft in drafts.items()}
    drafts |= {
        _back_name(explore, view): _Converter(
            views,
            back,
            user_attributes,
            dialect=dialect,
            timezone=timezone,
            looker_converts=looker_converts,
            copied=copied,
            functions=functions,
        )
        for explore, by_view in backs.items()
        for view, back in by_view.items()
    }
    joins = {explore: draft.joins_by_view() for explore, draft in drafts.items()}
    crossing = _crossing([drafts[definition["name"]] for definition in selected])
    # A view's fields convert once for every explore, so they read a base back only when every
    # explore reading the base from the view joins it to the view as the relationship back does.
    ways: dict[tuple[str, str], set[str | None]] = {}
    for explore, draft in drafts.items():
        for view, prefix in draft.paths.items():
            for target, target_path in draft.paths.items():
                if target != view and target_path[: len(prefix)] == prefix:
                    direct = target_path == [*prefix, target]
                    way = json.dumps(joins[explore][target]) if direct else None
                    ways.setdefault((view, target), set()).add(way)
    for explore, by_view in backs.items():
        for view in [view for view in by_view if len(ways[(view, drafts[explore].base)]) > 1]:
            del by_view[view], drafts[_back_name(explore, view)], joins[_back_name(explore, view)]
    # A relationship is a field of its dataset, so it's renamed apart from a column of its name.
    columns = {
        draft.dataset_name(view): draft.columns[view]
        for draft in drafts.values()
        for view in draft.paths
    }

    # Relationships to the same view from different datasets don't collide. Twice, as a key that
    # reads a sibling, see `_Converter.sibling`, reads the relationship to it by its name.
    for _ in range(2):
        relationship_names: dict[tuple[str, str], dict[str, str]] = {}
        for explore, draft in drafts.items():
            for view, (join, key) in joins[explore].items():
                parent = draft.dataset_name(draft.parents[view])
                by_definition = relationship_names.setdefault((parent, view), {})
                signature = json.dumps((draft.dataset_name(view), join, key))
                name = f"rel_{view}" if view in columns[parent] else view
                draft.relationships[view] = by_definition.setdefault(
                    signature, f"{explore}__{name}" if by_definition else name
                )
        joins = {explore: draft.joins_by_view() for explore, draft in drafts.items()}
    renamed: dict[str, set[str]] = {}
    for draft in drafts.values():
        renamed.setdefault(draft.base, set()).update(draft.joined_names(draft.base))
    datasets: dict[str, Any] = {}
    # The datasets whose measures convert, which count their rows.
    measured: set[str] = set()
    groups: dict[str, dict[str, str]] = {}
    skipped: dict[str, list[str]] = {}
    lookml_explores = []
    explore_views: dict[str, dict[str, Any]] = {}
    view_paths: dict[str, dict[str, tuple[str, ...]]] = {}
    for definition in selected:
        explore = definition["name"]
        base = drafts[explore].base
        back = {
            view: drafts[_back_name(explore, view)].relationships[base] for view in backs[explore]
        }
        converter = _Converter(
            views,
            definition,
            user_attributes,
            dialect=dialect,
            relationships=drafts[explore].relationships,
            renamed=renamed,
            timezone=timezone,
            looker_converts=looker_converts,
            back=back,
            copied=copied,
            functions=functions,
            native=native,
            crossing=crossing,
            week_start_day=parsed.get("week_start_day", "monday"),
        )
        # Converting every field first, so field lists can drop the skipped ones.
        # Explores share views, so a view's skips would otherwise repeat.
        for reason, names in {**converter.skipped(), **converter.skipped_joins()}.items():
            skipped[reason] = list(dict.fromkeys([*skipped.get(reason, []), *names]))

        explore_datasets = {view: converter.dataset(view) for view in converter.paths}
        for view in converter.paths:
            name = converter.dataset_name(view)
            for kind, lookml_field in converter.fields(view):
                if isinstance(converter.result(view, lookml_field["name"], kind), _Skip):
                    continue
                if kind == "measures":
                    measured.add(name)
                if kind == "measures" or "value_of" in lookml_field:
                    group = _AGGREGATES_GROUP
                else:
                    label = str(lookml_field.get("group_label", ""))
                    # It's written as a comment, which ends at a line break.
                    group = " ".join("".join(c for c in label if c.isprintable()).split())
                if group:
                    calculation = converter.calculation(view, kind, lookml_field["name"])
                    groups.setdefault(name, {}).setdefault(calculation, group)

        edges = [
            (converter.parents[view], view, converter.relationship_name(view), join, key)
            for view, (join, key) in joins[explore].items()
        ]
        for view, name in back.items():
            join, key = joins[_back_name(explore, view)][base]
            edges.append((view, base, name, join, key))
        for parent, view, name, join, key in edges:
            target = converter.dataset_name(view)
            explore_datasets[parent].setdefault("relationships", []).append(
                {"name": name, "target": target, "key": key, "join": join}
            )

        for view, dataset in explore_datasets.items():
            name = converter.dataset_name(view)
            try:
                _merge_member(datasets, name, dataset)
            except ValueError:
                # The copy differs, or one of the view's copies merged before it.
                if differing := {view} & copied.keys() or {
                    c for c, of in copied.items() if of == name
                }:
                    raise _CopiesDiffer(differing) from None
                raise

        lookml_explore = converter.lookml_explore(catalog)
        if group_label is not None:
            lookml_explore["group_label"] = group_label
        lookml_explores.append(lookml_explore)
        for view in converter.paths:
            explore_views.setdefault(view, {})[explore] = converter.lookml_view(view)
            view_paths.setdefault(view, {})[explore] = tuple(converter.lookml_path(view))
        for custom in customs.get(explore, []):
            view, _, name = custom.field["based_on"].rpartition(".")
            # A custom measure on a dimension, or a disabled one, stays as it is.
            if converter.definition(view, name)[0] != "measures" or custom.field.get("is_disabled"):
                continue
            try:
                if custom.shared:
                    raise _Skip("custom measure named like another of its tile")
                # Its SQL reads its fields where Looker doesn't check their access grants.
                if "access_grants" in parsed:
                    raise _Skip("custom measure in a model with access grants")
                measure = converter.custom_measure(custom, case_sensitive)
            except _Skip as reason:
                skip(custom, str(reason))
                continue
            reuses = converter.reuses_view_measure(custom, measure)
            generated.append((custom, explore, view, measure, reuses))
    for view in skipped.get(_PARAMETER_JOIN, []):
        logger.warning("Skipped the join to %s: its sql_on reads a Liquid parameter", view)
    # Bind the to-one joins first so fan-out detection sees all of each target's lookup keys.
    unique_keys = {
        name: {frozenset(dataset["primary_key"])} if dataset["primary_key"] else set()
        for name, dataset in datasets.items()
    }
    relationships = [
        relationship
        for dataset in datasets.values()
        for relationship in dataset.get("relationships", [])
    ]
    # Each target's condition keys by how they were first written, with their renamed placeholders.
    condition_keys: dict[str, dict[str, tuple[list[Any], dict[str, str]]]] = {}
    for relationship in sorted(relationships, key=lambda rel: rel["join"]["many"]):
        target = relationship["target"]
        _bind_join(
            datasets[target],
            relationship,
            unique_keys[target],
            condition_keys.setdefault(target, {}),
            dialect,
        )
    _split_keyless_lookups(datasets, measured, dialect)
    # Explores share a view, read through its relationships from their base dataset. An explore
    # reaching it through others, e.g. `contacts.accounts` rather than `accounts`, joins a copy
    # read through those, named by them, as the view's fields can't read the path by explore:
    # Looker doesn't render Liquid in a primary key it dedupes on.
    lookml_views: dict[str, Any] = {}
    copies: dict[tuple[str, str], str] = {}
    for view, by_explore in explore_views.items():
        counts = Counter(view_paths[view].values())
        default = (view,) if (view,) in counts else max(counts, key=counts.__getitem__)
        for explore, lookml_view in by_explore.items():
            path = view_paths[view][explore]
            name = view if path == default else _copy_name(view, path)
            if name != view:
                copies[(explore, view)] = name
            _merge_member(lookml_views, name, {**lookml_view, "name": name})
    for lookml_explore in lookml_explores:
        for join in lookml_explore["joins"]:
            if copy_name := copies.get((lookml_explore["name"], join["name"])):
                join["from"] = copy_name
    # A custom measure becomes its view's measure, which its query reads. One named like a field
    # of the view, e.g. a dimension group's `month_month`, or like a custom measure another
    # dashboard defines differently, takes its dashboard's id, e.g. `count_2299` on
    # `2299.dashboard.yaml`. One its own dashboard defines differently takes its tile's name too,
    # e.g. `count_2299_new_logos` on tile `New Logos`, so editing another tile keeps its name.
    reserved: dict[str, set[str]] = {}
    promoted: dict[tuple[str, str], tuple[dict[str, Any], str, set[str]]] = {}
    renames: dict[int, dict[str, str]] = {}
    definitions: dict[tuple[str, str], list[tuple[Path, dict[str, Any]]]] = {}
    ambiguous: dict[int, set[str]] = {}
    for custom, explore, view, measure, _ in generated:
        key = (copies.get((explore, view), view), measure["name"])
        definitions.setdefault(key, []).append((custom.dashboard, measure))
        for node in (custom.tile, custom.query):
            if id(node) not in ambiguous:
                ambiguous[id(node)] = _ambiguous_columns(node)
    for custom, explore, view, converted, reuses in generated:
        # A column that may name it or another field can't take its new name.
        if custom.field["measure"] in ambiguous[id(custom.tile)] | ambiguous[id(custom.query)]:
            skip(custom, "custom measure in a pivoted column it can't rename")
            continue
        measure, target, name = converted, copies.get((explore, view), view), converted["name"]
        if target not in reserved:
            reserved[target] = _field_names(lookml_views[target])
        names = reserved[target]
        # It reads its view's measure of its name unless its tile shows both, or filters both
        # differently, where reading one field would drop a column or a filter.
        native = f"{view}.{name}"
        fields, filters = custom.query.get("fields") or [], custom.query.get("filters") or {}
        if name not in names or not (
            reuses
            and not {name, native} <= set(fields)
            and not (name in filters and native in filters and filters[name] != filters[native])
        ):
            conflicting_dashboards = {d for d, o in definitions[(target, name)] if o != measure}
            if name in names or conflicting_dashboards:
                # Its label stays its tile's column title.
                dashboard_id = custom.dashboard.name.partition(".")[0]
                name = f"{name}_{dashboard_id}"
                if custom.dashboard in conflicting_dashboards:
                    element = re.sub(
                        r"[^a-z0-9]+", "_", str(custom.tile.get("name") or "").lower()
                    ).strip("_")
                    name = f"{name}_{element}" if element else ""
                if (
                    not re.fullmatch(r"[a-z0-9_]+", dashboard_id)
                    or not name
                    or not custom.field.get("label")
                    or name in names
                ):
                    skip(custom, "custom measure named like another field")
                    continue
                measure = {**measure, "name": name}
            same, _, origins = promoted.setdefault((target, name), (measure, view, set()))
            if same != measure:
                skip(custom, "custom measure named like another field")
                continue
            if not origins:
                lookml_views[target].setdefault("measures", []).append(measure)
            origins.add(explore)
            # Its view's join lists the fields its explore shows, which then shows it too.
            lookml_explore = next(e for e in lookml_explores if e["name"] == explore)
            for join in lookml_explore["joins"]:
                if (
                    join["name"] == view
                    and not _lists_view(join.get("fields"), view)
                    and name not in join["fields"]
                ):
                    join["fields"] = [*join["fields"], name]
        renames.setdefault(id(custom.query), {})[custom.field["measure"]] = f"{view}.{name}"
        custom.query["dynamic_fields"].remove(custom.field)
        if not custom.query["dynamic_fields"]:
            del custom.query["dynamic_fields"]
    # Its SQL reads the view's relationships from its own explore's base, so another explore
    # sharing the view hides it, as Looker shows a custom measure only on its own tile.
    hidden: dict[str, list[str]] = {}
    for (target, name), (_, view, origins) in promoted.items():
        for explore in explore_views[view].keys() - origins:
            if copies.get((explore, view), view) == target:
                hidden.setdefault(explore, []).append(f"-{view}.{name}")
    for lookml_explore in lookml_explores:
        if fields := hidden.get(lookml_explore["name"]):
            lookml_explore["fields"] = [*lookml_explore.get("fields", ["ALL_FIELDS*"]), *fields]
    lookml_files = {
        f"{view}.view.lkml": lkml.dump({"views": [lookml_view]}) or ""
        for view, lookml_view in lookml_views.items()
    }
    model_name = model_name or model.name.removesuffix(".model.lkml")
    fragment = {
        "schema_version": "v1",
        "bundle": model_name,
        "dialect": dialect,
        "generation_meta": {"generator_name": __name__},
        "datasets": _named(datasets),
        # The analytics dbt YAML writer iterates these collections even when empty.
        "entities": [],
        "constellations": [],
    }
    lookml_model = {
        "connection": connection,
        **{
            k: v
            for k, v in parsed.items()
            if k in ("access_grants", "case_sensitive", "fiscal_month_offset", "week_start_day")
        },
        # Only what the conversion writes, so the model can share a project with others.
        "includes": [*lookml_files, *(dashboard.name for dashboard in dashboards)],
        "explores": lookml_explores,
    }
    lookml_files[f"{model_name}.model.lkml"] = lkml.dump(lookml_model) or ""
    # A dashboard's queries on the converted explores read the converted model, and its tiles
    # read the measures their custom measures became. One that changes nothing keeps its text.
    converted = {explore["name"] for explore in lookml_explores}
    for dashboard, document in documents.items():
        changed = False
        for definition in document:
            tiles = definition.get("elements", [])
            for tile in tiles:
                merged = tile.get("merged_queries", [])
                # A merged tile's own settings name the fields of all its queries.
                own = {k: v for q in [tile, *merged] for k, v in renames.get(id(q), {}).items()}
                _rename(tile, own, own)
                for query in merged:
                    _rename(query, renames.get(id(query), {}), renames.get(id(merged[0]), {}))
                changed |= bool(own)
            queries = [q for t in tiles for q in [t, *t.get("merged_queries", [])]]
            for query in [*queries, *definition.get("filters", [])]:
                if query.get("model") == source_model and query.get("explore") in converted:
                    changed |= query["model"] != model_name
                    query["model"] = model_name
        text = yaml.dump(document, Dumper=_DashboardDumper) if changed else ""
        lookml_files[dashboard.name] = text or dashboard.read_text()
    return Conversion(fragment=fragment, lookml=lookml_files, skipped=skipped, groups=groups)


# A dataset's lists that metricflow-sql loads as empty when they're left out.
_EMPTY_BY_DEFAULT = ("parameters", "primary_key", "unique_keys", "calculations", "relationships")
_DBT_YAML_HEADER_PREFIX = "# Generated from the LookML by metricflow-sql "
# Older converters' header, whose files `write_dbt_yaml` replaces too.
_OLD_DBT_YAML_HEADER_PREFIX = "# Converted from the LookML with metricflow-sql "
# A dataset's sections in dbt YAML, in order, by their banner; the keys in none of them lead.
_DBT_YAML_SECTIONS = {
    "Keys": ("primary_key", "unique_keys"),
    "Relationships": ("relationships",),
    "Source columns": ("source",),
    "Calculations": ("calculations",),
    "Parameters": ("parameters",),
}
_AGGREGATES_GROUP = "Aggregates"
# Jinja, which dbt renders in a schema file's strings, e.g. `{{ x }}`, `{% if %}` or `{# #}`.
_JINJA = re.compile(r"\{[{%#]")


class _DbtDumper(yaml.SafeDumper):
    """Writes a string with line breaks, e.g. a derived table's SQL, as a block, and indents a
    block list under its key."""

    @override
    def increase_indent(self, flow: bool = False, indentless: bool = False) -> None:
        super().increase_indent(flow, False)


def _represent_str(dumper: yaml.SafeDumper, value: str) -> yaml.Node:
    # A block keeping trailing blank lines would also keep the blank line after its section.
    block = "\n" in value and not value.endswith("\n\n")
    return dumper.represent_scalar("tag:yaml.org,2002:str", value, style="|" if block else None)


_DbtDumper.add_representer(str, _represent_str)


class _Flow(list[Any]):
    """A list written on one line, e.g. a unique key of fields, `[order_id, line]`."""


_DbtDumper.add_representer(
    _Flow,
    lambda dumper, value: dumper.represent_sequence(
        "tag:yaml.org,2002:seq", value, flow_style=True
    ),
)


def _relations(manifest: dict[str, Any], dialect: str) -> dict[tuple[str, ...], str]:
    """
    The Jinja reading each relation a dbt manifest's models, seeds, snapshots and sources build,
    by `_table_key` in `dialect`, e.g. `{{ ref('orders') }}` for `shop.main.orders`. A node of another package
    than the project's names its package, as the project's own node of the same name would
    otherwise be read. A version of a model a bare `ref` doesn't resolve to, one other than its
    latest, is pinned, e.g. `{{ ref('orders', v=1) }}`.
    """
    project = manifest.get("metadata", {}).get("project_name")
    relations: dict[tuple[str, ...], str] = {}
    for node in manifest.get("nodes", {}).values():
        if node.get("resource_type") in ("model", "seed", "snapshot") and node.get("relation_name"):
            arguments = [repr(node["name"])]
            if node.get("package_name", project) != project:
                arguments.insert(0, repr(node["package_name"]))
            if node.get("version") is not None and node["version"] != node.get("latest_version"):
                arguments.append(f"v={node['version']!r}")
            if key := _table_key(node["relation_name"], dialect):
                relations[key] = f"{{{{ ref({', '.join(arguments)}) }}}}"
    for source in manifest.get("sources", {}).values():
        if source.get("relation_name") and (key := _table_key(source["relation_name"], dialect)):
            relations[key] = f"{{{{ source({source['source_name']!r}, {source['name']!r}) }}}}"
    return relations


def _table_key(relation: str, dialect: str) -> tuple[str, ...] | None:
    """
    The parts of the table `relation` names, as `dialect`'s warehouse normalizes them, e.g. BigQuery's
    case-sensitive `Orders`; None when it isn't only a table's name, e.g. a table function's call.
    """
    try:
        table = sqlglot.parse_one(relation, into=exp.Table, dialect=dialect)
    except SqlglotError:
        return None
    if not all(isinstance(part, exp.Identifier) for part in table.parts):
        return None
    table = canonical(table, dialect, strategy_of(dialect))
    return tuple(part.name for part in table.parts)


def _raw(value: Any) -> Any:
    """`value` with each string dbt would render as Jinja kept from it, in `{% raw %}`."""
    if isinstance(value, str) and _JINJA.search(value):
        return f"{{% raw %}}{value}{{% endraw %}}"
    if isinstance(value, list):
        return [_raw(item) for item in value]
    if isinstance(value, dict):
        return {key: _raw(item) for key, item in value.items()}
    return value


def _dbt_dataset(
    dataset: dict[str, Any], relations: dict[tuple[str, ...], str], dialect: str
) -> dict[str, Any]:
    """`dataset` as a dbt schema file declares it."""
    dataset = {
        key: value
        for key, value in dataset.items()
        if not (key in _EMPTY_BY_DEFAULT and value == [])
    }
    source = dataset.get("source", {})
    # dbt doesn't render a `sql` source's SQL: its `{{ }}` are the dataset's parameters.
    sql = source.get("sql")
    dataset = _raw(dataset)
    if sql is not None:
        dataset["source"]["sql"] = sql
    if (key := _table_key(source.get("location", ""), dialect)) and (
        relation := relations.get(key)
    ):
        dataset["source"]["location"] = relation
    return dataset


def _dump(value: Any, indent: int) -> str:
    """`value` as YAML to be indented by `indent`, folded at 100 columns."""
    return yaml.dump(
        value, Dumper=_DbtDumper, sort_keys=False, width=100 - indent, allow_unicode=True
    )


def _indented(text: str, spaces: int) -> str:
    return textwrap.indent(text, " " * spaces, lambda line: line != "\n")


def _calculations_yaml(calculations: list[dict[str, Any]], groups: dict[str, str]) -> str:
    """
    `calculations` under a comment naming each group, keeping their order within it: first those
    in no group, then each group as it first appears, then the aggregates.
    """
    grouped: dict[str, list[dict[str, Any]]] = {"": []}
    for calculation in calculations:
        grouped.setdefault(groups.get(calculation["name"], ""), []).append(calculation)
    grouped[_AGGREGATES_GROUP] = grouped.pop(_AGGREGATES_GROUP, [])
    blocks = [
        (f"# {group}\n" if group else "") + _dump(members, 8)
        for group, members in grouped.items()
        if members
    ]
    return "calculations:\n" + _indented("\n".join(blocks), 2)


def _dataset_yaml(dataset: dict[str, Any], groups: dict[str, str]) -> str:
    """`dataset` as a list item, its sections under banners and apart by a blank line."""
    if "unique_keys" in dataset:
        dataset["unique_keys"] = [
            _Flow(key) if all(isinstance(part, str) and part.isprintable() for part in key) else key
            for key in dataset["unique_keys"]
        ]
    sections = []
    for title, keys in _DBT_YAML_SECTIONS.items():
        if section := {key: dataset.pop(key) for key in keys if key in dataset}:
            body = (
                _calculations_yaml(section["calculations"], groups)
                if "calculations" in section
                else _dump(section, 6)
            )
            sections.append(f"# ── {title} ".ljust(44, "─") + f"\n{body}")
    return "- " + _indented("\n".join([_dump(dataset, 6), *sections]), 2)[2:]


def dbt_yaml(
    fragment: dict[str, Any],
    manifest: dict[str, Any] | None = None,
    groups: dict[str, dict[str, str]] | None = None,
) -> dict[str, str]:
    """
    `fragment`'s datasets as dbt schema files, keyed by file name: one for each LookML view, e.g.
    `orders.yml`, under the `knowledge` key dbt-metricflow-sql reads. A dataset whose table one of
    `manifest`'s models, seeds, snapshots or sources builds reads it as `{{ ref(...) }}` or
    `{{ source(...) }}`. A string dbt would render as Jinja is kept from it in `{% raw %}`.
    Calculations are listed by `groups`, `Conversion.groups`.
    """
    # dbt reads the YAML in its warehouse's dialect, the fragment's.
    dialect = fragment["dialect"]
    relations = _relations(manifest, dialect) if manifest else {}
    files: dict[str, list[str]] = {}
    for dataset in fragment["datasets"]:
        view = dataset.get("meta", {}).get("lookml", {}).get("view", dataset["name"])
        text = _dataset_yaml(
            _dbt_dataset(dataset, relations, dialect), (groups or {}).get(view, {})
        )
        files.setdefault(f"{view}.yml", []).append(_indented(text, 4))
    header = f"{_DBT_YAML_HEADER_PREFIX}{__version__}. Edit the LookML, not this file.\n"
    return {
        name: f"{header}version: 2\nknowledge:\n  datasets:\n" + "\n".join(datasets)
        for name, datasets in files.items()
    }


def _file_id(path: Path) -> tuple[int, int]:
    status = path.stat()
    return status.st_dev, status.st_ino


def write_dbt_yaml(directory: Path, files: dict[str, str]) -> list[Path]:
    """
    Writes `files`, from `dbt_yaml`, to `directory`, and removes the schema files an earlier
    conversion wrote there that this one didn't, e.g. a view's that's gone from the LookML. A file
    without `dbt_yaml`'s header is never removed. The files removed.
    """
    directory.mkdir(parents=True, exist_ok=True)
    written = set()
    for name, text in files.items():
        (directory / name).write_text(text)
        written.add(_file_id(directory / name))
    removed = []
    for path in sorted(directory.glob("*.yml")):
        # By the file, not its name: on a case-insensitive filesystem, `orders.yml` is written to
        # an earlier conversion's `Orders.yml`.
        if not path.is_file() or _file_id(path) in written:
            continue
        with path.open(encoding="utf-8", errors="replace") as file:
            if not file.readline().startswith(
                (_DBT_YAML_HEADER_PREFIX, _OLD_DBT_YAML_HEADER_PREFIX)
            ):
                continue
        path.unlink()
        removed.append(path)
    return removed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("model", type=Path)
    parser.add_argument("explores", nargs="*", help="Explores to convert; all when none.")
    parser.add_argument("--include", type=Path, action="append", default=[])
    parser.add_argument("--model-name", help="The converted model's name; the model's by default.")
    parser.add_argument("--group-label", help="The converted explores' group label.")
    parser.add_argument("--dashboard", type=Path, action="append", default=[])
    parser.add_argument("--connection", required=True)
    parser.add_argument("--catalog", default="metrics", help="The catalog the server serves.")
    parser.add_argument(
        "--dialect",
        default=DEFAULT_DIALECT,
        help="The SQL dialect of the LookML, Looker's connection's, e.g. snowflake; by default "
        f"{DEFAULT_DIALECT}.",
    )
    parser.add_argument("--user-attribute", action="append", default=[], metavar="NAME=VALUE")
    parser.add_argument(
        "--timezone",
        help="Looker's query timezone, e.g. America/Los_Angeles; none converts nothing.",
    )
    parser.add_argument(
        "--looker-converts",
        action="store_true",
        help="Looker's connection has the timezone, so Looker converts the time fields it reads.",
    )
    parser.add_argument(
        "--out", type=Path, required=True, help="Where to write the LookML and fragment.json."
    )
    parser.add_argument(
        "--dbt-yaml",
        type=Path,
        metavar="DIR",
        help="Write the datasets as dbt schema files here, instead of fragment.json.",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        help="A dbt project's target/manifest.json, so datasets read its models with ref().",
    )
    args = parser.parse_args()
    if args.manifest and not args.dbt_yaml:
        parser.error("--manifest requires --dbt-yaml")
    manifest = json.loads(args.manifest.read_text()) if args.manifest else None
    # dbt reads the YAML's SQL in its warehouse's dialect.
    adapter = (manifest or {}).get("metadata", {}).get("adapter_type")
    if adapter and adapter != args.dialect:
        parser.error(f"the dbt project's warehouse is {adapter}: pass --dialect {adapter}")

    conversion = convert(
        args.model,
        args.explores,
        include=tuple(args.include),
        model_name=args.model_name,
        group_label=args.group_label,
        dashboards=tuple(args.dashboard),
        user_attributes=dict(a.split("=", 1) for a in args.user_attribute),
        connection=args.connection,
        catalog=args.catalog,
        timezone=args.timezone,
        looker_converts=args.looker_converts,
        dialect=args.dialect,
    )
    args.out.mkdir(parents=True, exist_ok=True)
    if args.dbt_yaml:
        files = dbt_yaml(conversion.fragment, manifest, conversion.groups)
        for path in write_dbt_yaml(args.dbt_yaml, files):
            print(f"Removed {path}, which this conversion no longer writes")
    else:
        (args.out / "fragment.json").write_text(json.dumps(conversion.fragment, indent=2))
    for name, text in conversion.lookml.items():
        (args.out / name).write_text(text)
    for reason, fields in sorted(conversion.skipped.items(), key=lambda item: -len(item[1])):
        print(f"{len(fields):5}  {reason}")
        for name in fields:
            print(f"         {name}")


if __name__ == "__main__":
    main()
