"""Converts a legacy MetricFlow semantic manifest, dbt's `semantic_manifest.json`, into a fragment.

    from metricflow_sql.converters.legacy import convert

    conversion = convert(semantic_manifest, bundle="jaffle_shop", dialect="snowflake")
    conversion.fragment  # a v1 fragment
    conversion.warnings  # what wasn't converted, and why

Or from the command line, as dbt-metricflow-sql runs it, through `metricflow-serve`:

    metricflow-serve convert-legacy target/semantic_manifest.json fragment.json \
        --bundle jaffle_shop --dialect snowflake

which writes the fragment to `fragment.json`, and prints each warning on a line of its own.

The legacy concepts map onto the fragment's as follows:

- A semantic model is a dataset of its relation, with a column for each column its expressions
  read, a calculation for each measure, e.g. `msr_revenue` of `SUM(amount)`, and a relationship
  to each entity it references, e.g. `customer`. A relationship whose entity is named like one of
  its columns, ignoring case, is prefixed, e.g. `rel_customer_id`, as a field's name can't be a
  column's. A semantic model named like an entity is suffixed, e.g. `orders_model`, as a dataset's
  name can't be an entity's.
- An entity a semantic model is primary, unique or natural for is an entity of the same name, with
  the semantic model's dataset as a source, keyed by `id`. A natural entity's validity dimensions
  add an optional `as_of` key, e.g. `:as_of >= valid_from AND (valid_to IS NULL OR :as_of <
  valid_to)`, which each relationship to it binds to its dataset's aggregation time.
- A semantic model's dimensions are attributes of its primary entity if it has the entity's key,
  e.g. `customer.region`, else roles of the `metrics` constellation, e.g. `is_instant`. A constant
  attribute, e.g. `1`, is NULL for an entity without a row, e.g. `CASE WHEN refunds.order_id IS
  NOT NULL THEN 1 END`.
- Every object is in the `legacy` namespace, apart from the project's own, e.g. `legacy.orders`.
- Every metric is a metric of the `legacy.metrics` constellation, whose roles are an entity reference
  for each entity, e.g. `customer`, `metric_time` for each dataset's aggregation time, and the
  dimensions of semantic models without their primary entity's key. A measure whose aggregation
  time isn't its semantic model's default gets a dataset of its own, e.g. `bookings__paid_at`, as
  `metric_time` is one column per dataset.
- Filters are pushed into the calculations of the measures they filter, e.g. `SUM(amount) FILTER
  (WHERE customer.region = 'EU')`.
- Cumulative metrics, offsets to a grain and non-additive dimensions are window functions and
  `PER`s over their measures' calculations, ordered by their aggregation time. A cumulative
  metric's PER fills the time spine of its grain, e.g. `PER (metric_time.ds WITH FILL)`, so its
  window reads every period, as legacy MetricFlow's does.
- An offset window is a copy of its dataset whose `metric_time` is that much later, e.g.
  `bookings__offset_14_day` with `ds + INTERVAL '14' DAY`, so the constellation joins its rows to
  the times they're of, as legacy MetricFlow joins an offset's.
- A query of `metric_time` alone lists the day time spine's days, which the constellation assigns
  `metric_time`, as legacy MetricFlow's does.
- A saved query, if `Converter` is asked to convert them, is a query of the constellation, e.g.
  `SELECT customer.region AS customer__region, AGG(revenue) AS revenue FROM legacy.metrics GROUP BY
  ALL`. Its columns have legacy MetricFlow's names, e.g. `metric_time__day`, so its exports' tables
  keep theirs. One of a cumulative metric fills its `metric_time` from the time spine, e.g. `ORDER
  BY metric_time__day WITH FILL FROM (...)`, so it lists every period, as legacy MetricFlow's
  does. Else each saved query is a warning.
- A derived metric's sum or difference is NULL when a term is, as legacy MetricFlow's is, e.g.
  `CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE a - b END`, where MetricFlow SQL counts a NULL
  term as 0.

Expressions are in the warehouse's dialect, as are the legacy manifest's, which are kept as they
are written, apart from a derived metric's sums; sqlglot writes what the conversion adds, e.g.
`ARG_MAX` or `MAX_BY`.
"""

from __future__ import annotations

import argparse
import ast
import json
import logging
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, cast

import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import SqlglotError
from sqlglot.tokenizer_core import TokenType

logger = logging.getLogger(__name__)

# The namespace of every converted object, apart from the project's own, e.g. `legacy.orders`.
# References within it are unqualified, as a reference is in its declaring object's namespace.
NAMESPACE = "legacy"
# The constellation every metric is part of, as legacy MetricFlow has one namespace of metrics.
CONSTELLATION = "metrics"
# The role of each dataset's aggregation time, as legacy queries name it.
METRIC_TIME = "metric_time"
# The key column of a converted entity, and of the validity a natural entity's sources check.
_ID = "id"
_AS_OF = "as_of"
# Prefixes measures' calculations, so they don't share a name with a column, e.g. `amount`, and a
# relationship whose entity is named like a column, e.g. `customer_id` of the column `customer_id`.
_MEASURE = "msr_"
_RELATIONSHIP = "rel_"
# Suffixes a semantic model's dataset whose name an entity has, e.g. `orders_model`.
_DATASET = "_model"
# Names the dataset of the time spine of a grain, e.g. `time_spine__day`.
_TIME_SPINE = "time_spine"
# Separates the entities and element of a legacy name, e.g. `listing__user__home_state`.
_SEPARATOR = "__"
# A Jinja expression in a legacy filter, e.g. `{{ Dimension('customer__region') }}`.
_JINJA = re.compile(r"\{\{\s*(.*?)\s*\}\}", re.DOTALL)
# Stands in for SQL that sqlglot can't write, e.g. `AGG(orders.revenue)`, while it writes the rest.
_PLACEHOLDER = "__legacy_{}"
_GRANULARITIES = (
    "nanosecond",
    "microsecond",
    "millisecond",
    "second",
    "minute",
    "hour",
    "day",
    "week",
    "month",
    "quarter",
    "year",
)
# Legacy date parts sqlglot names differently, e.g. legacy's `dow` is ISO's, Monday to Sunday.
_DATE_PARTS = {"dow": "DAYOFWEEKISO", "doy": "DAYOFYEAR"}
# Aggregations that a window over their per-period values computes exactly, by the window's
# function, e.g. a running count is a running `SUM` of each period's count.
_WINDOW_FUNCTIONS = {
    "sum": "SUM",
    "count": "SUM",
    "sum_boolean": "SUM",
    "min": "MIN",
    "max": "MAX",
}
# A cumulative metric's `period_agg`: the value of a period of the query's grain, from its
# periods of the aggregation time's grain.
_PERIOD_AGGREGATIONS = ("first", "last", "average")


@dataclass(frozen=True)
class ConversionWarning:
    """Something the conversion left out, e.g. a conversion metric."""

    path: str
    """The legacy object, e.g. `metric 'cumulative_revenue'`."""
    message: str
    """Why it wasn't converted."""

    def __str__(self) -> str:
        return f"{self.path}: {self.message}"


@dataclass(frozen=True)
class Conversion:
    fragment: dict[str, Any]
    """A v1 fragment."""
    warnings: tuple[ConversionWarning, ...]
    """What wasn't converted, in the manifest's order."""
    datasets: dict[str, str] = field(default_factory=dict)
    """Converted dataset's unqualified name -> name of the semantic model it's built from.

    E.g. `orders__offset_1_week` (not `legacy.orders__offset_1_week`) -> `orders`. Time spines'
    datasets aren't built from a semantic model, so they aren't in it."""
    queries: dict[str, str] = field(default_factory=dict)
    """Converted saved query's name -> its SQL, a query of the constellation, in the manifest's
    order. Empty unless the converter is asked to convert saved queries."""


def convert(manifest: dict[str, Any], bundle: str, dialect: str) -> Conversion:
    """
    `manifest`, a legacy semantic manifest as dbt writes it to `semantic_manifest.json`, as a
    fragment of `bundle`, whose expressions are in `dialect`, sqlglot's name for the warehouse's.
    """
    return Converter(manifest, bundle, dialect).convert()


class _Skip(Exception):
    """Why an object can't be converted."""


@dataclass(frozen=True)
class _Reference:
    """A legacy reference, e.g. `TimeDimension('metric_time', 'day')`, parsed."""

    kind: str
    """`Dimension`, `TimeDimension`, `Entity` or `Metric`."""
    path: list[str]
    """Its entities and element, e.g. `['customer', 'region']`, without a grain."""
    grain: str | None = None
    date_part: str | None = None
    descending: bool = False
    """Whether an order by it is descending, e.g. `Metric('revenue').descending(True)`."""

    def get_column_name(self) -> str:
        """Returns the name legacy MetricFlow gives its column, e.g. `metric_time__day`."""
        parts = list(self.path)
        if self.date_part is not None:
            parts.append(f"extract_{self.date_part}")
        elif self.grain is not None:
            parts.append(self.grain)
        return _SEPARATOR.join(parts)


@dataclass
class _Aggregation:
    """A measure, or a simple metric that aggregates its semantic model's rows itself."""

    model: str
    """The semantic model it aggregates."""
    name: str
    agg: str
    """Its legacy aggregation type, e.g. `sum`."""
    expr: str
    """The SQL it aggregates."""
    agg_params: dict[str, Any]
    agg_time_dimension: str | None
    non_additive_dimension: dict[str, Any] | None
    label: str | None = None
    description: str | None = None


@dataclass
class _Dataset:
    """A dataset being built: a semantic model's, or its copy for another aggregation time."""

    name: str
    model: dict[str, Any]
    agg_time_dimension: str | None
    """The time dimension `metric_time` is in this dataset, if any."""
    shift: str | None = None
    """How much later `metric_time` is than the rows' time, e.g. `INTERVAL '14' DAY`, for an
    offset: a metric two weeks ago is the rows' of two weeks before each time."""
    columns: dict[str, None] = field(default_factory=dict)
    """The columns its expressions read, in order."""
    calculations: dict[str, dict[str, Any]] = field(default_factory=dict)
    relationships: dict[str, dict[str, Any]] = field(default_factory=dict)
    # Calculations by their expression, so each is defined once, however many metrics read it.
    by_expr: dict[str, str] = field(default_factory=dict)
    used: bool = False
    """Whether a metric reads it, so the constellation assigns it roles."""

    def taken(self, name: str) -> bool:
        # Names compare ignoring case, as the loader normalizes them, e.g. `Amount` is `amount`.
        name = name.lower()
        return any(
            name == other.lower()
            for other in (*self.columns, *self.calculations, *self.relationships)
        )

    def calculation(self, expr: str, name: str, **fields: Any) -> str:
        """The name of the calculation `expr`, defining it, named `name` if it's free."""
        self.used = True
        if expr in self.by_expr:
            return self.by_expr[expr]
        unique, index = name, 1
        while self.taken(unique):
            index += 1
            unique = f"{name}_{index}"
        self.calculations[unique] = {
            "name": unique,
            "expr": expr,
            **{key: value for key, value in fields.items() if value},
        }
        self.by_expr[expr] = unique
        return unique


@dataclass(frozen=True)
class _Offset:
    """How much earlier than the query's time a metric is read: `count` `unit`s, or the start of
    `grain`, e.g. the month."""

    count: int | None = None
    unit: str | None = None
    grain: str | None = None


def _input_offset(metric_input: dict[str, Any]) -> _Offset | None:
    window = metric_input.get("offset_window")
    if window:
        unit = _unit(window["granularity"])
        if unit not in _GRANULARITIES:
            raise _Skip(f"an offset by the custom granularity `{unit}` isn't converted")
        return _Offset(count=window["count"], unit=unit)
    grain = metric_input.get("offset_to_grain")
    return _Offset(grain=_unit(grain)) if grain else None


def _combine(outer: _Offset | None, inner: _Offset | None) -> _Offset | None:
    """An input's offset within a metric read at an offset, e.g. a week ago of a week ago."""
    if outer is None or inner is None:
        return outer or inner
    if outer.grain is None and inner.grain is None and outer.unit == inner.unit:
        assert outer.count is not None
        assert inner.count is not None
        return _Offset(count=outer.count + inner.count, unit=outer.unit)
    raise _Skip(
        "an offset of an input at another offset isn't converted, unless both are windows of the same unit"
    )


def _unit(granularity: str) -> str:
    """A legacy granularity, singular, e.g. `day` for `days`."""
    granularity = granularity.lower()
    if granularity.endswith("s") and granularity[:-1] in _GRANULARITIES:
        return granularity[:-1]
    return granularity


def _fill_nulls(expr: str, fill_nulls_with: int | None) -> str:
    return expr if fill_nulls_with is None else f"COALESCE({expr}, {fill_nulls_with})"


def _in_sum(node: exp.Expr) -> bool:
    """Whether `node` is a term of a sum or difference, through parentheses, e.g. `a + b` in `(a + b) - c`."""
    parent = node.parent
    while isinstance(parent, exp.Paren):
        parent = parent.parent
    return isinstance(parent, exp.Add | exp.Sub)


def _terms(node: exp.Add | exp.Sub) -> list[exp.Expr]:
    """The terms of a sum or difference and the ones nested in it, e.g. `a`, `b` and `c` of `(a + b) - c`."""
    terms: list[exp.Expr] = []
    for operand in (node.this, node.expression):
        inner = operand.unnest()
        terms += _terms(inner) if isinstance(inner, exp.Add | exp.Sub) else [operand]
    return terms


class Converter:
    """
    Converts a legacy semantic manifest to a v1 fragment.

    A subclass may override `_format_sql` to reformat the SQL expressions it writes.
    """

    def __init__(
        self,
        manifest: dict[str, Any],
        bundle: str,
        dialect: str,
        convert_saved_queries: bool = False,
    ) -> None:
        self.bundle = bundle
        self.dialect = dialect
        # Off, each saved query is a warning: a fragment has nowhere to put a query.
        self.convert_saved_queries = convert_saved_queries
        self.warnings: list[ConversionWarning] = []
        self.models: dict[str, dict[str, Any]] = {}
        for model in manifest.get("semantic_models") or []:
            try:
                self._check_model(model)
            except _Skip as skip:
                self._warn(f"semantic model '{model['name']}'", str(skip))
                continue
            self.models[model["name"]] = model
        self.metrics: dict[str, dict[str, Any]] = {
            metric["name"]: metric for metric in manifest.get("metrics") or []
        }
        # A measure with `create_metric: true` is a simple metric of the same name, which other
        # metrics may read, as legacy MetricFlow's transformations make it.
        for model in self.models.values():
            for measure in model.get("measures") or []:
                if measure.get("create_metric") and measure["name"] not in self.metrics:
                    self.metrics[measure["name"]] = {
                        "name": measure["name"],
                        "type": "simple",
                        "label": measure.get("label"),
                        "description": measure.get("description"),
                        "config": measure.get("config"),
                        "type_params": {"measure": {"name": measure["name"]}},
                    }
        # Each semantic model's dataset name, by its name: its own, unless an entity or the
        # constellation has it, as a dataset's name can't be theirs, e.g. `orders_model` beside the
        # entity `orders`.
        reserved = {name.lower() for name in (CONSTELLATION, *self._entity_names())}
        taken = reserved | {name.lower() for name in self.models}
        self.dataset_names: dict[str, str] = {}
        for model_name in self.models:
            name, index = model_name, 1
            if name.lower() in reserved:
                name = f"{model_name}{_DATASET}"
                while name.lower() in taken:
                    index += 1
                    name = f"{model_name}{_DATASET}_{index}"
                taken.add(name.lower())
            self.dataset_names[model_name] = name
        self.saved_queries: list[dict[str, Any]] = manifest.get("saved_queries") or []
        self.spines = _time_spines(manifest)
        # The spines' datasets, by grain.
        self.spine_datasets: dict[str, dict[str, Any]] = {}
        self.aggregations: dict[str, _Aggregation] = {}
        # Datasets by semantic model, aggregation time dimension and shift.
        self.datasets: dict[tuple[str, str | None, str | None], _Dataset] = {}
        # Entities with a source, by name: the converted entity.
        self.entities: dict[str, dict[str, Any]] = {}
        # Entities with a natural source, which relationships bind `as_of` for.
        self.scd_entities: set[str] = set()
        # The columns each semantic model's elements read, by its name.
        self.model_columns: dict[str, set[str]] = {}
        self.roles: dict[str, dict[str, Any]] = {}
        # Dimension roles by semantic model: role name to expression.
        self.dimension_roles: dict[str, dict[str, str]] = {}
        self.constellation_metrics: dict[str, dict[str, Any]] = {}
        # Metrics converted or skipped so far, so each converts once whichever metric reads it.
        self.converted: dict[str, str | None] = {}

    def _entity_names(self) -> set[str]:
        """The names of the entities semantic models are sources of."""
        return {
            entity["name"]
            for model in self.models.values()
            for entity in model.get("entities") or []
            if entity["type"] != "foreign"
        }

    def _check_model(self, model: dict[str, Any]) -> None:
        """Checks `model`'s SQL parses and its references resolve, so the conversion can read it."""
        for element in (
            *(model.get("entities") or []),
            *(model.get("dimensions") or []),
            *(model.get("measures") or []),
        ):
            self._text(element)
        for name in (
            _default_time(model),
            *(measure.get("agg_time_dimension") for measure in model.get("measures") or []),
        ):
            if name is not None and _find(model.get("dimensions"), name) is None:
                raise _Skip(f"its aggregation time dimension '{name}' isn't defined")
        if not (model.get("node_relation") or {}).get("alias"):
            raise _Skip("it has no relation")

    # The conversion's phases.

    def convert(self) -> Conversion:
        """Returns the manifest's conversion: its fragment, and what wasn't converted."""
        for model in self.models.values():
            self._dataset(model["name"], _default_time(model))
        self._entities()
        self._dimension_roles()
        for model in self.models.values():
            for measure in model.get("measures") or []:
                self.aggregations[measure["name"]] = self._aggregation(model, measure)
        for name in self.metrics:
            self._metric(name)
        fragment = self._fragment()
        queries: dict[str, str] = {}
        # Only once the constellation is built: a query can only read the roles it has.
        roles = {
            role["name"]
            for constellation in fragment.get("constellations", ())
            for role in constellation.get("roles", ())
        }
        for query in self.saved_queries:
            path = f"saved query '{query['name']}'"
            if not self.convert_saved_queries:
                self._warn(path, "saved queries and exports aren't converted")
                continue
            try:
                queries[query["name"]] = self._convert_saved_query(query, roles)
            except _Skip as skip:
                self._warn(path, str(skip))
        datasets = {dataset.name: dataset.model["name"] for dataset in self.datasets.values()}
        return Conversion(fragment, tuple(self.warnings), datasets, queries)

    def _format_sql(self, sql: str) -> str:  # noqa: PLR6301 - subclasses override it
        """Returns `sql`, a SQL expression the fragment has, as the fragment writes it: as it is."""
        return sql

    def _format_sql_fields(self, obj: dict[str, Any], key: str) -> dict[str, Any]:
        """Returns a copy of `obj` with its `key`, a SQL expression, formatted, if it has it."""
        if key not in obj:
            return obj
        return {**obj, key: self._format_sql(obj[key])}

    def _fragment(self) -> dict[str, Any]:
        fragment: dict[str, Any] = {
            "schema_version": "v1",
            "bundle": self.bundle,
            "dialect": self.dialect,
        }
        # The constellation first, as it defines the spine dataset it assigns.
        constellation = self._constellation() if self.constellation_metrics else None
        datasets = [
            *(self._dataset_document(dataset) for dataset in self.datasets.values()),
            *self.spine_datasets.values(),
        ]
        if datasets:
            fragment["datasets"] = datasets
        if self.entities:
            fragment["entities"] = [
                self._entity_document(entity) for entity in self.entities.values()
            ]
        if constellation is not None:
            fragment["constellations"] = [constellation]
        return fragment

    def _entity_document(self, entity: dict[str, Any]) -> dict[str, Any]:
        """Returns the fragment's copy of `entity`, namespaced, with its SQL formatted."""
        document = {**entity, "name": _namespaced(entity["name"])}
        document["sources"] = [
            self._format_sql_fields(source, "on") for source in entity["sources"]
        ]
        if "attributes" in entity:
            document["attributes"] = [
                self._format_sql_fields(attribute, "expr") for attribute in entity["attributes"]
            ]
        return document

    def _constellation(self) -> dict[str, Any]:
        facts: list[dict[str, Any]] = []
        for dataset in self.datasets.values():
            if not dataset.used:
                continue
            # Metrics only read facts, so every used dataset needs one, even without roles.
            roles = self._assignments(dataset)
            fact: dict[str, Any] = {"dataset": dataset.name}
            if roles:
                fact["roles"] = [self._format_sql_fields(role, "expr") for role in roles]
            facts.append(fact)
        # A query of `metric_time` alone lists the day spine's days, as legacy MetricFlow's does.
        spine = self.spines.get("day")
        if spine is not None and facts:
            facts.append(
                {
                    "dataset": self._spine_dataset("day", spine),
                    "roles": [{"name": METRIC_TIME, "expr": self._format_sql(spine.column)}],
                }
            )
        used = {role["name"] for fact in facts for role in fact.get("roles", ())}
        constellation: dict[str, Any] = {
            "name": _namespaced(CONSTELLATION),
            "roles": [role for name, role in self.roles.items() if name in used],
            "metrics": [
                self._format_sql_fields(metric, "expr")
                for metric in self.constellation_metrics.values()
            ],
        }
        if facts:
            constellation["facts"] = facts
        return {key: value for key, value in constellation.items() if value}

    def _assignments(self, dataset: _Dataset) -> list[dict[str, str]]:
        roles: list[dict[str, str]] = []
        model = dataset.model
        for entity in model.get("entities") or []:
            name = entity["name"]
            if name in dataset.relationships:
                roles.append({"name": name, "expr": self._relationship(model, name)})
            elif name not in self.entities and name in self.roles:
                roles.append({"name": name, "expr": self._text(entity)})
        if dataset.agg_time_dimension is not None:
            roles.append({"name": METRIC_TIME, "expr": self._time(dataset)})
        for name, expr in self.dimension_roles.get(model["name"], {}).items():
            roles.append({"name": name, "expr": expr})
        return roles

    def _dataset_document(self, dataset: _Dataset) -> dict[str, Any]:
        model = dataset.model
        location = _location(model.get("node_relation") or {})
        document: dict[str, Any] = {
            "name": _namespaced(dataset.name),
            "label": model.get("label"),
            "description": model.get("description"),
            "meta": _meta(model),
            "source": {
                "location": location,
                "columns": [{"name": name} for name in dataset.columns],
            },
            "primary_key": self._dataset_key(model),
            "calculations": [
                self._format_sql_fields(calculation, "expr")
                for calculation in dataset.calculations.values()
            ],
            "relationships": [
                {
                    **relationship,
                    "key": [
                        self._format_sql_fields(column, "expr") for column in relationship["key"]
                    ],
                }
                for relationship in dataset.relationships.values()
            ],
        }
        return {key: value for key, value in document.items() if value}

    def _dataset_key(self, model: dict[str, Any]) -> list[str]:
        """The primary entity's column, if it's a column."""
        for entity in model.get("entities") or []:
            if entity["type"] == "primary":
                column = self._expr(entity)
                if type(column) is exp.Column and not column.table:
                    return [column.name]
        return []

    # Datasets.

    def _dataset(
        self, model_name: str, agg_time_dimension: str | None, offset: _Offset | None = None
    ) -> _Dataset:
        """
        The dataset of `model_name`'s rows with `agg_time_dimension` as `metric_time`: the
        semantic model's, or, for an aggregation time that isn't its default, a copy of it. At
        an offset window, e.g. 14 days, a copy whose `metric_time` is that much later, e.g.
        `bookings__offset_14_day`, so the constellation joins its rows to the times they're of.
        """
        shift = None
        if offset is not None:
            assert offset.count is not None
            assert offset.unit is not None
            assert offset.grain is None
            shift = self._interval(offset.count, offset.unit)
        key = (model_name, agg_time_dimension, shift)
        if key not in self.datasets:
            model = self.models[model_name]
            default = _default_time(model)
            name = self.dataset_names[model_name]
            if agg_time_dimension != default:
                name = f"{name}{_SEPARATOR}{agg_time_dimension}"
            if offset is not None:
                if agg_time_dimension is None:
                    raise _Skip(f"semantic model '{model_name}' has no aggregation time")
                name = f"{name}{_SEPARATOR}offset_{offset.count}_{offset.unit}"
            dataset = _Dataset(name, model, agg_time_dimension, shift)
            self.datasets[key] = dataset
            for element in self._get_column_elements(model):
                self._read_columns(dataset, self._expr(element))
            self._relationships(dataset)
        return self.datasets[key]

    def _get_column_elements(self, model: dict[str, Any]) -> list[dict[str, Any]]:
        """
        Returns the elements whose SQL reads `model`'s columns: its entities, dimensions and
        measures, and the simple metrics that aggregate its rows themselves.
        """
        metrics = []
        for metric in self.metrics.values():
            if _aggregation_params(metric).get("semantic_model") != model["name"]:
                continue
            # As `_metric_aggregation` reads it: an aggregation without `expr` is of the
            # column named like the metric.
            element = {
                "name": metric["name"],
                "expr": (metric.get("type_params") or {}).get("expr"),
            }
            try:
                self._expr(element)
            except _Skip:
                # The metric's own conversion reports it, without failing the dataset's other metrics.
                continue
            metrics.append(element)
        return [
            *(model.get("entities") or []),
            *(model.get("dimensions") or []),
            *(model.get("measures") or []),
            *metrics,
        ]

    @staticmethod
    def _read_columns(dataset: _Dataset, expr: exp.Expr) -> None:
        for column in expr.find_all(exp.Column):
            # Once each, ignoring case, e.g. `Amount` and `amount` are one column.
            if not column.table and not dataset.taken(column.name):
                dataset.columns[column.name] = None

    def _relationships(self, dataset: _Dataset) -> None:
        """
        A relationship to each entity `dataset`'s semantic model references, and to each it's a
        source of if it has measures, for its metrics' roles. Each binds a natural entity's
        `as_of` to the dataset's aggregation time.
        """
        model = dataset.model
        has_measures = bool(model.get("measures")) or any(
            _aggregation_params(metric).get("semantic_model") == model["name"]
            for metric in self.metrics.values()
        )
        for entity in model.get("entities") or []:
            kind, entity_name = entity["type"], entity["name"]
            if entity_name not in self.entities:
                continue
            if kind != "foreign" and (not has_measures or kind == "natural"):
                continue
            key = [{"name": _ID, "expr": self._text(entity)}]
            if entity_name in self.scd_entities and dataset.agg_time_dimension is not None:
                time = _dimension(model, dataset.agg_time_dimension)
                key.append({"name": _AS_OF, "expr": self._text(time)})
            dataset.relationships[entity_name] = {
                "name": self._relationship(model, entity_name),
                "target": entity_name,
                "key": key,
            }

    def _relationship(self, model: dict[str, Any], entity: str) -> str:
        """
        The name of `model`'s relationship to `entity`: the entity's, unless one of the semantic
        model's columns has it ignoring case, e.g. `rel_customer_id` beside the column
        `customer_id` or `Customer_Id`.
        """
        if model["name"] not in self.model_columns:
            self.model_columns[model["name"]] = {
                column.name.lower()
                for element in self._get_column_elements(model)
                for column in self._expr(element).find_all(exp.Column)
                if not column.table
            }
        if entity.lower() in self.model_columns[model["name"]]:
            return f"{_RELATIONSHIP}{entity}"
        return entity

    # Entities and roles.

    def _entities(self) -> None:
        """The entities semantic models are sources of, with their dimensions as attributes."""
        for model in self.models.values():
            for entity in model.get("entities") or []:
                if entity["type"] == "foreign":
                    continue
                converted = self.entities.setdefault(
                    entity["name"],
                    {
                        "name": entity["name"],
                        "key": [{"name": _ID}],
                        "sources": [],
                        "attributes": [],
                    },
                )
                for key in ("label", "description"):
                    if entity.get(key) and key not in converted:
                        converted[key] = entity[key]
                on = f"{self._text(entity)} = :{_ID}"
                if entity["type"] == "natural":
                    validity = self._validity(model)
                    if validity is None:
                        self._warn(
                            f"entity '{entity['name']}' of semantic model '{model['name']}'",
                            "a natural entity needs validity dimensions; it's converted as unique",
                        )
                    else:
                        on = f"{on} AND {validity}"
                        self.scd_entities.add(entity["name"])
                converted["sources"].append(
                    {"dataset": self.dataset_names[model["name"]], "on": on}
                )
        for name in self.scd_entities:
            self.entities[name]["key"].append({"name": _AS_OF, "optional": True})
        # Now that entities are known, relationships to them.
        for dataset in self.datasets.values():
            self._relationships(dataset)
        for model in self.models.values():
            entity = self._keyed_primary_entity(model)
            if entity is None:
                continue
            attributes = self.entities[entity]["attributes"]
            names = {attribute["name"] for attribute in attributes}
            dataset_name = self.dataset_names[model["name"]]
            for dimension in model.get("dimensions") or []:
                attribute = {
                    "name": dimension["name"],
                    "label": dimension.get("label"),
                    "description": dimension.get("description"),
                    "expr": self._attribute_expr(model, dimension, entity),
                }
                self._add_attribute(entity, attributes, names, attribute)
            for other in model.get("entities") or []:
                if other["type"] != "foreign":
                    continue
                if other["name"] in self.entities:
                    expr = f"{dataset_name}.{self._relationship(model, other['name'])}"
                else:
                    expr = self._attribute_expr(model, other, entity)
                self._add_attribute(
                    entity, attributes, names, {"name": other["name"], "expr": expr}
                )
        for converted in self.entities.values():
            if not converted["attributes"]:
                del converted["attributes"]
            else:
                converted["attributes"] = [
                    {key: value for key, value in attribute.items() if value}
                    for attribute in converted["attributes"]
                ]

    def _attribute_expr(self, model: dict[str, Any], element: dict[str, Any], entity: str) -> str:
        """
        The expression of `element` as an attribute of `entity`, over `model`'s dataset's columns.
        A constant, e.g. `1`, is the dataset's only where it has a row of the entity, e.g. `CASE
        WHEN refunds.order_id IS NOT NULL THEN 1 END`, as legacy MetricFlow joins a dimension's
        rows, so it's NULL for an entity without one.
        """
        dataset = self.dataset_names[model["name"]]
        if any(not column.table for column in self._expr(element).find_all(exp.Column)):
            return self._qualified(element, dataset)
        key = self._qualified(_entity(model, entity), dataset)
        return f"CASE WHEN {key} IS NOT NULL THEN {self._text(element)} END"

    def _add_attribute(
        self,
        entity: str,
        attributes: list[dict[str, Any]],
        names: set[str],
        attribute: dict[str, Any],
    ) -> None:
        if attribute["name"] in names:
            existing = next(a for a in attributes if a["name"] == attribute["name"])
            if existing["expr"] != attribute["expr"]:
                self._warn(
                    f"dimension '{entity}{_SEPARATOR}{attribute['name']}'",
                    f"another source already defines it as `{existing['expr']}`",
                )
            return
        names.add(attribute["name"])
        attributes.append(attribute)

    def _validity(self, model: dict[str, Any]) -> str | None:
        """The condition of a natural entity's source on `:as_of`, from its validity dimensions."""
        start = end = None
        for dimension in model.get("dimensions") or []:
            validity = (dimension.get("type_params") or {}).get("validity_params") or {}
            if validity.get("is_start"):
                start = self._text(dimension)
            if validity.get("is_end"):
                end = self._text(dimension)
        if start is None or end is None:
            return None
        return f":{_AS_OF} >= {start} AND ({end} IS NULL OR :{_AS_OF} < {end})"

    @staticmethod
    def _keyed_primary_entity(model: dict[str, Any]) -> str | None:
        """The semantic model's primary entity, if the semantic model is a source of it."""
        primary = _primary_entity(model)
        for entity in model.get("entities") or []:
            if entity["name"] == primary and entity["type"] != "foreign":
                return primary
        return None

    def _dimension_roles(self) -> None:
        """
        Roles for entities with no source, of their values, e.g. a foreign key, and for the
        dimensions of semantic models without their primary entity's key.
        """
        self.roles[METRIC_TIME] = {"name": METRIC_TIME}
        for model in self.models.values():
            for entity in model.get("entities") or []:
                name = entity["name"]
                if name in self.entities:
                    self.roles.setdefault(name, {"name": name, "datatype": f"REF({name})"})
                else:
                    self.roles.setdefault(name, {"name": name})
        entity_roles = set(self.roles)
        for model in self.models.values():
            if self._keyed_primary_entity(model) is not None:
                continue
            roles = self.dimension_roles.setdefault(model["name"], {})
            for dimension in model.get("dimensions") or []:
                name = dimension["name"]
                if name in entity_roles:
                    taken = "it's reserved" if name == METRIC_TIME else f"entity '{name}' has it"
                    self._warn(
                        f"dimension '{name}' of semantic model '{model['name']}'",
                        f"its name can't be a role: {taken}",
                    )
                    continue
                role = self.roles.setdefault(name, {"name": name})
                for key in ("label", "description"):
                    if dimension.get(key) and key not in role:
                        role[key] = dimension[key]
                roles[name] = self._text(dimension)

    # Measures and metrics.

    def _aggregation(self, model: dict[str, Any], measure: dict[str, Any]) -> _Aggregation:
        return _Aggregation(
            model=model["name"],
            name=measure["name"],
            agg=measure["agg"],
            expr=self._text(measure),
            agg_params=measure.get("agg_params") or {},
            agg_time_dimension=measure.get("agg_time_dimension") or _default_time(model),
            non_additive_dimension=measure.get("non_additive_dimension"),
            label=measure.get("label"),
            description=measure.get("description"),
        )

    def _metric(self, name: str) -> str | None:
        """Converts the metric `name`; its constellation metric's name, or None if it's skipped."""
        if name in self.converted:
            return self.converted[name]
        # Reading itself, e.g. a derived metric of itself, is a cycle: legacy validation rejects it.
        self.converted[name] = None
        metric = self.metrics.get(name)
        if metric is None:
            return None
        try:
            expr = self._metric_sql(metric, [])
        except _Skip as skip:
            self._warn(f"metric '{name}'", str(skip))
            return None
        if name in self.roles:
            self._warn(f"metric '{name}'", "its name is taken by a role")
            return None
        self._add_metric(name, expr, metric)
        self.converted[name] = name
        return name

    def _add_metric(self, name: str, expr: str, source: dict[str, Any]) -> None:
        metric = {
            "name": name,
            "label": source.get("label"),
            "description": source.get("description"),
            "meta": _meta(source),
            "expr": expr,
        }
        self.constellation_metrics[name] = {k: v for k, v in metric.items() if v}

    def _metric_sql(
        self,
        metric: dict[str, Any],
        filters: list[str],
        name: str | None = None,
        offset: _Offset | None = None,
    ) -> str:
        """
        The SQL of `metric` in the constellation, with `filters`, legacy where templates, at
        `offset`. The calculations it defines for them are named `name`, else the metric's. A
        ratio's or derived metric's are its inputs', at the same time.
        """
        name = name or cast(str, metric["name"])
        filters = [*filters, *_filters(metric.get("filter"))]
        params = metric.get("type_params") or {}
        kind = metric["type"]
        if kind == "simple":
            return self._simple(metric, filters, name, offset)
        if kind == "ratio":
            numerator = self._input(
                params["numerator"], filters, f"{name}{_SEPARATOR}numerator", offset
            )
            denominator = self._input(
                params["denominator"], filters, f"{name}{_SEPARATOR}denominator", offset
            )
            double = exp.DataType.build("double", dialect=self.dialect)
            ratio = exp.Div(
                this=exp.cast(_placeholder("numerator"), double),
                expression=exp.Nullif(
                    this=exp.cast(_placeholder("denominator"), double),
                    expression=exp.Literal.number(0),
                ),
            )
            return self._render(ratio, numerator=numerator, denominator=denominator)
        if kind == "derived":
            return self._derived(metric, filters, name, offset)
        if kind == "cumulative":
            return self._cumulative(metric, filters, name, offset)
        raise _Skip(f"{kind} metrics aren't converted")

    def _simple(
        self, metric: dict[str, Any], filters: list[str], name: str, offset: _Offset | None
    ) -> str:
        params = metric.get("type_params") or {}
        measure = params.get("measure")
        fill_nulls_with = params.get("fill_nulls_with")
        join_to_timespine = params.get("join_to_timespine")
        if measure is not None:
            aggregation = self.aggregations.get(measure["name"])
            if aggregation is None:
                raise _Skip(f"its measure '{measure['name']}' isn't defined")
            filters = [*filters, *_filters(measure.get("filter"))]
            if measure.get("fill_nulls_with") is not None:
                fill_nulls_with = measure["fill_nulls_with"]
            join_to_timespine = join_to_timespine or measure.get("join_to_timespine")
        else:
            aggregation = self._metric_aggregation(metric)
        if join_to_timespine:
            self._warn(
                f"metric '{metric['name']}'",
                "`join_to_timespine` isn't converted: periods without rows are left out",
            )
        to_grain = offset is not None and offset.grain is not None
        dataset, calculation = self._calculation(
            aggregation,
            filters,
            f"{name}{_SEPARATOR}input" if to_grain else name,
            None if to_grain else offset,
        )
        if to_grain:
            assert offset is not None
            calculation = self._shift(dataset, calculation, offset, name)
        return _fill_nulls(f"AGG({dataset.name}.{calculation})", fill_nulls_with)

    def _metric_aggregation(self, metric: dict[str, Any]) -> _Aggregation:
        """A simple metric that aggregates its semantic model's rows itself, as a measure would."""
        params = metric.get("type_params") or {}
        aggregation = _aggregation_params(metric)
        model = self.models.get(aggregation.get("semantic_model") or "")
        if model is None:
            raise _Skip("it has neither a measure nor a semantic model")
        expr = params.get("expr") or metric["name"]
        return _Aggregation(
            model=model["name"],
            name=metric["name"],
            agg=aggregation["agg"],
            expr=self._checked(str(expr)),
            agg_params=aggregation.get("agg_params") or {},
            agg_time_dimension=aggregation.get("agg_time_dimension") or _default_time(model),
            non_additive_dimension=aggregation.get("non_additive_dimension"),
        )

    def _calculation(
        self,
        aggregation: _Aggregation,
        filters: list[str],
        name: str | None = None,
        offset: _Offset | None = None,
    ) -> tuple[_Dataset, str]:
        """The dataset and calculation of `aggregation` with `filters`, at an offset window, defining it."""
        dataset = self._dataset(aggregation.model, aggregation.agg_time_dimension, offset)
        condition = self._condition(dataset, filters)
        aggregate = self._aggregate_expr(aggregation, condition)
        expr = self._non_additive(aggregation, aggregate, dataset)
        # A filtered calculation is the metric's, the rest the measure's.
        calculation_name = name if filters and name else f"{_MEASURE}{aggregation.name}"
        fields = {}
        if not filters:
            fields = {"label": aggregation.label, "description": aggregation.description}
        return dataset, dataset.calculation(expr, calculation_name, **fields)

    def _aggregate_expr(self, aggregation: _Aggregation, condition: str | None) -> str:
        """The aggregate of `aggregation`'s rows, those `condition` holds for if it's given."""
        expr = _placeholder("expr")
        agg = aggregation.agg
        params = aggregation.agg_params
        aggregate: exp.Expr
        if agg == "sum":
            aggregate = exp.Sum(this=expr)
        elif agg == "sum_boolean":
            aggregate = exp.Sum(
                this=exp.cast(expr, exp.DataType.build("int", dialect=self.dialect))
            )
        elif agg == "min":
            aggregate = exp.Min(this=expr)
        elif agg == "max":
            aggregate = exp.Max(this=expr)
        elif agg == "count":
            aggregate = exp.Count(this=expr)
        elif agg == "count_distinct":
            aggregate = exp.Count(this=exp.Distinct(expressions=[expr]))
        elif agg == "average":
            aggregate = exp.Avg(this=expr)
        elif agg in ("median", "percentile"):
            aggregate = self._percentile(
                expr,
                0.5 if agg == "median" else params.get("percentile"),
                discrete=bool(params.get("use_discrete_percentile")),
                approximate=bool(params.get("use_approximate_percentile")),
            )
        else:
            raise _Skip(f"its aggregation `{agg}` isn't converted")
        if condition is None:
            return self._render(aggregate, expr=aggregation.expr)
        filtered = exp.Filter(this=aggregate, expression=exp.Where(this=_placeholder("condition")))
        return self._render(filtered, expr=aggregation.expr, condition=condition)

    @staticmethod
    def _percentile(
        expr: exp.Column, percentile: Any, discrete: bool, approximate: bool
    ) -> exp.Expr:
        if type(percentile) not in (int, float):
            raise _Skip("its percentile isn't a number")
        quantile = exp.Literal.number(percentile)
        if approximate:
            return exp.ApproxQuantile(this=expr, quantile=quantile)
        function = exp.PercentileDisc if discrete else exp.PercentileCont
        return exp.WithinGroup(
            this=function(this=quantile),
            expression=exp.Order(expressions=[exp.Ordered(this=expr)]),
        )

    def _non_additive(self, aggregation: _Aggregation, aggregate: str, dataset: _Dataset) -> str:
        """
        `aggregate` of the rows of the last or first value of a non-additive dimension, e.g. a
        balance's last day: `MAX_BY(SUM(balance) PER (ds), ds)`. With `window_groupings`, of each
        group's, e.g. each customer's last day: `SUM(MAX_BY(SUM(balance) PER (customer_id, ds),
        ds) PER (customer_id))`, which only an aggregation of its per-group values can combine.
        """
        dimension = aggregation.non_additive_dimension
        if not dimension:
            return aggregate
        model = self.models[aggregation.model]
        time = self._text(_dimension(model, dimension["name"]))
        groupings = [
            self._text(_entity(model, grouping))
            for grouping in dimension.get("window_groupings") or []
        ]
        by = exp.ArgMin if dimension.get("window_choice") == "min" else exp.ArgMax
        per = ", ".join([*groupings, time])
        chosen = self._render(
            by(this=_placeholder("value"), expression=_placeholder("time")),
            value=f"{aggregate} PER ({per})",
            time=time,
        )
        if not groupings:
            return chosen
        combine = _WINDOW_FUNCTIONS.get(aggregation.agg)
        if combine is None:
            raise _Skip(
                f"a non-additive dimension's `window_groupings` can't combine `{aggregation.agg}`"
            )
        return f"{combine}({chosen} PER ({', '.join(groupings)}))"

    def _input(
        self,
        metric_input: dict[str, Any],
        filters: list[str],
        calculation: str,
        offset: _Offset | None,
    ) -> str:
        """
        The SQL of a ratio or derived metric's input metric, with its filters, at its offset from
        the metric's `offset`. Its calculations are named `calculation`.
        """
        name = metric_input["name"]
        metric = self.metrics.get(name)
        if metric is None:
            raise _Skip(f"its input metric '{name}' isn't defined")
        filters = [*filters, *_filters(metric_input.get("filter"))]
        offset = _combine(offset, _input_offset(metric_input))
        if not filters and offset is None:
            converted = self._metric(name)
            if converted is None:
                raise _Skip(f"its input metric '{name}' isn't converted")
            return f"AGG({converted})"
        return self._metric_sql(metric, filters, calculation, offset)

    def _derived(
        self, metric: dict[str, Any], filters: list[str], name: str, offset: _Offset | None
    ) -> str:
        params = metric.get("type_params") or {}
        inputs = {}
        for metric_input in params.get("metrics") or []:
            alias = metric_input.get("alias") or metric_input["name"]
            inputs[alias] = self._parenthesized(
                self._input(metric_input, filters, f"{name}{_SEPARATOR}{alias}", offset)
            )
        expr = self._null_propagating(str(params.get("expr") or ""))
        columns = {
            column.name for column in self._parse(expr).find_all(exp.Column) if not column.table
        }
        return self._replace_names(
            expr, lambda column: inputs[column] if column in inputs and column in columns else None
        )

    def _null_propagating(self, expr: str) -> str:
        """
        `expr` with each sum or difference NULL when a term is, as legacy MetricFlow's are, e.g.
        `CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE a - b END` for `a - b`. MetricFlow SQL
        counts a NULL term of a metric's sum as 0, so a month without revenue would grow -100%.
        """
        tree = self._parse(expr)
        # Deepest first, so a sum inside a term, e.g. in `f(a + b) - c`, is a term already.
        tops = [node for node in tree.find_all(exp.Add, exp.Sub, bfs=False) if not _in_sum(node)]
        if not tops:
            return expr
        for top in reversed(tops):
            terms = [term for term in _terms(top) if not isinstance(term, exp.Literal)]
            if terms:
                condition = exp.or_(*(term.copy().is_(exp.null()) for term in terms))
                case = exp.case().when(condition, exp.null()).else_(top.copy())
                tree = case if top is tree else tree
                top.replace(case)
        # Function names as written, as a quoted one, e.g. `"Scaled"(x)`, is case-sensitive.
        return tree.sql(dialect=self.dialect, normalize_functions=False)

    def _single_aggregation(
        self, metric: dict[str, Any], filters: list[str]
    ) -> tuple[_Aggregation, list[str], int | None]:
        """
        The aggregation of a simple metric, with its filters and `fill_nulls_with`, for a window
        over it, which must be of one dataset.
        """
        if metric["type"] != "simple":
            raise _Skip(f"a window over a {metric['type']} metric isn't converted")
        params = metric.get("type_params") or {}
        filters = [*filters, *_filters(metric.get("filter"))]
        measure = params.get("measure")
        fill_nulls_with = cast(int | None, params.get("fill_nulls_with"))
        if measure is None:
            return self._metric_aggregation(metric), filters, fill_nulls_with
        aggregation = self.aggregations.get(measure["name"])
        if aggregation is None:
            raise _Skip(f"its measure '{measure['name']}' isn't defined")
        if measure.get("fill_nulls_with") is not None:
            fill_nulls_with = cast(int, measure["fill_nulls_with"])
        return aggregation, [*filters, *_filters(measure.get("filter"))], fill_nulls_with

    def _shift(self, dataset: _Dataset, calculation: str, offset: _Offset, name: str) -> str:
        """
        The calculation of `calculation` at its grain's first, e.g. its month's first day with
        rows. An offset window is a shifted dataset's instead, see `_dataset`.
        """
        assert offset.grain is not None
        time = self._time(dataset)
        truncated = self._truncate(time, offset.grain)
        window = (
            f"FIRST_VALUE(AGG({calculation})) OVER (PARTITION BY EXCLUDING {time}, {truncated} "
            f"ORDER BY {time} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
        )
        return dataset.calculation(window, name)

    def _cumulative(
        self, metric: dict[str, Any], filters: list[str], name: str, offset: _Offset | None
    ) -> str:
        """
        A running aggregation over each period of the aggregation time's grain, of the period of
        the query's grain's first, last or average: e.g. `MIN_BY(SUM(AGG(revenue)) OVER
        (PARTITION BY EXCLUDING ds ORDER BY ds ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        PER (ds), ds)`.
        """
        params = metric.get("type_params") or {}
        cumulative = params.get("cumulative_type_params") or {}
        window = cumulative.get("window") or params.get("window")
        grain_to_date = cumulative.get("grain_to_date") or params.get("grain_to_date")
        period_agg = cumulative.get("period_agg") or "first"
        base = cumulative.get("metric")
        if base is not None:
            base_metric = self.metrics.get(base["name"])
            if base_metric is None:
                raise _Skip(f"its input metric '{base['name']}' isn't defined")
            aggregation, filters, fill_nulls_with = self._single_aggregation(
                base_metric, [*filters, *_filters(base.get("filter"))]
            )
        else:
            measure = params.get("measure")
            if measure is None or measure["name"] not in self.aggregations:
                raise _Skip("its measure isn't defined")
            aggregation = self.aggregations[measure["name"]]
            filters = [*filters, *_filters(measure.get("filter"))]
            fill_nulls_with = measure.get("fill_nulls_with")
        function = _WINDOW_FUNCTIONS.get(aggregation.agg)
        if function is None:
            raise _Skip(
                f"a cumulative `{aggregation.agg}` isn't converted: a window over each period's "
                "value can't compute it"
            )
        if aggregation.non_additive_dimension:
            raise _Skip("a cumulative metric of a non-additive measure isn't converted")
        if period_agg not in _PERIOD_AGGREGATIONS:
            raise _Skip(f"its `period_agg` `{period_agg}` isn't converted")
        to_grain = offset is not None and offset.grain is not None
        dataset, calculation = self._calculation(
            aggregation, filters, f"{name}{_SEPARATOR}input", None if to_grain else offset
        )
        time = self._time(dataset)
        # Its PER fills every period, so the window reads them all.
        spine = self._spine_key(dataset)
        per = f"{spine} WITH FILL" if spine is not None else time
        partition = f"PARTITION BY EXCLUDING {time}"
        frame = "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
        if window:
            frame = self._window_frame(
                metric, dataset, window["count"], _unit(window["granularity"])
            )
        elif grain_to_date:
            truncated = self._truncate(time, _unit(grain_to_date))
            partition = f"{partition}, {truncated}"
        running = f"{function}(AGG({calculation})) OVER ({partition} ORDER BY {time} {frame})"
        if period_agg == "average":
            expr = f"AVG({running} PER ({per}))"
        else:
            by = exp.ArgMin if period_agg == "first" else exp.ArgMax
            expr = self._render(
                by(this=_placeholder("running"), expression=_placeholder("time")),
                running=f"{running} PER ({per})",
                time=time,
            )
        # At an offset to a grain, it's the metric's own calculation that's shifted.
        calculation = dataset.calculation(expr, metric["name"] if to_grain else name)
        if to_grain:
            assert offset is not None
            calculation = self._shift(dataset, calculation, offset, name)
        return _fill_nulls(f"AGG({dataset.name}.{calculation})", fill_nulls_with)

    def _window_frame(
        self, metric: dict[str, Any], dataset: _Dataset, count: int, unit: str
    ) -> str:
        """
        The frame of the `count` `unit`s up to each period, which `RANGE` can only exclude the
        start of by its own grain, e.g. `7 days` at a day's grain is the current day and 6 before.
        """
        grain = self._grain(dataset)
        if unit == "week" and grain == "day":
            count, unit = count * 7, "day"
        if unit == grain:
            if count == 1:
                return "RANGE BETWEEN CURRENT ROW AND CURRENT ROW"
            return f"RANGE BETWEEN {self._interval(count - 1, unit)} PRECEDING AND CURRENT ROW"
        self._warn(
            f"metric '{metric['name']}'",
            f"its window of {count} {unit} includes the {grain} at its start, as the aggregation "
            f"time's grain is a {grain}",
        )
        return f"RANGE BETWEEN {self._interval(count, unit)} PRECEDING AND CURRENT ROW"

    # Filters.

    def _condition(self, dataset: _Dataset, filters: list[str]) -> str | None:
        """`filters`, legacy where templates, as one condition on `dataset`."""
        conditions = [self._filter(dataset, where) for where in filters]
        if not conditions:
            return None
        if len(conditions) == 1:
            return conditions[0]
        return " AND ".join(self._parenthesized(condition) for condition in conditions)

    def _filter(self, dataset: _Dataset, where: str) -> str:
        """A legacy where template's SQL on `dataset`, e.g. `customer.region = 'EU'`."""

        def replace(match: re.Match[str]) -> str:
            return self._reference(dataset, match.group(1))

        sql = _JINJA.sub(replace, where)
        try:
            sqlglot.parse_one(sql, read=self.dialect)
        except SqlglotError as error:
            raise _Skip(f"its filter `{where}` doesn't parse: {error}") from None
        return sql

    def _reference(self, dataset: _Dataset, jinja: str) -> str:
        """
        A Jinja reference of a filter on `dataset`, e.g. `Dimension('listing__country')` is
        `listing.country`, and `TimeDimension('metric_time', 'month')` is `DATE_TRUNC('MONTH',
        ds)`.
        """
        reference = _parse_reference(jinja, "its filter's", f"{{{{ {jinja} }}}}")
        if reference.kind == "Metric":
            raise _Skip("filters on metrics aren't converted")
        expr = self._resolve(dataset, reference.path, reference.kind == "Entity")
        return self._apply_grain(expr, reference)

    def _apply_grain(self, expr: str, reference: _Reference) -> str:
        """Returns `expr`, the SQL of `reference`'s element, at its grain or date part, if any."""
        if reference.date_part is None and reference.grain is None:
            return expr
        return self._render(_apply_grain_to(_placeholder("value"), reference), value=expr)

    def _resolve(self, dataset: _Dataset, path: list[str], is_entity: bool) -> str:
        """
        A legacy element on `dataset`, by its entities and name, e.g. `['listing', 'country']`,
        as SQL relative to the dataset, e.g. `listing.country`.
        """
        model = dataset.model
        *links, element = path
        if not links:
            if element == METRIC_TIME and not is_entity:
                return self._time(dataset)
            if is_entity:
                return self._text(_entity(model, element))
            raise _Skip(f"its filter's `{element}` names no entity")
        if is_entity:
            raise _Skip("filters by an entity of another semantic model aren't converted")
        # The semantic model's own dimension, e.g. `booking__is_instant` on bookings.
        if links == [_primary_entity(model)]:
            dimension = _find(model.get("dimensions"), element)
            if dimension is not None:
                return self._text(dimension)
        name = _SEPARATOR.join(path)
        if links[0] not in dataset.relationships:
            raise _Skip(f"its filter's `{name}` isn't reachable from its measure")
        # Each step must be an attribute of the entity before it, e.g. `listing.user.home_state`.
        entity = links[0]
        for step in [*links[1:], element]:
            converted = self.entities.get(entity) or {}
            if step not in {attribute["name"] for attribute in converted.get("attributes", [])}:
                raise _Skip(f"its filter's `{name}` isn't a dimension")
            entity = step
        return ".".join([self._relationship(model, links[0]), *links[1:], element])

    # Saved queries.

    def _convert_saved_query(self, query: dict[str, Any], roles: set[str]) -> str:
        """
        Returns `query`, a saved query, as a query of the constellation, whose `roles` it may
        read, e.g. `SELECT customer.region AS customer__region, AGG(revenue) AS revenue FROM
        legacy.metrics GROUP BY ALL`.
        """
        params = query.get("query_params") or {}
        # Legacy queries `metric_time` without a grain at its metrics' coarsest default grain.
        metric_time_grain = max(
            (self._get_metric_default_grain(name) for name in params.get("metrics") or []),
            key=_GRANULARITIES.index,
            default="day",
        )
        # Legacy's column name -> the SQL of the column.
        columns: dict[str, exp.Expr] = {}
        # The first `metric_time` column with a grain, and that grain.
        metric_time: tuple[str, str] | None = None
        for spec in params.get("group_by") or []:
            reference = self._add_default_grain(
                _parse_reference(str(spec), "its group by's", str(spec)), metric_time_grain
            )
            if reference.kind == "Metric":
                raise _Skip(f"its group by `{spec}` is a metric")
            columns[reference.get_column_name()] = self._resolve_query_reference(reference, roles)
            if metric_time is None and reference.path == [METRIC_TIME] and reference.grain:
                metric_time = (reference.get_column_name(), reference.grain)
        group_by = bool(columns)
        for name in params.get("metrics") or []:
            converted = self._metric(name)
            if converted is None:
                raise _Skip(f"its metric '{name}' isn't converted")
            columns[name] = exp.Anonymous(this="AGG", expressions=[exp.column(converted)])
        if not columns:
            raise _Skip("it selects nothing")
        select = exp.select(
            *(
                expr
                if isinstance(expr, exp.Column) and expr.name == name
                else exp.alias_(expr, name)
                for name, expr in columns.items()
            )
        ).from_(exp.table_(CONSTELLATION, db=NAMESPACE))
        conditions = [
            self._convert_query_filter(where, roles) for where in _filters(params.get("where"))
        ]
        if conditions:
            select = select.where(exp.and_(*conditions))
        if group_by:
            select.set("group", exp.Group(all=True))
        order = []
        for spec in params.get("order_by") or []:
            reference = self._add_default_grain(
                _parse_reference(str(spec), "its order by's", str(spec)), metric_time_grain
            )
            name = reference.path[0] if reference.kind == "Metric" else reference.get_column_name()
            if name not in columns:
                raise _Skip(f"its order by `{spec}` isn't one of its columns")
            order.append(exp.Ordered(this=exp.column(name), desc=reference.descending))
        # Legacy lists every period of a cumulative metric's spine, but a metric's PER fill
        # changes its values, not the query's rows: the query's own fill adds them.
        metrics = params.get("metrics") or []
        if metric_time is not None and any(
            self._reads_cumulative_metric(m, set()) for m in metrics
        ):
            fill = self._fill_from_spine(*metric_time)
            if fill is not None:
                order = [fill, *(o for o in order if o.this != fill.this)]
        if order:
            select = select.order_by(*order)
        if params.get("limit") is not None:
            select = select.limit(int(params["limit"]))
        return self._format_sql(self._checked(select.sql(dialect=self.dialect)))

    def _add_default_grain(self, reference: _Reference, metric_time_grain: str) -> _Reference:
        """
        Returns `reference` at its time dimension's default grain if it names neither a grain nor
        a date part, as legacy MetricFlow queries it, e.g. `TimeDimension('metric_time')` at
        `metric_time_grain`.
        """
        if reference.grain is not None or reference.date_part is not None:
            return reference
        if reference.kind not in ("Dimension", "TimeDimension"):
            return reference
        if reference.path == [METRIC_TIME]:
            return replace(reference, grain=metric_time_grain)
        if len(reference.path) < 2:
            return reference
        *_, entity, element = reference.path
        # Legacy prefixes a dimension with its semantic model's primary entity.
        for model in self.models.values():
            if _primary_entity(model) != entity:
                continue
            dimension = _find(model.get("dimensions"), element)
            if dimension is not None and dimension.get("type") == "time":
                grain = str(
                    (dimension.get("type_params") or {}).get("time_granularity") or "day"
                ).lower()
                if grain in _GRANULARITIES:
                    return replace(reference, grain=grain)
                return reference
        return reference

    def _reads_cumulative_metric(self, name: str, seen: set[str]) -> bool:
        """Returns whether the metric `name` is cumulative, or reads one through its inputs."""
        metric = self.metrics.get(name)
        if metric is None or name in seen:
            return False
        seen.add(name)
        if metric.get("type") == "cumulative":
            return True
        params = metric.get("type_params") or {}
        inputs = [
            params.get("numerator"),
            params.get("denominator"),
            *(params.get("metrics") or []),
        ]
        return any(
            self._reads_cumulative_metric(metric_input["name"], seen)
            for metric_input in inputs
            if metric_input
        )

    def _fill_from_spine(self, column: str, grain: str) -> exp.Ordered | None:
        """
        Returns an order by `column`, `metric_time` at `grain`, that fills it with every period of
        the time spine, e.g. `metric_time__month WITH FILL FROM (SELECT DISTINCT
        DATE_TRUNC('MONTH', date_day) FROM legacy.time_spine__day)`, or None without a spine.
        """
        # Only the fragment's spines, as it's already built: the coarsest one as fine as `grain`.
        spines = [
            g
            for g in self.spine_datasets
            if _unit(g) in _GRANULARITIES
            and _GRANULARITIES.index(_unit(g)) <= _GRANULARITIES.index(grain)
        ]
        if not spines:
            return None
        spine_grain = max(spines, key=lambda g: _GRANULARITIES.index(_unit(g)))
        spine = self.spine_datasets[spine_grain]
        values = (
            exp.select(
                exp.TimestampTrunc(
                    this=exp.column(spine["primary_key"][0]), unit=exp.var(grain.upper())
                )
            )
            .distinct()
            .from_(exp.to_table(spine["name"], dialect=self.dialect))
        )
        return exp.Ordered(
            this=exp.column(column), with_fill=exp.WithFill(from_=exp.Subquery(this=values))
        )

    def _get_metric_default_grain(self, name: str) -> str:
        """
        Returns the grain legacy MetricFlow queries the metric `name`'s `metric_time` at by default:
        its `time_granularity`, else day or the coarsest grain of its aggregation time dimensions,
        whichever is coarser.
        """
        metric = self.metrics.get(name) or {}
        if metric.get("time_granularity"):
            grain = str(metric["time_granularity"]).lower()
            if grain not in _GRANULARITIES:
                raise _Skip(f"its metric '{name}''s custom granularity `{grain}` isn't converted")
            return grain
        return max(("day", *self._find_agg_time_grains(metric, set())), key=_GRANULARITIES.index)

    def _find_agg_time_grains(self, metric: dict[str, Any], seen: set[str]) -> set[str]:
        """Returns the grains of the aggregation time dimensions `metric` reads, through its inputs."""
        if not metric or metric.get("name") in seen:
            return set()
        seen.add(str(metric.get("name")))
        params = metric.get("type_params") or {}
        cumulative = params.get("cumulative_type_params") or {}
        inputs = [
            params.get("numerator"),
            params.get("denominator"),
            cumulative.get("metric"),
            *(params.get("metrics") or []),
        ]
        grains: set[str] = set()
        for metric_input in inputs:
            if metric_input:
                inner = self.metrics.get(metric_input["name"]) or {}
                grains |= self._find_agg_time_grains(inner, seen)
        measure = params.get("measure")
        aggregation: _Aggregation | None = None
        if measure is not None:
            aggregation = self.aggregations.get(measure["name"])
        elif metric.get("type") == "simple":
            try:
                aggregation = self._metric_aggregation(metric)
            except _Skip:
                aggregation = None
        model = self.models.get(aggregation.model) if aggregation is not None else None
        if aggregation is not None and model is not None and aggregation.agg_time_dimension:
            dimension = _find(model.get("dimensions"), aggregation.agg_time_dimension) or {}
            grain = str(
                (dimension.get("type_params") or {}).get("time_granularity") or "day"
            ).lower()
            if grain in _GRANULARITIES:
                grains.add(grain)
        return grains

    def _convert_query_filter(self, where: str, roles: set[str]) -> exp.Expr:
        """
        Returns a saved query's where template as SQL on the constellation, e.g. `customer.region =
        'EU'`.
        """
        # Placeholder's name -> the SQL of the reference it stands in for.
        references: dict[str, exp.Expr] = {}

        def replace(match: re.Match[str]) -> str:
            reference = _parse_reference(match.group(1), "its filter's", match.group(0))
            if reference.kind == "Metric":
                raise _Skip("filters on metrics aren't converted")
            name = _PLACEHOLDER.format(len(references))
            references[name] = self._resolve_query_reference(reference, roles)
            return name

        sql = _JINJA.sub(replace, where)
        try:
            condition = sqlglot.parse_one(sql, read=self.dialect)
        except SqlglotError as error:
            raise _Skip(f"its filter `{where}` doesn't parse: {error}") from None

        def fill(node: exp.Expr) -> exp.Expr:
            if isinstance(node, exp.Column) and not node.table and node.name in references:
                return references[node.name].copy()
            return node

        return condition.transform(fill)

    def _resolve_query_reference(self, reference: _Reference, roles: set[str]) -> exp.Expr:
        """
        Returns a saved query's reference as SQL on the constellation, whose `roles` it may read,
        e.g. `Dimension('customer__region')` is `customer.region`, `Entity('customer')` is
        `customer.id`, and `TimeDimension('metric_time', 'day')` is `DATE_TRUNC('DAY',
        metric_time)`.
        """
        *links, element = reference.path
        name = _SEPARATOR.join(reference.path)
        # A converted entity's reference is a struct of its key: legacy's column is the key.
        key = [_ID] if reference.kind == "Entity" and element in self.entities else []
        if not links:
            is_role = element == METRIC_TIME or reference.kind == "Entity"
            if not is_role or element not in roles:
                raise _Skip(f"its `{name}` isn't a role of the constellation")
            return _apply_grain_to(_build_column([element, *key]), reference)
        # A dimension of a semantic model without its primary entity's key is a role of its own,
        # even if no semantic model makes that entity a role, e.g. one with only `primary_entity`.
        if len(links) == 1 and element in roles and reference.kind != "Entity":
            for model in self.models.values():
                if _primary_entity(model) == links[0] and element in self.dimension_roles.get(
                    model["name"], {}
                ):
                    return _apply_grain_to(_build_column([element]), reference)
        if links[0] not in roles:
            raise _Skip(f"its `{name}` isn't reachable from the constellation")
        # Each step must be an attribute of the entity before it, e.g. `listing.user.home_state`.
        entity = links[0]
        for step in [*links[1:], element]:
            converted = self.entities.get(entity) or {}
            if step not in {attribute["name"] for attribute in converted.get("attributes", [])}:
                raise _Skip(f"its `{name}` isn't a dimension")
            entity = step
        return _apply_grain_to(_build_column([*reference.path, *key]), reference)

    # SQL.

    def _text(self, element: dict[str, Any]) -> str:
        """An element's SQL, as it's written, which defaults to the column of its name."""
        expr = element.get("expr")
        return cast(str, element["name"]) if expr is None else self._checked(str(expr).strip())

    def _expr(self, element: dict[str, Any]) -> exp.Expr:
        return self._parse(self._text(element))

    def _checked(self, sql: str) -> str:
        """`sql`, which must parse."""
        self._parse(sql)
        return sql

    def _parse(self, sql: str) -> exp.Expr:
        try:
            return sqlglot.parse_one(sql, read=self.dialect)
        except SqlglotError as error:
            # Its first line: the rest highlights the error with terminal escapes.
            raise _Skip(f"`{sql}` doesn't parse: {str(error).splitlines()[0]}") from None

    def _render(self, node: exp.Expr, **values: str) -> str:
        """`node`'s SQL, with each placeholder replaced by its SQL, which sqlglot can't write."""
        sql = node.sql(dialect=self.dialect)
        for key, value in values.items():
            sql = _substitute(sql, _PLACEHOLDER.format(key), value)
        return sql

    def _replace_names(self, sql: str, replace: Callable[[str], str | None]) -> str:
        """
        `sql` with each unqualified name that isn't a function's replaced by `replace`'s SQL for
        it, unless that's None, keeping the rest as it's written: e.g. `amount` but not `o.amount`
        or `f(...)`.
        """
        tokens = Dialect.get_or_raise(self.dialect).tokenize(sql)
        pieces, last = [], 0
        for index, token in enumerate(tokens):
            if token.token_type not in (TokenType.VAR, TokenType.IDENTIFIER):
                continue
            before = tokens[index - 1].token_type if index else None
            after = tokens[index + 1].token_type if index + 1 < len(tokens) else None
            if before == TokenType.DOT or after in (TokenType.DOT, TokenType.L_PAREN):
                continue
            replacement = replace(token.text)
            if replacement is not None:
                pieces += [sql[last : token.start], replacement]
                last = token.end + 1
        return "".join([*pieces, sql[last:]])

    def _qualified(self, element: dict[str, Any], dataset: str) -> str:
        """An element's SQL with its columns qualified by `dataset`, as an attribute reads them."""
        sql = self._text(element)
        columns = {
            column.name for column in self._parse(sql).find_all(exp.Column) if not column.table
        }
        tokens = Dialect.get_or_raise(self.dialect).tokenize(sql)
        quoted = {token.text: sql[token.start : token.end + 1] for token in tokens}
        return self._replace_names(
            sql, lambda name: f"{dataset}.{quoted[name]}" if name in columns else None
        )

    def _parenthesized(self, sql: str) -> str:
        """`sql`, in parentheses unless it's a function call or a column, e.g. `AGG(revenue)`."""
        if type(self._parse(sql)) in (exp.Agg, exp.Anonymous, exp.Column, exp.Coalesce, exp.Paren):
            return sql
        return f"({sql})"

    def _time(self, dataset: _Dataset) -> str:
        """`dataset`'s `metric_time`: its aggregation time, at its shift, e.g. `ds + INTERVAL '14' DAY`."""
        if dataset.agg_time_dimension is None:
            raise _Skip(f"semantic model '{dataset.model['name']}' has no aggregation time")
        time = self._text(_dimension(dataset.model, dataset.agg_time_dimension))
        if dataset.shift is None:
            return time
        return f"{self._parenthesized(time)} + {dataset.shift}"

    def _spine_key(self, dataset: _Dataset) -> str | None:
        """The key of `dataset`'s relationship to its grain's time spine, e.g. `metric_time.ds`."""
        time = self._time(dataset)
        grain = self._grain(dataset)
        spine = self.spines.get(grain)
        if spine is None:
            return None
        name = self._relationship(dataset.model, METRIC_TIME)
        if name not in dataset.relationships:
            dataset.relationships[name] = {
                "name": name,
                "target": self._spine_dataset(grain, spine),
                "key": [{"name": spine.column, "expr": time}],
                # Legacy MetricFlow assumes the time spine has every period.
                "always_matches": True,
            }
        return f"{name}.{spine.column}"

    def _spine_dataset(self, grain: str, spine: _Spine) -> str:
        """The name of the dataset of the time spine of `grain`, e.g. `time_spine__day`, defining it."""
        name = f"{_TIME_SPINE}{_SEPARATOR}{grain}"
        self.spine_datasets.setdefault(
            grain,
            {
                "name": _namespaced(name),
                "source": {"location": spine.location, "columns": [{"name": spine.column}]},
                "primary_key": [spine.column],
            },
        )
        return name

    @staticmethod
    def _grain(dataset: _Dataset) -> str:
        assert dataset.agg_time_dimension is not None
        dimension = _dimension(dataset.model, dataset.agg_time_dimension)
        return str((dimension.get("type_params") or {}).get("time_granularity") or "day")

    def _truncate(self, sql: str, grain: str) -> str:
        truncated = exp.TimestampTrunc(this=_placeholder("value"), unit=exp.var(grain.upper()))
        return self._render(truncated, value=sql)

    def _interval(self, count: int, unit: str) -> str:
        interval = exp.Interval(this=exp.Literal.string(str(count)), unit=exp.var(unit.upper()))
        return self._render(interval)

    def _warn(self, path: str, message: str) -> None:
        self.warnings.append(ConversionWarning(path, message))


@dataclass(frozen=True)
class _Spine:
    """A time spine: a table with a row for each period of its grain, in `column`."""

    location: str
    column: str


def _time_spines(manifest: dict[str, Any]) -> dict[str, _Spine]:
    """The project's time spines by grain, its `time_spines`, else its legacy configurations."""
    configuration = manifest.get("project_configuration") or {}
    spines: dict[str, _Spine] = {}
    for spine in configuration.get("time_spines") or []:
        relation = spine.get("node_relation") or {}
        column = spine.get("primary_column") or {}
        grain = column.get("time_granularity")
        if grain and column.get("name") and relation.get("alias"):
            spines.setdefault(_unit(grain), _Spine(_location(relation), column["name"]))
    for legacy_spine in configuration.get("time_spine_table_configurations") or []:
        grain = legacy_spine.get("grain")
        if grain and legacy_spine.get("location") and legacy_spine.get("column_name"):
            spines.setdefault(
                _unit(grain), _Spine(legacy_spine["location"], legacy_spine["column_name"])
            )
    return spines


def _location(relation: dict[str, Any]) -> str:
    return cast(
        str,
        relation.get("relation_name")
        or ".".join(
            part
            for part in (relation.get("database"), relation.get("schema_name"), relation["alias"])
            if part
        ),
    )


def _namespaced(name: str) -> str:
    return f"{NAMESPACE}.{name}"


def _substitute(sql: str, placeholder: str, value: str) -> str:
    """`sql` with `placeholder` replaced by `value`, verbatim, which `re.sub` would read escapes in."""
    return re.sub(rf"\b{placeholder}\b", lambda _: value, sql)


def _placeholder(name: str) -> exp.Column:
    return exp.column(_PLACEHOLDER.format(name))


def _build_column(path: list[str]) -> exp.Expr:
    """
    A column of a role, or a field of it, by its path, e.g. `['listing', 'user', 'home_state']`
    is `listing.user.home_state`, as the main dialect parses it.
    """
    # sqlglot reads a dotted name's last four parts at most as catalog, db, table and column, and
    # any after them as fields.
    head, fields = path[:4], path[4:]
    *qualifiers, name = head
    table, db, catalog = [*reversed(qualifiers), None, None, None][:3]
    return exp.column(name, table=table, db=db, catalog=catalog, fields=fields or None)


def _apply_grain_to(node: exp.Expr, reference: _Reference) -> exp.Expr:
    """Returns `node`, the SQL of `reference`'s element, at its grain or date part, if any."""
    if reference.date_part is not None:
        part = _DATE_PARTS.get(reference.date_part, reference.date_part.upper())
        return exp.Extract(this=exp.var(part), expression=node)
    if reference.grain is not None:
        return exp.TimestampTrunc(this=node, unit=exp.var(reference.grain.upper()))
    return node


def _constant(node: ast.expr, owner: str = "its filter's") -> str:
    if type(node) is not ast.Constant or type(node.value) is not str:
        raise _Skip(f"{owner} reference arguments must be strings")
    return node.value


def _parse_reference(jinja: str, owner: str, text: str) -> _Reference:
    """
    Parses a legacy reference, e.g. `Dimension('listing__country').grain('month')`. A warning
    names its `owner`, e.g. "its filter's", and shows it as `text`, e.g. `{{ ... }}`.
    """
    try:
        call = ast.parse(jinja.strip(), mode="eval").body
    except SyntaxError:
        raise _Skip(f"{owner} `{text}` isn't a reference") from None
    grain: str | None = None
    date_part: str | None = None
    descending = False
    # Methods, e.g. `.grain('month')`, outermost first.
    while (
        type(call) is ast.Call
        and type(call.func) is ast.Attribute
        and call.func.attr in ("grain", "date_part", "descending")
    ):
        if call.func.attr == "grain":
            grain = _constant(call.args[0], owner)
        elif call.func.attr == "date_part":
            date_part = _constant(call.args[0], owner)
        else:
            argument = call.args[0] if call.args else None
            descending = (
                argument is None or type(argument) is not ast.Constant or argument.value is True
            )
        call = call.func.value
    if type(call) is not ast.Call or type(call.func) is not ast.Name or not call.args:
        raise _Skip(f"{owner} `{text}` isn't a reference")
    kind = call.func.id
    if kind not in ("Dimension", "TimeDimension", "Entity", "Metric"):
        raise _Skip(f"{owner} `{kind}` isn't a reference")
    name = _constant(call.args[0], owner)
    keywords = {keyword.arg: keyword.value for keyword in call.keywords}
    if kind == "TimeDimension" and len(call.args) > 1:
        grain = _constant(call.args[1], owner)
    if "time_granularity_name" in keywords:
        grain = _constant(keywords["time_granularity_name"], owner)
    if "date_part_name" in keywords:
        date_part = _constant(keywords["date_part_name"], owner)
    if kind == "Metric":
        return _Reference(kind, [name], descending=descending)
    path: list[str] = []
    if "entity_path" in keywords:
        entity_path = keywords["entity_path"]
        if type(entity_path) is not ast.List:
            raise _Skip(f"{owner} `{text}` has an invalid entity path")
        path = [_constant(element, owner) for element in entity_path.elts]
    path += name.split(_SEPARATOR)
    if grain is None and len(path) > 1 and path[-1] in _GRANULARITIES:
        grain = path.pop()
    if grain is not None:
        grain = grain.lower()
        if grain not in _GRANULARITIES:
            raise _Skip(f"{owner} custom granularity `{grain}` isn't converted")
    return _Reference(kind, path, grain, date_part.lower() if date_part else None, descending)


def _filters(where: dict[str, Any] | None) -> list[str]:
    """A where filter intersection's templates."""
    if not where:
        return []
    return [w["where_sql_template"] for w in where.get("where_filters") or []]


def _meta(element: dict[str, Any]) -> dict[str, Any]:
    return dict((element.get("config") or {}).get("meta") or {})


def _default_time(model: dict[str, Any]) -> str | None:
    return cast(str | None, (model.get("defaults") or {}).get("agg_time_dimension"))


def _primary_entity(model: dict[str, Any]) -> str | None:
    for entity in model.get("entities") or []:
        if entity["type"] == "primary":
            return str(entity["name"])
    return cast(str | None, model.get("primary_entity"))


def _aggregation_params(metric: dict[str, Any]) -> dict[str, Any]:
    return dict((metric.get("type_params") or {}).get("metric_aggregation_params") or {})


def _find(elements: list[dict[str, Any]] | None, name: str) -> dict[str, Any] | None:
    return next((element for element in elements or [] if element["name"] == name), None)


def _dimension(model: dict[str, Any], name: str) -> dict[str, Any]:
    dimension = _find(model.get("dimensions"), name)
    if dimension is None:
        raise _Skip(f"semantic model '{model['name']}' has no dimension '{name}'")
    return dimension


def _entity(model: dict[str, Any], name: str) -> dict[str, Any]:
    entity = _find(model.get("entities"), name)
    if entity is None:
        raise _Skip(f"semantic model '{model['name']}' has no entity '{name}'")
    return entity


def main(argv: list[str] | None = None) -> None:
    """Converts a `semantic_manifest.json` file into a fragment file, printing each warning."""
    parser = argparse.ArgumentParser(
        prog="metricflow-serve convert-legacy", description=main.__doc__
    )
    parser.add_argument("manifest", type=Path, help="The legacy semantic manifest to read.")
    parser.add_argument("fragment", type=Path, help="Where to write the fragment.")
    parser.add_argument("--bundle", required=True, help="The bundle's name, e.g. the project's.")
    parser.add_argument("--dialect", required=True, help="The warehouse's, e.g. snowflake.")
    args = parser.parse_args(argv)
    try:
        manifest = json.loads(args.manifest.read_text())
    except (OSError, ValueError) as error:
        sys.exit(f"Can't read the semantic manifest `{args.manifest}`: {error}")
    conversion = convert(manifest, args.bundle, args.dialect)
    args.fragment.parent.mkdir(parents=True, exist_ok=True)
    args.fragment.write_text(json.dumps(conversion.fragment, indent=2) + "\n")
    for warning in conversion.warnings:
        # One line each, as a message may quote SQL over several.
        print(" ".join(str(warning).split()))


if __name__ == "__main__":
    main()
