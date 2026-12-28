from __future__ import annotations

import enum
import functools
import inspect
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import get_args

from sqlglot import Schema, TokenType, parse, parse_one, tokenize
from sqlglot import expressions as exp
from sqlglot.dialects.bigquery import BigQuery
from sqlglot.dialects.dialect import (
    DATETIME_DELTA,
    Dialect,
    DialectType,
    NormalizationStrategy,
)
from sqlglot.dialects.trino import Trino
from sqlglot.errors import ParseError, SqlglotError
from sqlglot.helper import find_new_name
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.optimizer import OptimizerFn
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.qualify_columns import (
    qualify_columns,
    quote_identifiers,
    validate_qualify_columns,
)
from sqlglot.optimizer.scope import Scope, traverse_scope

from metricflow_sql.compiler.catalog.cluster import Cluster
from metricflow_sql.compiler.catalog.metadata import INFORMATION_SCHEMA, MetadataCatalog
from metricflow_sql.compiler.catalog.passthrough import WarehouseDefaults
from metricflow_sql.compiler.catalog.protocols import ColumnLike
from metricflow_sql.compiler.catalog.semantic import SemanticCatalog
from metricflow_sql.compiler.guard import Denied, Guard
from metricflow_sql.compiler.rules.constellation_permissions import apply_constellation_permissions
from metricflow_sql.compiler.rules.dialect_rewrites import rewrite_for_dialect, use_standard_nulls
from metricflow_sql.compiler.rules.expand_constellations import ExpandConstellationsRule
from metricflow_sql.compiler.rules.expand_datasets import ExpandDatasetsRule
from metricflow_sql.compiler.rules.expand_fill import expand_fills
from metricflow_sql.compiler.rules.expand_metadata import ENGINE, ExpandMetadataRule
from metricflow_sql.compiler.rules.expand_per import expand_per
from metricflow_sql.compiler.rules.expand_structs import expand_structs
from metricflow_sql.compiler.rules.isolate_fragments import isolate_fragments
from metricflow_sql.compiler.rules.nest_dependent_projections import nest_dependent_projections
from metricflow_sql.compiler.rules.nest_grouped_subqueries import nest_grouped_subqueries
from metricflow_sql.compiler.rules.nest_joined_sources import nest_joined_sources
from metricflow_sql.compiler.rules.nest_windows import nest_windows
from metricflow_sql.compiler.rules.passthrough_tables import name_passthrough_tables
from metricflow_sql.compiler.rules.validate import post_validate, pre_validate
from metricflow_sql.compiler.session import SessionStatement
from metricflow_sql.compiler.table_arguments import bind_table_arguments
from metricflow_sql.utils.normalize import normalizing_dialect
from metricflow_sql.utils.sql import remove_redundant_parens


def qualify_tables(
    expression: exp.Expr,
    dialect: DialectType = None,
    db: str | None = None,
    catalog: str | None = None,
    schema: dict[str, object] | Schema | None = None,
) -> exp.Expr:
    return qualify(
        expression,
        dialect=dialect,
        db=db,
        catalog=catalog,
        schema=schema,
        qualify_columns=False,
        quote_identifiers=True,
        validate_qualify_columns=False,
        isolate_tables=False,
    )


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Plan:
    out_sql: str

    # The query's projection names, when `out_sql` names them by position: `_0`, `_1`, ...
    projection_names: tuple[str, ...] | None = None

    # The engine that runs `out_sql`, e.g. the metadata engine for information_schema queries;
    # None for the warehouse
    engine: str | None = None

    # Whether the SQL was `EXPLAIN <query>`, whose result is `out_sql` itself rather than its rows
    explain: bool = False

    # The physical tables `out_sql` reads, by their parts as written, e.g. `("shop", "main","orders")`.
    # None unless compiled `with_tables`
    tables: tuple[tuple[str, ...], ...] | None = None

    # The session properties a protocol's statement sets, as (name, value) pairs; None for a plan
    # that runs SQL. A plan that sets them carries no SQL.
    session_properties: tuple[tuple[str, str], ...] | None = None

    # The kind of statement that sets `session_properties`, for the client to answer with, e.g. so a
    # client that only applies a session change when it recognizes the kind can; None otherwise.
    update_type: str | None = None


# Names are quoted once normalized, so they compare exactly with the registry's.
ANALYZER_RULES: Sequence[OptimizerFn] = (
    qualify_tables,
    qualify_columns,
    validate_qualify_columns,
    quote_identifiers,
)

PLANNER_RULES: Sequence[OptimizerFn] = (
    remove_redundant_parens,
    pre_validate,
    nest_joined_sources,
    apply_constellation_permissions,
    isolate_fragments,
    name_passthrough_tables,
    ExpandMetadataRule(),
    ExpandConstellationsRule(),
    ExpandDatasetsRule(),
    expand_structs,
    expand_per,
    expand_fills,
    nest_grouped_subqueries,
    nest_windows,
    nest_dependent_projections,
    post_validate,
)

# Rules that run on the finished plan, once it's typed, e.g. to read its types. A plan for another
# engine isn't typed, so a rule that reads types finds none there and should leave it.
OPTIMIZER_RULES: Sequence[OptimizerFn] = (rewrite_for_dialect, use_standard_nulls)


# The rules that expand a query ExpandDatasetsRule writes over semantic tables, e.g. an entity's
# rows reading its sources, as the planner expanded the query it's in.
EXPAND_RULES: Sequence[OptimizerFn] = (
    apply_constellation_permissions,
    isolate_fragments,
    ExpandConstellationsRule(),
    ExpandDatasetsRule(),
)

# Expanding such a query can write more, e.g. through a constellation whose facts' datasets have
# relationships to constellations, up to this deep.
MAX_EXPAND_DEPTH = 8


class Compiler:
    def __init__(
        self,
        cluster: Cluster | None = None,
        rewrite_rules: Sequence[OptimizerFn] = (),
        analyzer_rules: Sequence[OptimizerFn] = ANALYZER_RULES,
        planner_rules: Sequence[OptimizerFn] = PLANNER_RULES,
        optimizer_rules: Sequence[OptimizerFn] = OPTIMIZER_RULES,
        catalog: str | None = None,
        db: str | None = None,
        input_dialect: DialectType = None,
        output_dialect: DialectType = None,
        engine_dialects: Mapping[str, str] | None = None,
        normalization_strategy: NormalizationStrategy | None = None,
    ) -> None:
        """A statement compiles in four phases of rules: `rewrite_rules`, then `analyzer_rules`,
        then `planner_rules`, then, once the plan is typed, `optimizer_rules`. Each rule takes the
        arguments it names, e.g. `dialect` or `db`.

        `optimizer_rules` are passed `dialect` (the query's) and `output_dialect` (the dialect the
        plan is written in, its engine's if it names one).

        `rewrite_rules` rewrite each parsed statement before it's checked as a query, e.g. Trino's
        `SHOW TABLES` into its `information_schema` query, as Trino's own statement rewrite does.
        They're passed `dialect` (the one the SQL was parsed with), and `catalog` and `db` (the
        compile's defaults, as identifier SQL), and return the statement or its replacement.

        `engine_dialects` is the SQL dialect of each engine a plan can name, e.g.
        `{"metadata": <its dialect>}`; the warehouse's is `output_dialect`.

        `normalization_strategy` matches names in queries to the registry's model names.
        Queries against registered metadata tables use case-insensitive names, including aliases."""
        self.cluster = cluster or Cluster()
        self.rewrite_rules = rewrite_rules
        self.analyzer_rules = analyzer_rules
        self.planner_rules = planner_rules
        self.optimizer_rules = optimizer_rules
        self.catalog = catalog
        self.db = db
        self.input_dialect = input_dialect
        self.output_dialect = output_dialect
        self.engine_dialects: dict[str, str] = dict(engine_dialects) if engine_dialects else {}
        self.normalization_strategy = normalization_strategy

    def compile(
        self,
        sql: str,
        *,
        read_only: bool = False,
        input_dialect: DialectType = None,
        output_dialect: DialectType = None,
        positional_columns: bool = False,
        with_tables: bool = False,
        db: str | None = None,
        catalog: str | None = None,
        time_zone: str | None = None,
        guard: Guard | None = None,
        warehouse: WarehouseDefaults | None = None,
        system_functions: Mapping[type[exp.Func], exp.Expr] | None = None,
        session_statement: SessionStatement | None = None,
        prepared_statements: Mapping[str, str] | None = None,
    ) -> Plan:
        """Compiles `sql`.

        `guard` restricts what the query can read. Without one, nothing is restricted.

        `warehouse` completes the names of the tables datasets read, so the compiled SQL names
        each table in full. Without it, the warehouse completes them as it runs the SQL.

        `db` names the db unqualified tables are in, as a client gave it, e.g. a Trino session
        schema `Sales`, instead of the compiler's. It's normalized as a name in `sql` is, quoted
        only if it must be, e.g. `my-schema`.

        `catalog` names the catalog unqualified tables are in, instead of the compiler's.
        `time_zone` is the session time zone, made available to rules that declare it.

        With `positional_columns`, a query's result columns are named `_0`, `_1`, ... and
        `Plan.projection_names` holds its own names, which a warehouse may reject, e.g. Looker's
        `accounts.segment` on BigQuery.

        `EXPLAIN <query>` compiles the query, with `Plan.explain` set; EXPLAIN's options, e.g.
        `EXPLAIN ANALYZE`, aren't supported.

        With `with_tables`, `Plan.tables` holds the physical tables the compiled SQL reads, e.g.
        for dbt to order a model after the models that build them.

        `system_functions` replaces each call whose exact sqlglot type is a key with a copy of its
        value. The query's dialect sets the type, e.g. Trino reads `version()` as `CurrentVersion`.

        `session_statement` answers a protocol's statement that changes the client's session and
        runs nothing, offered as it was parsed and with the dialect it was parsed in. When it
        answers, the plan carries no SQL: only the properties the statement set, and the kind of
        statement it was. Without a hook, every statement compiles as written.

        `prepared_statements` is the SQL of each named prepared statement, by name, so Trino's
        `EXECUTE <name> USING ...` binds as `EXECUTE IMMEDIATE <its SQL> USING ...`. Every other
        `EXECUTE` keeps whatever its dialect read it as, e.g. Snowflake's `EXECUTE TASK`.
        """
        input_dialect = self.input_dialect if input_dialect is None else input_dialect
        output_dialect = self.output_dialect if output_dialect is None else output_dialect

        # sqlglot's qualify takes the db as SQL, which it parses and normalizes with the query's
        # dialect and normalization strategy.
        default_db = self.db if db is None else exp.to_identifier(db).sql(dialect=input_dialect)
        default_catalog = (
            self.catalog
            if catalog is None
            else exp.to_identifier(catalog).sql(dialect=input_dialect)
        )
        ignores_case = (
            Dialect.get_or_raise(input_dialect).normalization_strategy
            is NormalizationStrategy.CASE_INSENSITIVE
        )
        if self.normalization_strategy is not None:
            input_dialect = normalizing_dialect(input_dialect, self.normalization_strategy)

        expressions = parse(sql, read=input_dialect)
        for i, statement in enumerate(expressions):
            if isinstance(statement, exp.ExecuteImmediate):
                expressions[i] = _bind_execute_immediate(statement, input_dialect)
            elif (
                bound := _bind_prepared_execute(statement, input_dialect, prepared_statements)
            ) is not None:
                expressions[i] = bound

        explain = False
        match expressions:
            # sqlglot parses EXPLAIN as a command whose argument is the rest of the SQL, unparsed.
            case [exp.Command(this=str(command), expression=exp.Literal(this=str(explained)))] if (
                command.upper() == "EXPLAIN"
            ):
                explain = True
                expressions = parse(explained, read=input_dialect)
                match expressions:
                    case [exp.Query() | exp.Values()]:
                        pass
                    case _:
                        raise ValueError("EXPLAIN supports only one query statement")
        if (
            session_statement is not None
            and not explain
            and len(expressions) == 1
            and (statement := expressions[0]) is not None
        ):
            update = session_statement(statement, Dialect.get_or_raise(input_dialect))
            if update is not None:
                return Plan(
                    out_sql="",
                    session_properties=update.properties,
                    update_type=update.update_type,
                )
        if self.rewrite_rules:
            arguments = {"dialect": input_dialect, "catalog": default_catalog, "db": default_db}
            for i, statement in enumerate(expressions):
                if statement is not None:
                    rewritten: exp.Expr = statement
                    for rule in self.rewrite_rules:
                        rewritten = _apply(rule, rewritten, arguments)
                    expressions[i] = rewritten
        if read_only:
            match expressions:
                case [exp.Query() | exp.Values()]:
                    pass
                case _:
                    raise ValueError("Only one query statement is supported")

        if guard is not None:
            for expression in expressions:
                if expression is not None:
                    _drop_comment_meta(expression)

        out = []
        tables: dict[tuple[str, ...], None] = {}
        engines: set[str | None] = set()
        projection_names: tuple[str, ...] | None = None

        for expression in expressions:
            if not expression:
                continue

            cluster, query_dialect = self._prepare(
                expression,
                input_dialect,
                default_db,
                default_catalog,
                read_only=read_only,
                system_functions=system_functions or {},
                ignores_case=ignores_case,
            )
            if guard is not None:
                guard.check_query(expression)

            planned = self._apply_rules(
                expression,
                cluster,
                query_dialect,
                default_db,
                default_catalog,
                time_zone,
                guard,
                warehouse,
                output_dialect,
            )
            if guard is not None:
                guard.check_plan(planned, cluster)

            engine = planned.meta.get(ENGINE)
            engines.add(engine)
            if len(engines) > 1:
                raise ValueError(
                    "Statements that run on different engines must be compiled separately"
                )

            if positional_columns:
                match planned:
                    case exp.Query():
                        projection_names, planned = _positional(planned)
            if with_tables:
                tables.update(dict.fromkeys(_physical_tables(planned)))

            dialect = self._dialect(engine, output_dialect)
            if isinstance(Dialect.get_or_raise(dialect), BigQuery):
                _rename_anonymous_columns(planned)
            # sqlglot writes some SQL by its operands' types, so type the query in its own
            # dialect, keeping the fields' types. A plan for another engine isn't typed.
            if engine is None:
                # DuckDB's generator rounds a fractional amount, where DuckDB truncates it, so an
                # amount the query computes stays untyped, as a column's or field's doesn't.
                amounts = [
                    delta.expression
                    for delta in planned.find_all(*get_args(DATETIME_DELTA))
                    if delta.expression is not None and delta.expression.type is None
                ]
                annotate_types(planned, dialect=query_dialect, overwrite_types=False)
                for amount in amounts:
                    amount.type = None
            arguments = {"dialect": query_dialect, "output_dialect": dialect}
            for rule in self.optimizer_rules:
                planned = _apply(rule, planned, arguments)
            # The planned tree is discarded, so the generator needn't copy it first.
            out.append(planned.sql(dialect=dialect, pretty=True, identify=True, copy=False))

        if len(out) == 0:
            raise ValueError("Failed to compile SQL")
        return Plan(
            out_sql=";\n".join(out),
            projection_names=projection_names,
            engine=engine,
            explain=explain,
            tables=tuple(tables) if with_tables else None,
        )

    def _apply_rules(
        self,
        expression: exp.Expr,
        cluster: Cluster,
        dialect: DialectType,
        db: str | None,
        catalog: str | None,
        time_zone: str | None,
        guard: Guard | None,
        warehouse: WarehouseDefaults | None,
        output_dialect: DialectType,
    ) -> exp.Expr:
        allows = (
            None if guard is None else functools.partial(self._allows, cluster=cluster, guard=guard)
        )
        cluster = cluster.with_allows(allows)
        arguments: dict[str, object] = {
            "schema": cluster,
            "cluster": cluster,
            "guard": guard,
            "warehouse": warehouse,
            "dialect": dialect,
            "output_dialect": output_dialect,
            "catalog": catalog,
            "db": db,
            "time_zone": time_zone,
        }
        depth = 0

        def expand(query: exp.Query) -> exp.Query:
            nonlocal depth
            if depth >= MAX_EXPAND_DEPTH:
                raise ValueError(
                    "Unsupported query - relationships to constellations nest more than "
                    f"{MAX_EXPAND_DEPTH} deep"
                )
            depth += 1
            try:
                planned: exp.Expr = query
                for rule in EXPAND_RULES:
                    planned = _apply(rule, planned, arguments)
            finally:
                depth -= 1
            assert isinstance(planned, exp.Query)
            return planned

        arguments["expand"] = expand
        for rule in (*self.analyzer_rules, *self.planner_rules):
            expression = _apply(rule, expression, arguments)
            if ENGINE in expression.meta:
                break
        return expression

    def _is_metadata_table(self, table: exp.Table, default_catalog: str) -> bool:
        name = (table.catalog or default_catalog).lower()
        catalog = next(
            (owner for key, owner in self.cluster.catalogs.items() if key.lower() == name), None
        )
        if isinstance(table.this, exp.Identifier) and (
            isinstance(catalog, MetadataCatalog)
            or (isinstance(catalog, SemanticCatalog) and table.db.lower() == INFORMATION_SCHEMA)
        ):
            return catalog.get_table(table) is not None
        return False

    @staticmethod
    def _allows(
        table: exp.Table, name: exp.Identifier, field: ColumnLike, *, cluster: Cluster, guard: Guard
    ) -> bool:
        """
        Whether `SELECT *` includes `field`: the caller can read it, as its expansion asks the
        guard. Another error is left to the query, which reads the field and fails the same way.
        """
        try:
            if (found := cluster.get_dataset(table)) is not None:
                ExpandDatasetsRule.read(*found, name, guard)
            elif (found_constellation := cluster.get_constellation(table)) is not None:
                registry, constellation = found_constellation
                ExpandConstellationsRule.read(registry, constellation, field, cluster, guard)
        except Denied:
            return False
        except (ValueError, SqlglotError):
            return True
        return True

    def _dialect(self, engine: str | None, output_dialect: DialectType) -> DialectType:
        if engine is None:
            return output_dialect
        if engine not in self.engine_dialects:
            raise ValueError(f"No dialect for engine {engine}")
        return self.engine_dialects[engine]

    def _prepare(
        self,
        expression: exp.Expr,
        dialect: DialectType,
        db: str | None,
        catalog: str | None,
        *,
        read_only: bool,
        system_functions: Mapping[type[exp.Func], exp.Expr],
        ignores_case: bool,
    ) -> tuple[Cluster, DialectType]:
        """Prepare the query and choose the case rules for its tables and columns."""
        replaced: list[exp.Func] = []
        datasets: list[exp.Table] = []
        qualified_tables: list[exp.Table] = []
        metadata_strategy = NormalizationStrategy.CASE_INSENSITIVE
        check_metadata = Dialect.get_or_raise(dialect).normalization_strategy != metadata_strategy
        own = {name.lower(): name for name in self.cluster.catalogs} if ignores_case else {}
        for node in expression.walk():
            if isinstance(node, exp.Table) and (name := own.get(node.catalog.lower())):
                node.set("catalog", exp.to_identifier(name))
            match node:
                case exp.Anonymous(parent=exp.Table() as table) if (
                    table.this is node and self._is_dataset(table, dialect, db, catalog)
                ):
                    datasets.append(table)
                case exp.Into() if read_only:
                    raise ValueError("Only one query statement is supported")
                case exp.Func() if type(node) in system_functions:
                    replaced.append(node)
                case exp.Table() if check_metadata and node.db:
                    qualified_tables.append(node)
        # After the walk, not during it: a call's arguments are still to be walked.
        for node in replaced:
            value = system_functions[type(node)].copy()
            value.add_comments(node.comments)
            node.replace(value)
        for dataset in datasets:
            bind_table_arguments(dataset)
        if check_metadata and (qualified_tables or replaced or datasets):
            # Replacing a function can add or remove a table in its arguments.
            tables = expression.find_all(exp.Table) if replaced or datasets else qualified_tables
            default_catalog = exp.parse_identifier(catalog, dialect=dialect).name if catalog else ""
            if any(
                table.db and self._is_metadata_table(table, default_catalog) for table in tables
            ):
                metadata_dialect = normalizing_dialect(dialect, metadata_strategy)
                return Cluster(
                    self.cluster.catalogs,
                    dialect=metadata_dialect,
                    normalization_strategy=metadata_strategy,
                ), metadata_dialect
        return self.cluster, dialect

    def _is_dataset(
        self, table: exp.Table, dialect: DialectType, db: str | None, catalog: str | None
    ) -> bool:
        """Nothing is loaded yet, so a constellation counts too."""
        # Not normalized yet, so normalize as `qualify` will. `normalize_identifiers` changes its
        # argument, so the query's own catalog is copied.
        if table.args.get("catalog"):
            catalog_identifier = table.args["catalog"].copy()
        elif catalog:
            catalog_identifier = exp.parse_identifier(catalog, dialect=dialect)
        else:
            return False
        match self.cluster.get_catalog(
            normalize_identifiers(catalog_identifier, dialect=dialect).name
        ):
            case SemanticCatalog():
                return (table.db or db or "").lower() != INFORMATION_SCHEMA
            case _:
                return False


_INVALID_USING_EXPRESSIONS = (exp.Column, exp.Query, exp.Placeholder, exp.AggFunc, exp.Window)


def _bind_prepared_execute(
    statement: exp.Expr | None, dialect: DialectType, prepared_statements: Mapping[str, str] | None
) -> exp.Expr | None:
    """Binds a named Trino `EXECUTE <name> USING ...` as its prepared statement's `EXECUTE IMMEDIATE`.

    Trino clients such as the Go client send the SQL in a request header and the body only names
    it, so this is the only copy of the statement's SQL the compiler gets. Only Trino's parser
    reads `EXECUTE` as a named statement: T-SQL, Fabric and Teradata read procedure calls as the
    same node, so they are left alone. Returns `None` when `prepared_statements` is `None`, the
    dialect isn't Trino, or the statement isn't an `EXECUTE`.
    """
    if (
        prepared_statements is None
        or not isinstance(statement, exp.Execute)
        or not isinstance(Dialect.get_or_raise(dialect), Trino)
    ):
        return None
    name = statement.name
    sql = prepared_statements.get(name)
    if sql is None:
        raise ValueError(f"Prepared statement not found: {name}")
    return _bind_execute_immediate(
        exp.ExecuteImmediate(this=exp.Literal.string(sql), expressions=statement.expressions),
        dialect,
    )


def _bind_execute_immediate(statement: exp.ExecuteImmediate, dialect: DialectType) -> exp.Expr:
    if not statement.this.is_string:
        raise ParseError("EXECUTE IMMEDIATE requires a plain SQL string")

    source = statement.this.name
    arguments = statement.expressions
    if any(arg.find(*_INVALID_USING_EXPRESSIONS) for arg in arguments):
        raise ParseError("USING requires constant expressions")

    # The AST visits SELECT before WITH. Name each ? in the order the driver supplied its values.
    tokens = tokenize(source, read=dialect)
    markers = [token for token in tokens if token.token_type == TokenType.PLACEHOLDER]
    if len(markers) != len(arguments):
        raise ParseError(f"Expected {len(markers)} parameter values, got {len(arguments)}")

    taken = {token.text for token in tokens}
    template = list(source)
    bindings = {}
    for marker, argument in zip(markers, arguments, strict=True):
        name = find_new_name(taken, f"mf_arg_{marker.start}")
        template[marker.start] = f":{name} "
        bindings[name] = argument

    query = parse_one("".join(template), read=dialect)
    if isinstance(query, exp.Block):
        raise ParseError("EXECUTE IMMEDIATE expects one statement")
    return exp.replace_placeholders(query, **bindings)


_POSITION_KEYS = frozenset(("line", "col", "start", "end"))


def _drop_comment_meta(expression: exp.Expr) -> None:
    """
    A `/* sqlglot.meta key=value */` comment sets node meta, which the rules trust, so a query
    could mark its own tables, e.g. as governed.
    """
    for node in expression.walk():
        if node._meta:  # noqa: SLF001 - `meta` would allocate one for every node
            node._meta = {key: value for key, value in node._meta.items() if key in _POSITION_KEYS}  # noqa: SLF001


def _physical_tables(expression: exp.Expr) -> list[tuple[str, ...]]:
    tables = [
        source
        for scope in traverse_scope(expression)
        for _node, source in scope.selected_sources.values()
        if isinstance(source, exp.Table)
    ]
    return [tuple(part.name for part in table.parts) for table in tables]


def _positional(query: exp.Query) -> tuple[tuple[str, ...], exp.Query]:
    """`query`'s column names, and a query that only renames its columns by position, e.g.
    `SELECT 1 AS "a.b"` -> `SELECT q."a.b" AS _0 FROM (SELECT 1 AS "a.b") AS q`.

    Qualification aliases every column. A repeated alias, which `q` couldn't tell apart, is first
    renamed to one no column has, e.g. `_1` in `SELECT a, b AS a`.
    """
    names = tuple(select.alias for select in query.selects)
    taken = {name.lower() for name in names}
    seen: set[str] = set()
    for index, (select, name) in enumerate(zip(query.selects, names, strict=True)):
        if name.lower() in seen:
            alias = find_new_name(taken, f"_{index}")
            taken.add(alias)
            select.replace(exp.alias_(select.unalias(), alias, copy=False))
        seen.add(name.lower())

    # The planned tree is discarded, so nothing here needs a copy, but the alias each column names.
    renamed = exp.select(
        *(
            exp.column(select.args["alias"], table="q").as_(f"_{index}", copy=False)
            for index, select in enumerate(query.selects)
        )
    ).from_(query.subquery("q", copy=False), copy=False)
    return names, renamed


def _rename_anonymous_columns(expression: exp.Expr) -> None:
    """Renames each column whose name starts with `$`, e.g. Omni's `$omni_pivot_row_num`, to one
    that starts with `_` and that no other name has, e.g. `_omni_pivot_row_num`.

    BigQuery treats such a column name as no name at all, so no query can read the column, e.g.
    `SELECT t.$x FROM (SELECT 1 AS $x) AS t` fails with "Name $x not found inside t". Table, CTE
    and struct field names starting with `$` work, so they're kept, and so are the columns of a
    table or UNNEST, which the query can't rename. A name that something else also declares, e.g.
    `WITH OFFSET AS $i`, is kept too, as its reads couldn't be told apart. With
    `positional_columns`, the result keeps the query's own names, in `Plan.projection_names`.
    """
    if not any(
        identifier.name.startswith("$") for identifier in expression.find_all(exp.Identifier)
    ):
        return
    source_reads = {
        id(column)
        for scope in traverse_scope(expression)
        for column in scope.columns
        # Once qualified, only a read of a projection's alias, e.g. in a UNION's ORDER BY, names
        # no table.
        if column.table and not _is_derived(_source(scope, column.table))
    }
    columns: dict[str, list[exp.Identifier]] = {}
    kept: set[str] = set()
    for identifier in expression.find_all(exp.Identifier):
        if identifier.name.startswith("$"):
            match _role(identifier, source_reads):
                case _Role.COLUMN:
                    columns.setdefault(identifier.name, []).append(identifier)
                case _Role.OTHER:
                    kept.add(identifier.name)
    for name in kept:
        columns.pop(name, None)
    if not columns:
        return
    # BigQuery's column names compare ignoring case, so a new name differs from every other in
    # lowercase. Names are normalized, so one spelling is one column.
    taken = {identifier.name.lower() for identifier in expression.find_all(exp.Identifier)}
    for name, identifiers in columns.items():
        new_name = find_new_name(taken, f"_{name[1:]}".lower())
        taken.add(new_name)
        for identifier in identifiers:
            identifier.set("this", new_name)


class _Role(enum.Enum):
    COLUMN = enum.auto()  # names a query's or derived table's column, or reads one
    NOT_COLUMN = enum.auto()  # names a table, CTE or field, or reads a table's or UNNEST's column
    OTHER = enum.auto()  # declares a name some other way, e.g. a PIVOT's or OFFSET's column


def _role(identifier: exp.Identifier, source_reads: set[int]) -> _Role:
    """`source_reads` holds the ids of the columns that read a table or UNNEST."""
    match identifier.parent:
        case exp.Alias(parent=exp.Select() as select, arg_key="expressions"):
            # `SELECT AS STRUCT` names its struct's fields, which a query reads as columns.
            return _Role.OTHER if select.args.get("kind") else _Role.COLUMN
        case exp.TableAlias() as alias:
            if identifier.arg_key != "columns":
                return _Role.NOT_COLUMN
            return (
                _Role.COLUMN
                if isinstance(alias.parent, exp.Subquery | exp.Values | exp.CTE)
                else _Role.OTHER
            )
        case exp.Column() as column:
            # A qualified column names its table, so a third part, e.g. `t.s.x`, reads a field.
            if (
                identifier.arg_key == "this"
                and not column.args.get("db")
                and id(column) not in source_reads
            ):
                return _Role.COLUMN
            return _Role.NOT_COLUMN
        case exp.Table() | exp.Dot() | exp.ColumnDef(parent=exp.DataType()):
            return _Role.NOT_COLUMN
    return _Role.OTHER


def _source(scope: Scope | None, name: str) -> exp.Expr | Scope | None:
    """The source `name` names in `scope`, or in a scope it's nested in, as a correlated
    subquery reads its outer query's."""
    while scope is not None:
        if name in scope.sources:
            return scope.sources[name]
        scope = scope.parent
    return None


def _is_derived(source: exp.Expr | Scope | None) -> bool:
    """Whether `source` is a subquery, VALUES, CTE or LATERAL subquery, whose columns the query
    names."""
    if not isinstance(source, Scope):
        return False
    expression = source.expression
    if isinstance(expression, exp.Lateral):
        expression = expression.this
    return isinstance(expression, exp.Query | exp.Values)


def _apply(rule: OptimizerFn, expression: exp.Expr, arguments: Mapping[str, object]) -> exp.Expr:
    """`rule`, passed the `arguments` it takes by name."""
    parameters = inspect.getfullargspec(rule).args
    return rule(expression, **{p: arguments[p] for p in parameters if p in arguments})
