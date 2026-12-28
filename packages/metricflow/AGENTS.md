# MetricFlow SQL

`metricflow-sql`, the library, is `src/metricflow_sql`. Its tests are in `tests/`, a `tests` package that
imports its own helpers as `tests.*`. `src/metricflow_sql/testing` is what the suites share, which the wheel
leaves out: helpers, registries, YAML cases, and the pytest plugin each suite loads (`-p
metricflow_sql.testing.plugin`), which adds `--overwrite-fixtures`. It supports Python >=3.12, which CI tests
on 3.12, 3.13 and 3.14.

The compiler tests serve every registry module in a `registries` package (`registries/catalogs.py`), e.g. the
jaffle shop, `registries/jaffle.py`, and run every `compiler_cases` module's cases, e.g. the jaffle shop's,
`cases/compiler/jaffle.yaml`.

## Tests

A suite's cases are YAML files of input and expected output, which `metricflow_sql.testing.yaml_cases`
loads: add a case to one, or add a file and load it. Record what the code produces into them with
`--overwrite-fixtures`, and review the diff.

```
uv sync                               # the venv, the test helpers included
uv run pytest -k foo                  # the suite
uv run pytest --overwrite-fixtures    # record what the code produces into the YAML cases
uv run ruff format && uv run ruff check
(cd ../.. && uv run ty check packages/metricflow)
```

## Rules

### Names

Names of datasets, entities, constellations, fields, and references to them follow three rules:

- **In code, always use AST nodes:** `exp.Table` for tables and `exp.Identifier` for fields. Never pass names as strings, and never split, join or rebuild them from strings.
- **Store them as fully quoted, normalized SQL,** e.g. `"SALES"."Net Orders"` and `"AMOUNT"` on Snowflake. This covers specs and registry columns.
- **Read and write that text in the main dialect and its normalization strategy,** the registry's. Never use sqlglot's default dialect. Fragment text is the one exception: it's parsed in its own fragment's dialect, then normalized with the main strategy.

### Dialect-specific SQL

Fix dialect bugs in sqlglot, not here: if a warehouse rejects the SQL sqlglot generates, or reads it differently, fix sqlglot's generator for that dialect. Rewrites here, in `compiler/rules/dialect_rewrites.py`, are the exception: SQL that is correct but slow in one warehouse, e.g. BigQuery's `IS NOT DISTINCT FROM` in a join, which it doesn't hash; or a difference too nuanced to be worth the complexity in sqlglot, e.g. ClickHouse's NULLs in outer joins.

### Comments

Comments say why, never what: never restate the code.
