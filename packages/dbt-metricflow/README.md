# dbt-metricflow-sql

A dbt-core plugin that builds a project's semantics into MetricFlow, and models written in
MetricFlow semantic SQL. Install it next to dbt and dbt loads it automatically.

It compiles MetricFlow models with a MetricFlow server: metricflow-sql's `metricflow-serve`, as
[metricflow-sql-sidecar](../metricflow-sidecar/README.md) packages it, an executable with a
Python of its own, so it runs whatever dbt's Python is. A project with MetricFlow models needs
it, so install the plugin with its `sidecar` extra:

```sh
pip install 'dbt-metricflow-sql[sidecar]'
```

An install from source, e.g. `pip install -e`, has no docs for `dbtsl docs` until
`task mfsql:bundle-docs` builds them: the wheel's `llms-full.txt` is a build artifact.

For another command, set the `metricflow_server` var, as a list of arguments or a string:

```yaml
# dbt_project.yml
vars:
  metricflow_server: /opt/metricflow/bin/metricflow-serve
```

The plugin runs the server for each dbt command that compiles MetricFlow models, and stops it
once the command completes; its log is in `target/metricflow-server.log`. The command is run
from the project's directory, with `--bundle <directory> --catalog <project name>` appended: the
project's semantics, and the semantic catalog's name. Once it listens, it must print a JSON line
with its `port`, e.g. `{"host": "127.0.0.1", "port": 54321}`, to stdout, and it should exit when
its stdin closes.

## Knowledge configuration

Use the `knowledge` key in schema files to declare datasets, entities, constellations, pages, policies
and indexes. You can also declare dataset fields on models, seeds, snapshots and source tables. These
declarations become objects in a [v1 fragment](../metricflow/src/metricflow_sql/schemas/v1/fragment.py).

```yaml
models:
  - name: orders          # a dataset of the model's relation and columns
    columns:
      - name: amount
        data_type: numeric
    calculations:
      - name: revenue
        expr: SUM(amount)

  - name: customers
    dataset: true         # a dataset of nothing but its columns

knowledge:
  datasets:
    - name: refunds
      source: ref('refunds')   # or source('<source>', '<table>')

  constellations:
    - name: sales
      roles:
        - name: customer
          datatype: REF(customer)
      metrics:
        - name: revenue
          expr: AGG(orders.revenue)
      facts:
        - dataset: orders
          roles:
            - name: customer
              expr: customer
```

The top-level `semantics` key is deprecated and still works. The plugin logs a migration notice.
Rename it to `knowledge` in each schema file. If a file uses both keys, put each collection under just one of them.

A node is a dataset, named after it, if it sets `calculations`, `relationships`, `parameters` or
`key`, or `dataset: true`. Expressions are in the warehouse's dialect.

A `document_index` under `knowledge.indexes` is omitted from the bundle if it names a disabled
model's dataset. Names use the warehouse's identifier rules, including quoted names and the
default `public` namespace.
An active dataset of the same name in another fragment takes precedence. The registry
validates other index sources at publish time.

dbt validates schema files on some adapters (BigQuery, Databricks, Redshift, Snowflake), and
warns of keys it doesn't know as custom ones; the plugin declares these to it.

## Lifecycle

- **Parse** builds the semantics into a bundle in `target/metricflow/`, one fragment per
  schema file, and validates it against the fragment JSON Schema. The root `fragment.json` holds
  the bundle's `generation_meta`: the target and invocation that built it.
- **Compile**: the first time a `metricflow=true` model compiles, the plugin starts the server
  over the bundle. Each such model's rendered SQL compiles there to warehouse SQL, which dbt
  builds with any materialization:

  ```sql
  {{ config(materialized='table', metricflow=true) }}
  SELECT AGG(revenue) AS revenue FROM sales
  ```

  The semantic catalog is the project's, so name tables without it: `sales`, `finance.revenue`.

  dbt can't see what semantic SQL reads, so as dbt builds its graph, each such model compiles
  first: the models, seeds, snapshots and sources that build the tables its warehouse SQL
  reads become its dependencies. It builds after them, and `+model` selects them. So every
  command that builds the graph, e.g. `dbt ls`, runs the server when the project has
  MetricFlow models.
- **Publish**: `dbt run` and `dbt build` end by sending the project's bundle to a MetricFlow
  server, as the next version of the bundle named for the project. It isn't the server the plugin
  runs to compile models. With a dbt Cloud account, it's automatic: a project that declares
  semantics, and names its dbt Cloud project in `dbt_project.yml`, as the dbt Cloud CLI needs,
  publishes to its account's Semantic Layer, with your `~/.dbt/dbt_cloud.yml` token:

  ```yaml
  # dbt_project.yml
  dbt-cloud:
    project-id: 160
  ```

  An automatic publish only warns if it fails, e.g. offline, and doesn't fail the run. It never
  uses `~/.dbt/dbt_cloud.yml`'s active project, which may be another account's.

  It happens after dbt's own `on-run-end` hooks, whether or not the run's models succeeded:
  the semantics don't wait for every model to build, which in a large project may never
  happen. dbt records it in `run_results.json` as an operation, `metricflow-publish`, so a
  publish that fails fails the run, unless it was automatic. Publishing content the server already has changes nothing,
  so a rerun is safe, and so is a build that changed no semantics. Other commands don't publish.

  Each of these vars is rendered like any var, so it can read the environment and the target:

  - `metricflow_publish`: `false` never publishes; `true` always does, and fails the run if it
    can't. Unset, a run publishes as if it were `true` if `metricflow_publish_url` is set, and
    else automatically.
  - `metricflow_publish_url`: the server. Unset, it's your dbt Cloud account's Semantic Layer,
    e.g. `https://ab123.semantic-layer.us1.dbt.com` for the account at `ab123.us1.dbt.com`. The
    account is the one in `~/.dbt/dbt_cloud.yml`, the dbt Cloud CLI's and Fusion's
    configuration, which you download from the dbt platform, in your profile settings under CLI:
    its entry for `dbt-cloud: project-id`
    in `dbt_project.yml`, else its active project. For a one-off,
    `--vars '{"metricflow_publish_url": "http://localhost:8080"}'` works too.
  - `metricflow_publish_env`: the MetricFlow environment to publish to, e.g. `prod` or
    `alice/feature-x`, sent as `X-Dbt-Catalog`. An environment's name is also the catalog to
    query it as. Unset, it's the target's schema: dbt writes each developer's models to a schema
    of their own, e.g. `dbt_alice`, so each gets an environment of their own, over those tables.
    Set but blank, the server publishes to its default environment. To set it from the
    environment, e.g. in a job, read it with `env_var()`:
    `"{{ env_var('METRICFLOW_PUBLISH_ENV', target.schema) }}"`. Either way, the server
    answers with the catalog it published to, which the run's output shows, with the URL to
    query it at.
  - `metricflow_publish_profile`: the dbt Cloud profile, the warehouse connection and credential
    the environment's queries run as, sent as `X-Dbt-Profile`. The server uses it when the
    publish creates the environment.

  For now, a publish also sends the dbt Cloud project, as `X-Dbt-Project-Id`, if it's set: the
  `DBT_CLOUD_PROJECT_ID` environment variable, which dbt Cloud's job runs set, else `dbt-cloud:
  project-id` in `dbt_project.yml`. A server that doesn't yet resolve environments by name
  publishes to the environment of the project's Semantic Layer configuration instead, ignoring
  `metricflow_publish_env`, and answers with that environment's catalog.

  The token is the `DBT_CLOUD_TOKEN` environment variable, the one dbt-core and Fusion read, else
  the one `~/.dbt/dbt_cloud.yml` holds for the account, sent as `Authorization: Bearer`. The
  file's token goes only to its account's Semantic Layer, never to `metricflow_publish_url`.
  It's never a var: vars reach dbt's artifacts, e.g. `manifest.json`. It may be a service token,
  a personal access token (PAT) or a dbt OAuth access token. Use a service token for CI: a PAT
  stops working when its user leaves the account or the token expires, and an OAuth access token
  is short-lived.

  The token and headers go only with the plugin's requests to the server, never with the upload
  to the server's storage, and all are optional: a server without authentication, e.g. a local
  one, needs none. The upload goes straight to the server's storage, e.g. S3, so that host must
  be reachable from where dbt runs.

  ```yaml
  # dbt_project.yml; the production job's environment sets DBT_CLOUD_TOKEN.
  vars:
    metricflow_publish: true
    # Production publishes to `prod`, as `prod`; anyone else, to their schema's environment.
    metricflow_publish_env: "{{ 'prod' if target.name == 'prod' else target.schema }}"
    metricflow_publish_profile: "{{ 'prod' if target.name == 'prod' else '' }}"
  ```

  Publish from a target that builds the tables the MetricFlow environment reads, on the same
  warehouse: the server refuses a bundle in another warehouse's dialect, but checks nothing else.

  To publish without building anything, run `dbtsl publish`, which the plugin installs. dbt's
  CLI can't be extended, so it's a command of its own: it parses the project with `dbt parse`,
  passing it every other argument, and publishes the semantics it parsed, to the server and
  environment the `metricflow_publish_*` vars name, whatever `metricflow_publish` says. It exits
  non-zero if it can't.

  ```sh
  dbtsl publish                  # the default target
  dbtsl publish --target prod    # any `dbt parse` arguments, e.g. --project-dir, --vars
  ```

  `DBT_CLOUD_TOKEN` is often set in CI for other dbt tools, so the plugin sends it only to an
  `https://` URL, or an `http://` one whose host is `localhost` or a loopback IP, e.g.
  `http://127.0.0.1:8080`; it never resolves a name to check. With the token set, any other URL
  fails the publish, sending nothing. The plugin also follows no redirect, since following the
  server's would send the token to the host it names. A redirected request fails the publish,
  naming the redirect's host. That includes the upload's, e.g. S3's for a bucket in another
  region.

## Legacy MetricFlow

Parse converts a project's legacy semantic models and metrics, as dbt writes them to
`semantic_manifest.json`, into one more fragment of the bundle, `legacy_semantic_manifest.json`,
next to the fragments of its MetricFlow semantics, so MetricFlow works on them without rewriting
them. The MetricFlow server converts them, run as `metricflow-serve convert-legacy` (see
`metricflow_sql.converters.legacy`), so parse needs the `sidecar` extra, or the `metricflow_server`
var, as compiling MetricFlow models does. The conversion is cached in
`target/metricflow-legacy/`: while the legacy semantics and the server don't change, parse
reuses it, and doesn't run the server.

The `metricflow_convert_legacy` var controls it:

```yaml
# dbt_project.yml
vars:
  metricflow_convert_legacy: false
```

- Unset, parse converts them, and a conversion that fails, e.g. without a server to run, is one
  warning: the bundle leaves them out, and the run goes on.
- `true`, a conversion that fails is an error.
- `false`, parse doesn't convert them.

The fragment's objects are in the `legacy` namespace, so they don't collide with the project's
own, e.g. a semantic model `orders` is the dataset `legacy.orders`, beside a MetricFlow dataset
`orders`. Every metric is a metric of one constellation, `legacy.metrics`:

```sql
SELECT DATE_TRUNC('month', metric_time), customer.region, AGG(revenue)
FROM legacy.metrics
GROUP BY ALL
```

- A semantic model is a dataset, and each measure one of its calculations, e.g. `msr_revenue`
  of `SUM(amount)`.
- An entity is an entity of the semantic models that are its primary, unique or natural sources,
  and a relationship from those that reference it, e.g. `customer`. A relationship is prefixed
  only if its semantic model has a column of its name, e.g. `rel_customer_id`. A natural
  entity's validity dimensions make it a slowly changing dimension, read as of each row's
  aggregation time.
- A dimension is an attribute of its semantic model's primary entity, e.g. legacy's
  `customer__region` is `customer.region`, and `listing__user__home_state` is
  `listing.user.home_state`. A semantic model without its primary entity's key, e.g. a fact
  table, has roles of its dimensions instead, e.g. `is_instant`.
- `metric_time` is each measure's aggregation time; a grain is `DATE_TRUNC`.
- Filters, cumulative metrics, offsets and non-additive dimensions become filtered aggregates,
  window functions and `PER`s of the measures' calculations.

What can't be converted is left out, with a warning for each: conversion metrics, saved queries
(which `convert-legacy-yaml` converts), filters on metrics, custom granularities, `join_to_timespine`, and cumulative metrics of
aggregations a running window can't compute, e.g. `count_distinct`. Without a time spine,
periods without rows are left out of windows, e.g. a trailing 7 days.

To migrate a project to MetricFlow v2 YAML, run
`metricflow-serve convert-legacy-yaml <project> <output> --dialect <dialect>` (see
`metricflow_sql.converters.legacy_yaml`):

- `<project>`: the dbt project's directory, with `dbt_project.yml`.
- `<output>`: the new schema file for what several v1 files share. It's relative to `<project>`,
  e.g. `models/legacy_v2.yml`, must not exist, and must be in one of the project's model, seed,
  snapshot or analysis paths.
- `--dialect`: sqlglot's name for the warehouse's dialect, e.g. `snowflake`, which the v1 YAML's
  SQL is in.
It replaces the v1 YAML in each of the project's schema
files with its conversion, under `knowledge`, and writes what several files share, e.g. the
`legacy.metrics` constellation, to the shared schema file. A converted dataset reads a model the
project documents as `ref('<model>')`, so its columns come from the model's documentation, which
gets the columns it reads that it doesn't document. Each saved query's export becomes a
`metricflow=true` model that queries `legacy.metrics`, named for the export and materialized as
its `export_as`; a saved query without exports becomes a view of its own name. Its SQL file goes
beside the schema file that declared the saved query, with a schema file of its own,
`<model>.yml`, that configures and documents it. What it can't convert
is removed, and it prints each of those.

## Setting up dbt Cloud

Before the first publish, the dbt Cloud account needs its `experimental-semantic-layer` flag on,
which dbt Labs sets, and a **profile** for the environment to run as: a warehouse connection,
with a **login** (its credential), which a dbt Cloud group is **mapped** to, so its users run as
it, or a service token **granted**, as tokens ignore mappings. `dbtsl config` manages them, one
API call per command, mostly, on the account, host and token a publish uses:

```sh
dbtsl config status       # everything set up, and every gap, each with the command filling it
dbtsl config profiles create prod --adapter-type bigquery --connection project_id=my-project
dbtsl config logins create --profile prod analytics_sa --keyfile ~/keys/sa.json
dbtsl config mappings create --profile prod --login analytics_sa --group Analysts --priority 100
dbtsl config grants create --profile prod --login analytics_sa --service-token ci
dbtsl publish --target prod --vars '{metricflow_publish_profile: prod}'   # creates the environment
```

- `profiles`, `logins`, `mappings` and `grants` `list`, `create` and `delete`; profiles and
  logins also `get` and `update`, keeping the fields not given. `environments` `list`,
  `set-default` and `delete` the Semantic Layer's, and `link` dbt Cloud environments to one
  (`--dbt-environment ID`, repeatable) or `unlink` them: a dbt Cloud job publishes, with no
  configuration, to the environment its dbt environment is linked to. Anything is named by its
  name or its id.
- `profiles create` and `logins create` take `--from-environment ID`, a dbt environment's id,
  to copy its connection, or its Semantic Layer credentials, instead of giving them: e.g.
  `dbtsl config profiles create prod --from-environment 123`, then
  `dbtsl config logins create --profile prod analytics_sa --from-environment 123`. A login
  copies only from the project's Semantic Layer environment, set up for the dbt Semantic Layer;
  when the project has several Semantic Layer credentials, `--semantic-layer-credentials NAME`
  picks one.
- `create --if-missing` returns the one with the same name, or group or token and login, instead
  of failing, so a script can run it again.
- dbt Cloud checks the fields, and its errors are reported per field. Secrets come only from
  files (`--keyfile`, `--private-key-file`) and environment variables (`--password-env`,
  `--private-key-passphrase-env`, `--secret-env KEY=VAR`), go only in a login's create or update,
  and are never printed.
- `--json` prints one JSON document on stdout, `"schema": "dbtsl.config/v1"`, its `result` or its
  `error`'s stable `code`. Exit codes: 0 done, 2 usage, 3 `status` found gaps, 4 token, 5
  unavailable or 404, 6 not found, 7 rejected.
- dbt Cloud answers these routes 404 alike whether the flag is off, the token lacks a permission,
  or, for up to an hour after the flag is turned on, a server doesn't see it yet: a 404 is retried
  for `--retry-for` seconds (default 120), which is safe, as nothing ran.

`dbtsl docs dbt-platform-setup` has the recipe.

## Querying

`dbtsl` also reads the semantic layer, from the command line:

```sh
dbtsl query "SELECT customer.plan, AGG(revenue) AS revenue FROM sales GROUP BY ALL"
dbtsl explain "SELECT AGG(revenue) FROM sales"   # the warehouse SQL it compiles to
dbtsl search return rate                         # objects and wiki pages; --limit, default 10
dbtsl get-objects p:homepage metric:sales:revenue
```

Each reads the environment the project publishes to, on the server it publishes to, with the
same `metricflow_publish_*` vars and token, rendered as dbt renders them with the options it's
given (`--target`, `--profile`, `--project-dir`, `--profiles-dir`, `--vars`). It loads only the
project's and profile's config, without parsing the project, so nothing else in the project, e.g.
a model that doesn't parse, can fail it. The
environment is sent as the Trino catalog, `X-Trino-Catalog`, and a blank one reads the
server's default. `query` and `explain` use Trino's client protocol, `explain` as
`EXPLAIN <query>`, which compiles without running; `search` and `get-objects` use the server's
`/v1/search` and `/v1/objects`. SQL of `-` is read from stdin.

`query` and `explain` read their SQL in the target's dialect, e.g. BigQuery's
`DATE_TRUNC(date, YEAR)` for a BigQuery target, as a MetricFlow model's is, so a query reads the
same with `--local` as without. `--dialect` names another, e.g. `--dialect trino` for Trino's
`DATE_TRUNC('year', date)`: any of sqlglot's dialects, case-insensitively. The server answers an
unknown one with an error, which the command fails with. Either way, the SQL compiles to the
warehouse's dialect. The server is told the dialect as `X-Dbt-Dialect`; Trino clients that don't
send it are read as Trino's.

```sh
dbtsl query --dialect trino "SELECT DATE_TRUNC('year', date) AS year, AGG(revenue) FROM sales GROUP BY 1"
```

With `--local`, they parse the project, and read its own semantics instead, as `dbt build`
would compile them, on the server the plugin runs to compile MetricFlow models: `query` compiles the SQL there
and runs it on the target's warehouse, with dbt's own adapter, so the tables it reads must be
built.

```sh
dbtsl query --local --target dev "SELECT AGG(revenue) FROM sales"
```

`get-objects` exits non-zero if an id names no object; each command does if it fails.

## Evals

`dbtsl eval` runs the project's evals, the `agents:` and `evals:` of its schema files, as dbt v2's
`dbt eval` does: dbt Wizard answers each case's question as each agent, and its answer is graded by
the case's data tests, classifiers and LLM judges (`dbtsl docs evals`). It needs `dbt-wizard`
0.1.1-beta.174 or later, which it installs when it's missing and it runs in a terminal. LLM
judges need the `evals` extra, on Python 3.10 or later, and their providers' keys, e.g.
`OPENAI_API_KEY`, read as dbt v2 reads them; classifiers need `TYPESAFE_API_KEY`
(`dbtsl docs evals`):

```sh
pip install 'dbt-metricflow-sql[evals]'
dbtsl eval                                         # every enabled eval
dbtsl eval --select revenue tag:finance --agents analyst --target dev
```

Wizard runs each agent's model on its own sign-ins (`dbt-wizard providers`, or `dbt-wizard login`
for `dbt/` models), read-only: dbt declines every change it asks to make. It prints why each eval
didn't pass, writes every trial to `target/eval_trials.jsonl`, and exits non-zero when any eval fails or couldn't be graded.

`dbtsl eval-platform [--env NAME] [--eval NAME]... [--wait]` runs the project's eval files, as they
are in the checkout, on dbt platform, and prints the run's page. `--env` names the environment to
query, by default the one the project publishes to. dbt platform's own agent queries it, signed in as
whoever starts the run. The run belongs to the one dbt environment linked to it
(`dbtsl config environments link`), so an environment with no link, or several, is refused. With
`--wait`, it also waits for the run to end (an hour at most, or `--timeout SECONDS`), prints each
case's result, and exits non-zero unless the run passed. It sends the files to the Semantic Layer's
MetricFlow server, as a publish does, and finds the account and token as `dbtsl config` does.
