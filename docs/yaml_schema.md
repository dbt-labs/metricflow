# YAML schema

Every field of a MetricFlow YAML file, and of the types it holds. Generated from the fragment's JSON Schema.

In a dbt project, these go under `knowledge:`, and dbt sets `bundle`, `dialect` and
`schema_version`. See [dbt](dbt.md).

## Fragment

A piece of a bundle's semantic graph: the fragments of a bundle are merged into it.

Datasets, entities and constellations are named like a warehouse's tables: `sales.orders` is
`orders` in the `sales` namespace, and a name without a namespace is in `public`. A reference
without a namespace, e.g. a relationship's `entity: customer`, is in the namespace of the
object that declares it. A dataset and a constellation can't share a name.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `bundle` | string | **required** | The name of the bundle this fragment is part of, e.g. a dbt project's name. Every fragment in a bundle has the same one: it identifies the bundle when it's published. It's a segment of the bundle's URL, so it can't contain a `/`. Has at least 1 character(s). Matches `^[^/]+$`. |
| `dialect` | string | **required** | The default SQL dialect used to parse expressions and datatypes. |
| `schema_version` | `"v1"` | **required** |  |
| `constellations` | list of [Constellation](#constellation) | `[]` | Constellations. |
| `datasets` | list of [Dataset](#dataset) | `[]` | Datasets. |
| `entities` | list of [Entity](#entity) | `[]` | Entities. |
| `generation_meta` | [FragmentMetadata](#fragmentmetadata) | optional | Header describing the production of this fragment. |
| `indexes` | list of [DocumentIndex](#documentindex) | `[]` | Indexes built from datasets for document search. |
| `pages` | list of [Page](#page) | `[]` | Wiki pages. |
| `policies` | list of [Policy](#policy) | `[]` | Permissions reused by name, by any fragment of the bundle. |


### FragmentMetadata

Header describing the production of this fragment.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `env` | string or null | `null` | Environment |
| `generated_at` | string or null | `null` | When the fragment was generated. |
| `generator_name` | string or null | `null` | The name of the tool that generated this fragment. |
| `generator_version` | string or null | `null` | The version of the tool that generated this fragment. |
| `invocation_id` | string or null | `null` | The invocation that generated this fragment, if applicable. |


## Constellation

A group of fact tables connected by conformed dimensions.

Constellations capture higher-order business domains and enable
multi-fact queries. Constellations can include configuration from other
constellations.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `description` | string or null | `null` |  |
| `facts` | list of [Fact](#fact) | `[]` | The datasets of the constellation, and the roles they provide. |
| `imports` | list of [Import](#import) | `[]` | Other constellations to import fields from. |
| `label` | string or null | `null` |  |
| `metrics` | list of [Metric](#metric) | `[]` | Metrics of the constellation. |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |
| `roles` | list of [Role](#role) | `[]` | Roles of the constellation. |


### Fact

A dataset of the constellation, and the roles it provides.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `dataset` | string | **required** | The name of the dataset. |
| `alias` | string or null | `null` | The name metrics read the dataset by, e.g. `AGG(visits.count)`, unique among the constellation's facts. Defaults to the dataset's name. |
| `roles` | list of (string or [Assignment](#assignment)) | `[]` | How the dataset provides each role. A name, e.g. `status`, assigns the dataset's field of that name to the role of that name, which the constellation declares if no fragment does. |


### Assignment

Defines how a dataset provides a role.

This is akin to "dimension conforming" in traditional dimensional
modeling, allowing cross-table analysis - queries reference roles, and the
physical location of roles are resolved per dataset.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `expr` | string | **required** | A SQL expression, where columns resolve relative to the dataset. |
| `name` | string | **required** | The name of the role, unique among the fact's roles. |
| `description` | string or null | `null` |  |
| `label` | string or null | `null` |  |


### Import

Specification for how one constellation imports another.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `constellation` | string | **required** | The name of the constellation to import from. |
| `fields` | string or list of string | **required** | Which fields to import: `*`, a field name, `!name` to exclude a field, or a list of these, e.g. `['*', '!refunds']`. Has at least 1 item(s). |


### Metric

An aggregatable measurement.

Metrics are typically quantitative, but they can be any aggregatable
value. Metrics can span multiple datasets.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `expr` | string | **required** | A SQL expression, where qualified columns reference fields of the constellation's facts, by alias, e.g. `orders.revenue`, and unqualified columns reference other metrics or roles. |
| `name` | string | **required** | The name, unique among its collection's. |
| `datatype` | string or null | `null` | Optionally define the datatype. If left null, this will be inferred. |
| `description` | string or null | `null` |  |
| `label` | string or null | `null` |  |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |


### Permission

Who can use an object or field, and for them, what's filtered or masked.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `groups` | list of string | **required** | dbt platform groups that can use it, or `*` for everyone. Has at least 1 item(s). |
| `having` | string or null | `null` | A SQL condition over aggregates that the groups' aggregated results must pass. Only for datasets, entities and constellations. |
| `mask` | string or null | `null` | A SQL expression the groups see instead of a field's value, reading the field for its own value. Not for relationships. |
| `where` | string or null | `null` | A SQL condition the rows the groups see must pass. Only for datasets, entities and constellations. |


### Role

A qualitative property that describes metrics - metrics can be sliced
and diced by roles.

Each dataset contributing to a constellation can assign fields to a role.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `datatype` | string or null | `null` | A physical data type, or `REF(<name>)` for a reference to an entity or dataset, in which case datasets must implement the role with a relationship. |
| `description` | string or null | `null` |  |
| `label` | string or null | `null` |  |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |


## Dataset

Physical dataset - serves as the input to the semantic layer graph

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `calculations` | list of [Calculation](#calculation) | `[]` | Derived columns. |
| `description` | string or null | `null` |  |
| `key` | list of (string or [KeyCondition](#keycondition)) | `[]` | Deprecated: use `primary_key`. |
| `label` | string or null | `null` |  |
| `parameters` | list of [Parameter](#parameter) | `[]` | Values a query passes, read by calculations as `:name` and by a `sql` source's template. |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |
| `primary_key` | list of (string or [KeyCondition](#keycondition)) | `[]` | What identifies a row: names of fields, whose values identify rows, and conditions, e.g. `[user_id, {on: ':as_of >= valid_from AND :as_of < valid_to'}]`. Relationships binding all of it are many-to-one. Requires `source`. |
| `relationships` | list of [Relationship](#relationship) | `[]` | References to entities and datasets. |
| `source` | [DatasetSource](#datasetsource) or null | `null` | Source of this dataset (a physical table or a query). Omit it to add calculations and relationships to a dataset whose source another fragment of the bundle defines. |
| `unique_keys` | list of (list of (string or [KeyCondition](#keycondition))) | `[]` | Other keys that identify a row, each written like `primary_key`, e.g. `[[email], [{on: 'lower(:lookup) = lower(name)'}]]`. No two keys may have the same fields and placeholders. Requires `source`. |


### Calculation

A derived column on the dataset.

`expr` is a SQL expression, where columns reference other columns,
calculations, or relationships.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `expr` | string | **required** | A SQL expression, relative to the dataset. |
| `name` | string | **required** | The name, unique among its collection's. |
| `datatype` | string or null | `null` | Optionally define the datatype. If left null, this will be inferred. |
| `description` | string or null | `null` |  |
| `label` | string or null | `null` |  |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |


### KeyCondition

A key part that identifies rows by a condition rather than a field's value.

For example, `:as_of >= valid_from AND :as_of < valid_to` for versions valid
over a period.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `on` | string | **required** | A SQL condition, where columns are relative to the dataset and values a relationship binds are `:`-prefixed placeholders, which can't be named like the dataset's fields, and each belong to one condition. A condition has at least one. |
| `params` | list of [KeyParameter](#keyparameter) or null | `null` | The condition's placeholders. If left null, they are inferred from `on`, and they must be exactly its placeholders otherwise. |


### KeyParameter

A placeholder of a key condition, e.g. `:as_of`.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `datatype` | string or null | `null` | The parameter's data type. |


### Parameter

A value a query passes on its root table function, e.g. `ds(min_quantity => 90)`.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `datatype` | string or null | `null` | The parameter's data type. |
| `default` | string or null | `null` | A constant used when a query passes nothing; NULL when absent. |


### Relationship

A relationship to an entity, a dataset or a constellation, its target.

A key binding all of an entity's or a dataset's key is many-to-one, and any other is
one-to-many. A constellation's key binds its roles, and is always one-to-many: the rows whose
roles match.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `target` | string | **required** | The name of the related entity, dataset or constellation, looked up in that order. |
| `always_matches` | boolean | `false` | Whether every non-NULL key has a matching row in the target, like a foreign key. Target fields bound by equality can then be read without a join. Many-to-one only. |
| `cardinality` | `"many_to_one"` or `"one_to_many"` or null | `null` | Optionally declare the cardinality. If left null, this will be inferred from the key, and it must agree with it otherwise. |
| `description` | string or null | `null` |  |
| `key` | list of [RelationshipKeyColumn](#relationshipkeycolumn) | `[]` | Expressions on this dataset for the target's fields. |
| `label` | string or null | `null` |  |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |


### RelationshipKeyColumn

How a relationship binds one of its target's fields.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `expr` | string | **required** | A SQL expression, relative to the dataset. `:name` passes on a key the dataset itself was joined by, e.g. `:as_of`. |
| `name` | string | **required** | A key column of the target entity, a key part or field of the target dataset, or a role of the target constellation, unique among the key's. |


### DatasetSource

A physical table, or a query.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `columns` | list of [Column](#column) | `[]` | Columns of the table or query's rows. |
| `description` | string or null | `null` |  |
| `label` | string or null | `null` |  |
| `location` | string or null | `null` | The fully-qualified physical table this dataset reads from. |
| `sql` | string or null | `null` | A query whose rows this dataset reads, e.g. a filtered table. A Jinja template over the dataset's parameters. |
| `type` | `"sql"` or `"table"` | `"table"` | `table` reads `location`; `sql` reads the rows `sql` returns. |


### Column

A concrete column in the underlying database.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `datatype` | string or null | `null` | The column's data type. |
| `description` | string or null | `null` |  |
| `label` | string or null | `null` |  |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |


## Entity

An identifiable, referencable business object.

Entities are like virtual datasets, composed from many datasets.
Attributes act like an entity's columns.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `attributes` | list of (string or [Attribute](#attribute)) | `[]` | Properties of the entity. With one source, a string reads fields of its dataset, each as `<dataset>.<field>`: `*` for each of its columns and calculations, a field's name, or `!name` to leave a field out of `*`, e.g. `['*', '!ssn']`. An entity with permissions of its own can't have `*`. |
| `description` | string or null | `null` |  |
| `key` | list of [EntityKeyColumn](#entitykeycolumn) | `[]` | The interface that sources must implement and dataset relationships reference. |
| `label` | string or null | `null` |  |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |
| `primary_source` | string or null | `null` | The dataset of a source that lists every key, so `SELECT ... FROM <entity>` reads only its keys. If left null, it reads every source's. |
| `sources` | list of [Source](#source) | `[]` | Datasets implementing the entity's key. |


### Attribute

A property of an entity.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `expr` | string | **required** | SQL expression, where qualified columns reference fields from a source and unqualified columns reference other attributes. |
| `name` | string | **required** | The name, unique among its collection's. |
| `datatype` | string or null | `null` | Optionally define the datatype. If left null, this will be inferred. |
| `description` | string or null | `null` |  |
| `label` | string or null | `null` |  |
| `permissions` | list of [Permission](#permission) or null | `null` | Who can use it, checked in order: the first that lists any of a caller's groups applies. If left null, whoever can use what it reads can use it. Has at least 1 item(s). |
| `policy` | string or null | `null` | The name of a policy whose permissions it has, instead of its own. |


### EntityKeyColumn

Specification for an individual entity key column.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique among its collection's. |
| `datatype` | string or null | `null` | The key column's data type. |
| `optional` | boolean | `false` | Whether dataset relationships may omit referencing this key column. |


### Source

A dataset sourcing the entity.

Entities have attributes that are sourced from many datasets - a source
defines such a dataset.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `dataset` | string | **required** | The name of the dataset, unique among the entity's sources. |
| `on` | string | **required** | A SQL expression that defines how the dataset implements the entity's key. Used as the ON clause of JOIN expressions: columns are relative to the dataset, and entity key values from the other side of the join are referencable with `:`-prefixed variables. |


## DocumentIndex

Makes a dataset's rows searchable as documents, e.g. pages, tickets or call transcripts.

Each row is a document, whose `id`, `title`, `content` and `url` are fields of the dataset,
e.g. `{type: document_index, source: notion_page, title: page_title, content: content, url:
page_url}`. A dataset has at most one document index.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `content` | string | **required** | The field holding each document's text. |
| `source` | string | **required** | The dataset whose rows are the documents, by name, as a relationship's `target` names one. It can be declared in this bundle or published by another bundle in the same environment. |
| `title` | string | **required** | The field holding each document's title. |
| `type` | `"document_index"` | **required** |  |
| `url` | string | **required** | The field holding a link to each document. |
| `description` | string or null | `null` |  |
| `id` | string or null | `null` | The field identifying each document. Defaults to the dataset's `primary_key`, which must then be a single field. |
| `label` | string or null | `null` |  |


## Page

A markdown wiki page, or with a glob `path`, one for each markdown file it matches.

    Links to other objects are markdown links with a reference as the URL, e.g.
    `[revenue](metric:sales:revenue)` or `[onboarding](page:guides/onboarding)`. A relative link
    to another page's markdown file, e.g. `[onboarding](guides/onboarding.md)`, becomes a
    reference to that page.

    A markdown file may start with YAML frontmatter setting the page's `name`, `label`,
    `description` and `meta`, e.g. `---
label: Onboarding
---`.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `content` | string or null | `null` | The page's markdown, inline. Exclusive with `path`. |
| `description` | string or null | `null` |  |
| `label` | string or null | `null` |  |
| `name` | string or null | `null` | The name, unique among its collection's. Required with `content`. With a file `path`, it defaults to its frontmatter's, else the file's name without `.md`, e.g. `onboarding` for `wiki/onboarding.md`. |
| `path` | string or null | `null` | Path to a markdown file holding the page's content, relative to this fragment file within its bundle. Or a glob, as dbt's `path:` selector: a page for each `.md` file it matches, or that's under a directory it matches, e.g. `wiki` or `wiki/**/*.md`. Each is named by its path within the glob's directory, its leading names without wildcards, without `.md`, e.g. `guides/onboarding` for `wiki/guides/onboarding.md`, unless its frontmatter names it; then the page sets no `name`, `label` or `description`. Exclusive with `content`. |


## Policy

Permissions that objects and fields reuse by name.

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | **required** | The name, unique within the bundle. |
| `permissions` | list of [Permission](#permission) | **required** | The permissions. Has at least 1 item(s). |


## Fields of every type

Besides the fields in its table, every type in this reference accepts:

- `meta`: object, defaulting to `{}`.
