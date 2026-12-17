"""Replaces a dbt project's MetricFlow v1 YAML with MetricFlow v2 YAML.

    metricflow-serve convert-legacy-yaml path/to/project models/legacy_v2.yml \
        --dialect snowflake

Its arguments: the dbt project's directory; the new schema file for what several v1 files share,
relative to the project's directory, which must not exist and must be in a directory the project
reads schema files from; and `--dialect`, sqlglot's name for the warehouse's dialect, which the
v1 SQL is in.

This reads the project's schema files as they are on disk, without dbt. It reads their `semantic_models`, `metrics` and `saved_queries`, the semantic models and metrics
`models` declare in dbt's newer YAML (`semantic_model`, a column's `entity` and `dimension`,
`derived_semantics` and `metrics`), and the time spines `models` configure, or the legacy
`metricflow_time_spine` model. It builds a semantic manifest from them, as dbt writes
`semantic_manifest.json`, and converts it with `metricflow_sql.converters.legacy`. It writes the
result under `knowledge` keys, as dbt-metricflow-sql reads them. Each v1 file gets the datasets of
its semantic models and the entities only they are sources of: appended to its `knowledge` lists,
or its `semantics` lists for the collections it declares there, or under a new `knowledge` key at its end. The output file, which must not exist, gets the rest,
which several v1 files may contribute to: the `legacy.metrics` constellation, the time spines'
datasets, and entities with sources in several files. A dataset of a model a schema file
documents reads it as `ref('<model>')`, whose columns dbt-metricflow-sql reads from that
documentation; the columns it reads that aren't documented are added to the model's. Any other
dataset reads `{{ ref(...) }}` of its model, which dbt renders, and lists its columns.

Each saved query becomes a dbt model of MetricFlow SQL, `metricflow=true`, that queries the
`legacy.metrics` constellation: one for each of its exports, named for the export and materialized
as its `export_as`, in its `database` and `schema` and with its `alias`, or one view, named for the
saved query, if it has none. The model's SQL file goes beside the schema file that declared the
saved query, with a schema file of its own, `<model>.yml`, that configures it and documents it with
the saved query's description, its label and `meta` in `meta`, and its `tags` and `group`. A model
whose name another model has, or whose SQL or schema file exists, isn't written.

In each v1 file, the v2 YAML replaces the v1 YAML, saved queries included. A file left with nothing
but `version` is deleted. The rest of each file is kept as it is, comments too, and so are time
spines, as the converted datasets read them. A file is read and written as YAML 1.1, as dbt reads
it, so a plain scalar YAML 1.1 types may be respelled, e.g. `yes` as `true`. A SQL expression longer
than a line is pretty-printed by sqlglot, as a literal block. What can't be read or
converted is removed too: the command prints each such thing, one line each.

It skips the semantics and time spines of models that schema files disable. It doesn't read what
`dbt_project.yml` or a model's SQL file configures, e.g. disabling it, nor Jinja in schema files.
"""

from __future__ import annotations

import argparse
import ast
import io
import os
import re
import sys
import warnings
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import sqlglot
from sqlglot.errors import SqlglotError

from metricflow_sql.converters import legacy

# The schema file keys that declare legacy MetricFlow semantics.
_SEMANTIC_MODELS = "semantic_models"
_METRICS = "metrics"
_SAVED_QUERIES = "saved_queries"
# v1's default `export_as` of a saved query's export.
_DEFAULT_EXPORT_AS = "view"
_MODEL_SUFFIXES = (".sql", ".py")
# Names a snapshot in a SQL file, e.g. `{% snapshot orders_snapshot %}`.
_SNAPSHOT_BLOCK = re.compile(r"\{%-?\s*snapshot\s+(\w+)\s*-?%\}")
# The keys of nodes dbt reads from schema files, which may configure time spines.
_NODE_KEYS = ("models", "seeds", "snapshots")
# The directories dbt reads schema files from, by `dbt_project.yml` key, with dbt's defaults.
_PATH_KEYS = {
    "model-paths": ["models"],
    "seed-paths": ["seeds"],
    "snapshot-paths": ["snapshots"],
    "analysis-paths": ["analyses"],
}
_YAML_SUFFIXES = (".yml", ".yaml")
# The model dbt uses as the day time spine when no model configures one, and its column.
_LEGACY_TIME_SPINE = "metricflow_time_spine"
_LEGACY_TIME_SPINE_COLUMN = "date_day"
_STANDARD_GRANULARITIES = (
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
# dbt's default for a cumulative metric's `period_agg`.
_DEFAULT_PERIOD_AGG = "first"
# The output's `knowledge` collections, in the converter's order.
_COLLECTIONS = ("datasets", "entities", "constellations")
_JINJA = ("{{", "{%", "{#")
# The keys of a model in dbt's newer YAML that declare its semantic model and metrics.
_MODEL_SEMANTICS_KEYS = (
    "semantic_model",
    "agg_time_dimension",
    "primary_entity",
    "derived_semantics",
    _METRICS,
)
# The keys of such a model's columns that declare entities and dimensions, and a time
# dimension's granularity, which a time spine's column keeps.
_COLUMN_SEMANTICS_KEYS = ("entity", "dimension")
_GRANULARITY = "granularity"
_KNOWLEDGE = "knowledge"
# sqlglot's line width: a longer SQL expression is pretty-printed over several lines.
_SQL_WIDTH = 80
# The bundle the conversion builds a fragment of. Only the fragment's header names it, and the
# schema files get none of the header: dbt-metricflow-sql names the bundle for the project.
_BUNDLE = "legacy_yaml"
# `knowledge`'s deprecated alias, which older schema files use.
_SEMANTICS = "semantics"


@dataclass(frozen=True)
class DocumentedModel:
    """A model a schema file documents."""

    path: Path
    """The schema file's path."""
    columns: frozenset[str]
    """The names of the columns it documents, in lower case."""


@dataclass(frozen=True)
class LegacyProject:
    """A dbt project's MetricFlow v1 semantics, read from its schema files."""

    manifest: dict[str, Any]
    """A semantic manifest, as dbt writes `semantic_manifest.json`."""
    files: tuple[Path, ...]
    """The schema files that declare v1 semantics."""
    model_files: dict[str, Path]
    """Semantic model's name -> path of the schema file that declares it."""
    documented_models: dict[str, DocumentedModel]
    """Name of an enabled model, not versioned, that a schema file documents -> that documentation."""
    warnings: tuple[str, ...]
    """What wasn't read, and why."""
    query_files: dict[str, Path] = field(default_factory=dict)
    """Saved query's name -> path of the schema file that declares it."""
    model_names: frozenset[str] = frozenset()
    """The names of the project's models, seeds and snapshots, in lower case, which dbt requires to
    be unique: those schema files document, and those of their files."""
    model_directories: tuple[Path, ...] = ()
    """The directories dbt reads models from."""


@dataclass(frozen=True)
class QueryModel:
    """A dbt model of MetricFlow SQL that a saved query, or one of its exports, converts to."""

    name: str
    sql_path: Path
    """The path of its SQL file."""
    schema_path: Path
    """The path of its own schema file, which configures and documents it."""
    sql: str
    """Its SQL file's text."""
    schema: str
    """Its schema file's text."""


def read_project(project: Path) -> LegacyProject:
    """
    Reads the MetricFlow v1 semantics of the dbt project in `project`.

    Returns them as a semantic manifest. Raises `ValueError` for a file that isn't valid YAML.
    """
    config = _load_yaml(project / "dbt_project.yml")
    if not isinstance(config, dict):
        raise ValueError(f"`{project / 'dbt_project.yml'}` isn't a dbt project file")
    ignored = _load_ignore_spec(project)
    reader = _Reader()
    for path in _find_schema_files(project, config, ignored):
        reader.read_file(path)
    # Only once every file is read: any of them may disable the model a semantic model reads.
    reader.drop_disabled_semantic_models()
    if reader.semantic_models and _find_legacy_time_spine(project, config, ignored):
        reader.add_legacy_time_spine()
    return LegacyProject(
        manifest=reader.get_manifest(),
        files=tuple(reader.files),
        model_files=reader.model_files,
        documented_models={
            name: model
            for name, model in reader.documented_models.items()
            if name not in reader.disabled_models
        },
        warnings=tuple(reader.warnings),
        query_files=reader.query_files,
        model_names=frozenset(
            name.lower()
            for name in (*reader.node_names, *_find_node_names(project, config, ignored))
        ),
        model_directories=tuple(_get_model_directories(project, config)),
    )


def _plan_query_models(
    project: LegacyProject, conversion: legacy.Conversion, output: Path
) -> tuple[list[QueryModel], list[str]]:
    """
    Plans the models `conversion`'s saved queries convert to: one per export, or one per saved
    query without exports.

    Returns the models, in the manifest's order, and what can't be converted, one line each: a
    model whose name another model, seed or snapshot has, whose SQL or schema file exists or is
    `output`, the shared schema file, or whose saved query's schema file isn't in a directory dbt
    reads models from.
    """
    models: list[QueryModel] = []
    warnings: list[str] = []
    taken = set(project.model_names)
    queries = {query["name"]: query for query in project.manifest.get(_SAVED_QUERIES) or ()}
    for name, sql in conversion.queries.items():
        query = queries[name]
        query_path = project.query_files[name]
        if not any(
            query_path.resolve().is_relative_to(directory.resolve())
            for directory in project.model_directories
        ):
            warnings.append(
                f"{query_path}: saved query '{name}': its schema file isn't in a directory dbt "
                "reads models from"
            )
            continue
        exports: list[dict[str, Any]] = query.get("exports") or [{"name": name, "config": {}}]
        for export in exports:
            model = str(export["name"])
            sql_path = query_path.parent / f"{model}.sql"
            schema_path = query_path.parent / f"{model}.yml"
            path = f"{query_path}: saved query '{name}'"
            if model.lower() in taken:
                warnings.append(f"{path}: a model, seed or snapshot named '{model}' exists")
                continue
            existing = next((p for p in (sql_path, schema_path) if p.exists()), None)
            if existing is not None:
                warnings.append(f"{path}: `{existing}` exists")
                continue
            # The shared schema file isn't written yet, so it doesn't exist when this checks. Case
            # is ignored, as some file systems ignore it.
            if str(schema_path.resolve()).casefold() == str(output.resolve()).casefold():
                warnings.append(f"{path}: `{schema_path}` is the shared schema file")
                continue
            taken.add(model.lower())
            protected = _protect_jinja(sql)
            assert isinstance(protected, str)
            models.append(
                QueryModel(
                    name=model,
                    sql_path=sql_path,
                    schema_path=schema_path,
                    sql=f"{protected}\n",
                    schema=_render_query_schema(model, query, export.get("config") or {}),
                )
            )
    return models, warnings


def _render_query_schema(model: str, query: dict[str, Any], config: dict[str, Any]) -> str:
    """
    Returns the schema file of the model `model` of the saved query `query`, which its export's
    `config` configures.
    """
    from ruamel.yaml import YAML  # noqa: PLC0415 - optional dependency

    model_config: dict[str, Any] = {
        "materialized": config.get("export_as") or _DEFAULT_EXPORT_AS,
        "metricflow": True,
    }
    if config.get("schema_name"):
        model_config["schema"] = config["schema_name"]
    if config.get("alias"):
        model_config["alias"] = config["alias"]
    if config.get("database"):
        model_config["database"] = config["database"]
    if query.get("group"):
        model_config["group"] = query["group"]
    if query.get("tags"):
        model_config["tags"] = query["tags"]
    meta = dict(query.get("meta") or {})
    if query.get("label"):
        meta["label"] = query["label"]
    if meta:
        model_config["meta"] = meta
    entry: dict[str, Any] = {"name": model}
    if query.get("description"):
        entry["description"] = query["description"]
    entry["config"] = model_config
    yaml = YAML()
    _configure_yaml_1_1(yaml)
    yaml.indent(mapping=2, sequence=4, offset=2)
    return _dump(yaml, {"version": 2, "models": [_protect_jinja(entry)]})


def render_schema_file(fragment: dict[str, Any]) -> str:
    """
    Renders `fragment`, the converted objects several v1 files share, as a dbt schema file.

    Returns the file's text. The fragment's objects go under its `knowledge` key. Their strings are kept
    from dbt's Jinja, except a dataset's `source.location`, which is `{{ ref(...) }}`.
    """
    from ruamel.yaml import YAML  # noqa: PLC0415 - optional dependency

    document = {"version": 2, _KNOWLEDGE: _get_knowledge(fragment)}
    yaml = YAML()
    _configure_yaml_1_1(yaml)
    yaml.indent(mapping=2, sequence=4, offset=2)
    return _dump(yaml, document)


def _get_knowledge(fragment: dict[str, Any]) -> dict[str, list[Any]]:
    """
    Returns: name of a `knowledge` collection, e.g. `datasets` -> `fragment`'s objects in it, with
    their strings kept from dbt's Jinja.
    """
    knowledge: dict[str, list[Any]] = {}
    for key in _COLLECTIONS:
        if key not in fragment:
            continue
        if key == "datasets":
            knowledge[key] = [_protect_dataset(dataset) for dataset in fragment[key]]
        else:
            knowledge[key] = _protect_jinja(fragment[key])
    return knowledge


class _PrettyConverter(legacy.Converter):
    """Converts a legacy semantic manifest, pretty-printing its SQL expressions longer than a line."""

    def _format_sql(self, sql: str) -> str:
        """
        Returns `sql` pretty-printed over several lines, if it's longer than a line.

        `sql` is kept as it is if it already has several lines, doesn't parse, or doesn't parse
        back to the same expression.
        """
        if len(sql) <= _SQL_WIDTH or "\n" in sql:
            return sql
        try:
            expression = sqlglot.parse_one(sql, read=self.dialect)
            pretty = expression.sql(dialect=self.dialect, pretty=True)
            if sqlglot.parse_one(pretty, read=self.dialect) != expression:
                return sql
        except SqlglotError:
            return sql
        return pretty


def _configure_yaml_1_1(yaml: Any) -> None:
    """
    Sets `yaml` to read and write YAML 1.1, as dbt reads schema files.

    The dump quotes the strings YAML 1.1 reads as another type, e.g. `on` or `1:30`, writes no
    `%YAML 1.1` directive, and writes multi-line strings as literal blocks.
    """
    yaml.version = (1, 1)
    yaml.serializer.use_version = None
    yaml.representer.add_representer(str, _represent_str)
    yaml.default_flow_style = False
    yaml.width = 1_000_000


def split_fragment(
    conversion: legacy.Conversion, model_files: dict[str, Path]
) -> dict[Path | None, dict[str, Any]]:
    """
    Splits `conversion`'s fragment by the v1 schema file each object is converted from.

    `model_files` is: semantic model's name -> path of the schema file that declares it.

    A dataset goes to its semantic model's file, and an entity to the file of all its sources'
    datasets. The rest is shared: the constellation, the time spines' datasets, and entities with
    sources in several files. Two fragments can't each declare part of one object's list, e.g. an
    entity's `sources`.

    Returns: path of the v1 schema file, or None for the shared objects -> fragment of the objects
    converted from it. Each fragment has the collections it declares, in the conversion's order.
    """
    fragment = conversion.fragment
    header = {key: value for key, value in fragment.items() if key not in _COLLECTIONS}
    dataset_files = {name: model_files.get(model) for name, model in conversion.datasets.items()}
    fragments: dict[Path | None, dict[str, Any]] = {}

    def add(path: Path | None, collection: str, obj: dict[str, Any]) -> None:
        fragments.setdefault(path, dict(header)).setdefault(collection, []).append(obj)

    for dataset in fragment.get("datasets", ()):
        add(dataset_files.get(_get_local_name(dataset["name"])), "datasets", dataset)
    for entity in fragment.get("entities", ()):
        paths = {dataset_files.get(source["dataset"]) for source in entity.get("sources", ())}
        add(paths.pop() if len(paths) == 1 else None, "entities", entity)
    for constellation in fragment.get("constellations", ()):
        add(None, "constellations", constellation)
    return fragments


def use_ref_sources(
    fragments: dict[Path | None, dict[str, Any]], documented_models: dict[str, DocumentedModel]
) -> tuple[dict[Path | None, dict[str, Any]], dict[Path, dict[str, list[str]]]]:
    """
    Makes each converted dataset that reads a documented model read it as `ref('<model>')`.

    dbt-metricflow-sql reads such a source's columns from the model's documentation, so the
    dataset doesn't list them again. `documented_models` is: model's name -> its documentation.
    A dataset that reads another relation, e.g. a package's model, keeps its columns.

    Returns `fragments` with those sources, by the same key, and: path of a schema file -> name
    of a model it documents -> the columns its datasets read that it doesn't document, to add.
    """
    added: dict[Path, dict[str, list[str]]] = {}
    converted: dict[Path | None, dict[str, Any]] = {}
    for path, fragment in fragments.items():
        datasets = []
        for dataset in fragment.get("datasets", ()):
            source = dataset.get("source") or {}
            model = _get_local_model(source.get("location"))
            documented = documented_models.get(model) if model is not None else None
            if documented is None or set(source) - {"location", "columns"}:
                datasets.append(dataset)
                continue
            missing = added.setdefault(documented.path, {}).setdefault(str(model), [])
            for column in source.get("columns", ()):
                name = str(column["name"])
                if name.lower() not in documented.columns and name.lower() not in {
                    other.lower() for other in missing
                }:
                    missing.append(name)
            datasets.append({**dataset, "source": f"ref('{model}')"})
        converted[path] = {**fragment, "datasets": datasets} if "datasets" in fragment else fragment
    return converted, {
        path: {model: columns for model, columns in models.items() if columns}
        for path, models in added.items()
        if any(models.values())
    }


def _get_local_model(location: Any) -> str | None:
    """
    Returns the model a dataset's `location`, e.g. `{{ ref('orders') }}`, reads, if it's one of
    the project's own models, not versioned, else None.
    """
    if not isinstance(location, str):
        return None
    text = location.strip()
    if not (text.startswith("{{") and text.endswith("}}")):
        return None
    try:
        call = ast.parse(text[2:-2].strip(), mode="eval").body
    except SyntaxError:
        return None
    if (
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "ref"
        and len(call.args) == 1
        and not call.keywords
        and isinstance(call.args[0], ast.Constant)
        and isinstance(call.args[0].value, str)
    ):
        return call.args[0].value
    return None


def _get_local_name(name: str) -> str:
    """Returns `name`, e.g. `legacy.orders`, without its namespace."""
    prefix = f"{legacy.NAMESPACE}."
    return name.removeprefix(prefix)


def replace_v1_semantics(
    path: Path,
    fragment: dict[str, Any] | None,
    columns: dict[str, list[str]] | None = None,
) -> str | None:
    """
    Replaces the MetricFlow v1 YAML of the schema file at `path` with `fragment`'s objects, in
    memory, and documents `columns` on its models.

    `columns` is: name of a model the file documents -> names of columns to add to it.

    The objects are appended to the file's `knowledge` lists, or its `semantics` lists for the
    collections it declares there, or to a new `knowledge` key at the end of the file. The file is read and written as YAML 1.1, as dbt reads it.

    Returns the file's new text, which keeps the rest of the file, comments, quoting and
    indentation too. Returns None if nothing but its `version` is left.
    """
    from ruamel.yaml import YAML  # noqa: PLC0415 - optional dependency
    from ruamel.yaml.util import load_yaml_guess_indent  # noqa: PLC0415

    text = path.read_text()
    _, indent, sequence_offset = load_yaml_guess_indent(text)
    # ruamel can't guess them for a file without block collections, e.g. one in flow style.
    indent = indent or 2
    sequence_offset = sequence_offset or 0
    yaml = YAML()
    yaml.preserve_quotes = True
    _configure_yaml_1_1(yaml)
    yaml.indent(
        mapping=indent - sequence_offset if sequence_offset else indent,
        sequence=indent,
        offset=sequence_offset,
    )
    document = yaml.load(text)
    if not isinstance(document, dict):
        return text
    for key in (_SEMANTIC_MODELS, _METRICS, _SAVED_QUERIES):
        _delete_key(document, key)
    # A seed's or snapshot's are removed too, as they can't be converted.
    nodes = (node for key in _NODE_KEYS for node in _get_entries(document.get(key)))
    for node in nodes:
        if not (node.get("semantic_model") or node.get(_METRICS)):
            continue
        for key in _MODEL_SEMANTICS_KEYS:
            _delete_key(node, key)
        is_time_spine = isinstance(node.get("time_spine"), dict)
        for column in _get_entries(node.get("columns")):
            for key in _COLUMN_SEMANTICS_KEYS:
                _delete_key(column, key)
            if not is_time_spine:
                _delete_key(column, _GRANULARITY)
    for node in _get_entries(document.get("models")):
        names = (columns or {}).get(str(node.get("name")))
        if names:
            _add_columns(node, names)
    if fragment is not None:
        _add_knowledge(document, _get_knowledge(fragment))
    if not set(document) - {"version"}:
        return None
    return _dump(yaml, document)


def _add_columns(node: Any, names: list[str]) -> None:
    """Appends a column of each of `names` to the round-trip `node`'s `columns`."""
    entries = [{"name": name} for name in names]
    if isinstance(node.get("columns"), list):
        node["columns"].extend(entries)
    else:
        node["columns"] = entries


def _add_knowledge(document: Any, knowledge: dict[str, list[Any]]) -> None:
    """
    Appends `knowledge`'s objects to `document`'s collections, adding what's missing.

    A collection `document` declares under `semantics`, `knowledge`'s deprecated alias, is
    appended to there: dbt rejects a collection declared under both. Other collections go under
    `knowledge`.
    """
    aliased = document.get(_SEMANTICS)
    pending: dict[str, list[Any]] = {}
    for key, objects in knowledge.items():
        if isinstance(aliased, dict) and key in aliased:
            _extend_collection(aliased, key, objects)
        else:
            pending[key] = objects
    if not pending:
        return
    existing = document.get(_KNOWLEDGE)
    if not isinstance(existing, dict):
        document[_KNOWLEDGE] = pending
        # A blank line sets it apart from the key before it.
        document.yaml_set_comment_before_after_key(_KNOWLEDGE, before="\n")
        return
    for key, objects in pending.items():
        _extend_collection(existing, key, objects)


def _extend_collection(root: Any, key: str, objects: list[Any]) -> None:
    """Appends `objects` to `root`'s `key` list, or sets it if `root` has no such list."""
    if isinstance(root.get(key), list):
        root[key].extend(objects)
    else:
        root[key] = objects


def main(argv: list[str] | None = None) -> None:
    """
    Replaces a dbt project's MetricFlow v1 YAML with v2 YAML, in each v1 file and one new file for
    what they share, printing what wasn't converted.
    """
    parser = argparse.ArgumentParser(
        prog="metricflow-serve convert-legacy-yaml", description=main.__doc__
    )
    parser.add_argument(
        "project", type=Path, help="The dbt project's directory, with `dbt_project.yml`."
    )
    parser.add_argument(
        "output",
        type=Path,
        help=(
            "The new schema file for objects several v1 files share, relative to the project's "
            "directory. It must not exist, and must be in a directory the project reads schema "
            "files from, e.g. models/legacy_v2.yml."
        ),
    )
    parser.add_argument(
        "--dialect",
        required=True,
        help="sqlglot's name for the warehouse's dialect, which the v1 SQL is in, e.g. snowflake.",
    )
    args = parser.parse_args(argv)
    project = Path(args.project)
    # A relative output is the project's, as are the paths in `dbt_project.yml`.
    output = project / args.output
    if not (project / "dbt_project.yml").is_file():
        sys.exit(f"`{project}` isn't a dbt project: it has no `dbt_project.yml`")
    try:
        legacy_project = read_project(project)
    except (ImportError, OSError, ValueError) as error:
        sys.exit(f"Can't read the project `{project}`: {error}")
    # Files whose v1 YAML can't be converted, e.g. only saved queries, still get it removed.
    if not legacy_project.files:
        sys.exit(f"`{project}` declares no MetricFlow v1 YAML")
    # dbt never reads a file elsewhere, and the v1 files' converted objects refer to its objects.
    if not _is_in_schema_directory(project, output):
        sys.exit(f"`{output}` isn't in a directory `{project}` reads schema files from")
    if output.suffix not in _YAML_SUFFIXES:
        sys.exit(f"`{output}` isn't a schema file: its name must end in `.yml` or `.yaml`")
    if _is_ignored(project, _load_ignore_spec(project), output):
        sys.exit(f"`{project}`'s `.dbtignore` ignores `{output}`")
    conversion = _PrettyConverter(
        legacy_project.manifest, _BUNDLE, args.dialect, convert_saved_queries=True
    ).convert()
    fragments, columns = use_ref_sources(
        split_fragment(conversion, legacy_project.model_files), legacy_project.documented_models
    )
    query_models, query_warnings = _plan_query_models(legacy_project, conversion, output)
    if None in fragments and output.exists():
        sys.exit(f"`{output}` exists")
    if None in fragments:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(render_schema_file(fragments[None]))
        print(f"Wrote `{output}`")
    # One line each, as a message may quote SQL over several.
    for warning in (
        *legacy_project.warnings,
        *(str(w) for w in conversion.warnings),
        *query_warnings,
    ):
        print("Not converted, and removed: " + " ".join(warning.split()))
    for model in query_models:
        model.sql_path.write_text(model.sql)
        model.schema_path.write_text(model.schema)
        print(f"Wrote `{model.sql_path}` and `{model.schema_path}`, the model of a saved query")
    # Each file as soon as its v1 YAML is converted, so only one is in memory. A failure leaves
    # the project part way, for its version control to restore.
    for path in legacy_project.files:
        text = replace_v1_semantics(path, fragments.get(path), columns.get(path))
        if text is None:
            path.unlink()
            print(f"Deleted `{path}`, which declared nothing but MetricFlow v1 semantics")
        else:
            path.write_text(text)
            print(f"Replaced MetricFlow v1 semantics with v2 in `{path}`")
    for path, models in columns.items():
        if path in legacy_project.files:
            continue
        text = replace_v1_semantics(path, None, models)
        assert text is not None, "it documents models"
        path.write_text(text)
        print(f"Documented the columns MetricFlow v2 reads in `{path}`")


class _Reader:
    """Builds a semantic manifest from schema files, as dbt parses them."""

    def __init__(self) -> None:
        self.semantic_models: list[dict[str, Any]] = []
        self.metrics: list[dict[str, Any]] = []
        self.saved_queries: list[dict[str, Any]] = []
        self.time_spines: list[dict[str, Any]] = []
        self.legacy_time_spines: list[dict[str, Any]] = []
        self.configured_spine_models: set[str] = set()
        self.disabled_models: set[str] = set()
        self.files: list[Path] = []
        self.model_files: dict[str, Path] = {}
        self.query_files: dict[str, Path] = {}
        self.node_names: set[str] = set()
        self.documented_models: dict[str, DocumentedModel] = {}
        self.warnings: list[str] = []

    def read_file(self, path: Path) -> None:
        """Reads the v1 semantics and time spines of the schema file at `path`."""
        document = _load_yaml(path)
        if not isinstance(document, dict):
            return
        declares = False
        for raw in _get_entries(document.get(_SEMANTIC_MODELS)):
            declares = True
            self._read_semantic_model(raw, path)
        for raw in _get_entries(document.get(_METRICS)):
            declares = True
            self._read_metric(raw, path)
        for raw in _get_entries(document.get(_SAVED_QUERIES)):
            declares = True
            self._read_saved_query(raw, path)
        for key in _NODE_KEYS:
            for node in _get_entries(document.get(key)):
                # dbt leaves a disabled model's semantics and time spine out of the manifest.
                enabled = _is_enabled(node)
                self.node_names.add(str(node.get("name")))
                if key == "models" and not enabled:
                    self.disabled_models.add(str(node.get("name")))
                if key == "models" and (node.get("semantic_model") or node.get(_METRICS)):
                    declares = True
                    if enabled:
                        self._read_model_semantics(node, path)
                    else:
                        self._warn(path, f"model '{node.get('name')}'", "it's disabled")
                elif node.get("semantic_model") or node.get(_METRICS):
                    declares = True
                    self._warn(
                        path,
                        f"{key[:-1]} '{node.get('name')}'",
                        "only models declare semantic models and metrics",
                    )
                if key == "models" and enabled and isinstance(node.get("time_spine"), dict):
                    self._read_time_spine(node, path)
                # A version documents its own columns, and `ref('<model>')` reads the latest one.
                if key == "models" and enabled and "versions" not in node:
                    columns = frozenset(
                        str(column.get("name")).lower()
                        for column in _get_entries(node.get("columns"))
                    )
                    self.documented_models.setdefault(
                        str(node.get("name")), DocumentedModel(path, columns)
                    )
        if declares:
            self.files.append(path)

    def drop_disabled_semantic_models(self) -> None:
        """
        Drops the semantic models and time spines of disabled models, and the semantic models'
        measures' metrics, as dbt does.
        """
        # A file read before the one disabling the model may have configured its time spine.
        self.time_spines = [
            spine
            for spine in self.time_spines
            if spine["node_relation"]["alias"] not in self.disabled_models
        ]
        self.configured_spine_models -= self.disabled_models
        dropped_metrics: set[str] = set()
        kept: list[dict[str, Any]] = []
        for model in self.semantic_models:
            alias = model["node_relation"]["alias"]
            if alias not in self.disabled_models:
                kept.append(model)
                continue
            name = model.get("name")
            self._warn(
                self.model_files[str(name)],
                f"semantic model '{name}'",
                f"its model '{alias}' is disabled",
            )
            dropped_metrics.update(
                measure["name"]
                for measure in model["measures"]
                if measure.get("create_metric") is True
            )
        self.semantic_models = kept
        self.metrics = [m for m in self.metrics if m.get("name") not in dropped_metrics]

    def add_legacy_time_spine(self) -> None:
        """Adds the `metricflow_time_spine` model as the day time spine, as dbt does."""
        if _LEGACY_TIME_SPINE in self.configured_spine_models | self.disabled_models:
            return
        self.legacy_time_spines.append(
            {
                "location": _render_ref(f"ref('{_LEGACY_TIME_SPINE}')"),
                "column_name": _LEGACY_TIME_SPINE_COLUMN,
                "grain": "day",
            }
        )

    def get_manifest(self) -> dict[str, Any]:
        """Returns the semantic manifest of the files read."""
        return {
            _SEMANTIC_MODELS: self.semantic_models,
            _METRICS: self.metrics,
            _SAVED_QUERIES: self.saved_queries,
            "project_configuration": {
                "time_spines": self.time_spines,
                "time_spine_table_configurations": self.legacy_time_spines,
            },
        }

    def _read_metric(
        self,
        raw: dict[str, Any],
        path: Path,
        semantic_model: str | None = None,
        agg_time_dimension: str | None = None,
    ) -> None:
        """Reads a metric, in dbt's original YAML, with `type_params`, or its newer YAML."""
        if not _is_enabled(raw):
            self._warn(path, f"metric '{raw.get('name')}'", "it's disabled")
            return
        if "type_params" in raw:
            self.metrics.append(_convert_metric(raw))
            return
        is_simple = str(raw.get("type", "")).lower() == "simple"
        if raw.get("agg") is not None and (semantic_model is None or not is_simple):
            self._warn(
                path,
                f"metric '{raw.get('name')}'",
                "a metric with an `agg` must be a simple metric of a model",
            )
            return
        self.metrics.append(
            _convert_newer_metric(
                raw,
                semantic_model if is_simple else None,
                agg_time_dimension if is_simple else None,
            )
        )

    def _read_model_semantics(self, node: dict[str, Any], path: Path) -> None:
        """Reads the semantic model and metrics a model declares, in dbt's newer YAML."""
        name = str(node.get("name"))
        semantic_model = node.get("semantic_model")
        model_name = name
        config: dict[str, Any] = {}
        if isinstance(semantic_model, dict):
            model_name = str(semantic_model.get("name") or name)
            if semantic_model.get("enabled") is False:
                self._warn(path, f"semantic model '{model_name}'", "it's disabled")
                return
            meta = (semantic_model.get("config") or {}).get("meta")
            if meta is not None:
                config["meta"] = meta
            if semantic_model.get("group") is not None:
                config["group"] = semantic_model["group"]
        if semantic_model:
            columns = list(_get_entries(node.get("columns")))
            derived = node.get("derived_semantics") or {}
            self._read_semantic_model(
                {
                    "name": model_name,
                    "model": f"ref('{name}')",
                    "description": node.get("description") or "",
                    "label": None,
                    "config": config,
                    "defaults": {"agg_time_dimension": node.get("agg_time_dimension")},
                    "primary_entity": node.get("primary_entity"),
                    "entities": [
                        *(e for c in columns if (e := _convert_column_entity(c)) is not None),
                        *(
                            _convert_derived_entity(entity)
                            for entity in _get_entries(derived.get("entities"))
                        ),
                    ],
                    "dimensions": [
                        *(d for c in columns if (d := _convert_column_dimension(c)) is not None),
                        *(
                            _convert_derived_dimension(dimension)
                            for dimension in _get_entries(derived.get("dimensions"))
                        ),
                    ],
                    "measures": [],
                },
                path,
            )
        for metric in _get_entries(node.get(_METRICS)):
            self._read_metric(
                metric,
                path,
                semantic_model=model_name if semantic_model else None,
                agg_time_dimension=node.get("agg_time_dimension"),
            )

    def _read_semantic_model(self, raw: dict[str, Any], path: Path) -> None:
        name = raw.get("name")
        alias = _parse_ref(raw.get("model"))
        if alias is None:
            self._warn(
                path,
                f"semantic model '{name}'",
                f"its `model` must be `ref('<model>')`, not {raw.get('model')!r}",
            )
            return
        if not _is_enabled(raw):
            self._warn(path, f"semantic model '{name}'", "it's disabled")
            return
        # dbt rejects a duplicate, and its dataset could go to only one of the files.
        if str(name) in self.model_files:
            self._warn(
                path,
                f"semantic model '{name}'",
                f"`{self.model_files[str(name)]}` declares one of that name too",
            )
            return
        config = dict(raw.get("config") or {})
        meta = dict(config.get("meta") or {})
        model = {
            **raw,
            "label": raw.get("label"),
            "description": raw.get("description"),
            "config": {**config, "meta": meta},
            "node_relation": {
                "alias": alias,
                "schema_name": None,
                "database": None,
                "relation_name": _render_ref(str(raw["model"])),
            },
            "entities": [
                _convert_element(element, meta) for element in _get_entries(raw.get("entities"))
            ],
            "dimensions": [
                _convert_element(element, meta) for element in _get_entries(raw.get("dimensions"))
            ],
            "measures": [
                _convert_element(element, meta) for element in _get_entries(raw.get("measures"))
            ],
        }
        model.pop("model", None)
        self.semantic_models.append(model)
        self.model_files[str(name)] = path
        # A measure with `create_metric: true` is a simple metric, as dbt parses it.
        for measure in model["measures"]:
            if measure.get("create_metric") is True:
                self.metrics.append(
                    {
                        "name": measure["name"],
                        "label": measure.get("label") or measure["name"],
                        "description": measure.get("description")
                        or f"Metric created from measure {measure['name']}",
                        "type": "simple",
                        "type_params": {
                            "measure": {"name": measure["name"]},
                            "expr": measure.get("expr") or measure["name"],
                        },
                        "filter": None,
                        "config": {"enabled": True, "meta": meta},
                    }
                )

    def _read_saved_query(self, raw: dict[str, Any], path: Path) -> None:
        """Reads a saved query, as dbt parses it, e.g. its exports' config with its own merged in."""
        name = str(raw.get("name"))
        if not _is_enabled(raw):
            self._warn(path, f"saved query '{name}'", "it's disabled")
            return
        if name in self.query_files:
            self._warn(
                path,
                f"saved query '{name}'",
                f"`{self.query_files[name]}` declares one of that name too",
            )
            return
        params = dict(raw.get("query_params") or {})
        config = dict(raw.get("config") or {})
        exports = []
        for export in _get_entries(raw.get("exports")):
            merged = {**config, **(export.get("config") or {})}
            exports.append(
                {
                    "name": export.get("name"),
                    "config": {
                        "export_as": merged.get("export_as") or _DEFAULT_EXPORT_AS,
                        "schema_name": merged.get("schema"),
                        "alias": merged.get("alias"),
                        "database": merged.get("database"),
                    },
                }
            )
        # dbt merges both, each a string or a list, into one sorted set.
        tags: list[str] = []
        for value in (raw.get("tags"), config.get("tags")):
            tags += [value] if isinstance(value, str) else list(value or [])
        self.query_files[name] = path
        self.saved_queries.append(
            {
                "name": name,
                "description": raw.get("description"),
                "label": raw.get("label"),
                "meta": dict(config.get("meta") or {}),
                "tags": sorted({str(tag) for tag in tags}),
                "group": config.get("group"),
                "query_params": {
                    "metrics": list(params.get(_METRICS) or []),
                    "group_by": list(params.get("group_by") or []),
                    "where": _parse_filter(params.get("where")),
                    "order_by": list(params.get("order_by") or []),
                    "limit": params.get("limit"),
                },
                "exports": exports,
            }
        )

    def _read_time_spine(self, node: dict[str, Any], path: Path) -> None:
        name = str(node.get("name"))
        spine = node["time_spine"]
        column_name = spine.get("standard_granularity_column")
        column = next(
            (c for c in _get_entries(node.get("columns")) if c.get("name") == column_name), None
        )
        if column is None or not column.get("granularity"):
            self._warn(
                path,
                f"model '{name}'",
                f"its time spine's column '{column_name}' isn't documented with a `granularity`",
            )
            return
        self.configured_spine_models.add(name)
        self.time_spines.append(
            {
                "node_relation": {
                    "alias": name,
                    "schema_name": None,
                    "database": None,
                    "relation_name": _render_ref(f"ref('{name}')"),
                },
                "primary_column": {
                    "name": column_name,
                    "time_granularity": column["granularity"],
                },
                "custom_granularities": [
                    {"name": custom.get("name"), "column_name": custom.get("column_name")}
                    for custom in _get_entries(spine.get("custom_granularities"))
                ],
            }
        )

    def _warn(self, path: Path, element: str, message: str) -> None:
        self.warnings.append(f"{path}: {element}: {message}")


def _convert_element(element: dict[str, Any], model_meta: dict[str, Any]) -> dict[str, Any]:
    """Returns an entity, dimension or measure as dbt parses it, with its model's meta merged in."""
    config = dict(element.get("config") or {})
    converted = {
        **element,
        "config": {**config, "meta": {**model_meta, **(config.get("meta") or {})}},
    }
    if element.get("expr") is not None:
        converted["expr"] = _convert_text(element.get("expr"))
    return converted


def _convert_metric(raw: dict[str, Any]) -> dict[str, Any]:
    """Returns a metric as dbt parses it, e.g. with its string filters and windows expanded."""
    config = dict(raw.get("config") or {})
    params = dict(raw.get("type_params") or {})
    converted_params: dict[str, Any] = {**params}
    if params.get("measure") is not None:
        converted_params["measure"] = _convert_input(params["measure"])
    for key in ("numerator", "denominator"):
        if params.get(key) is not None:
            converted_params[key] = _convert_input(params[key])
    if params.get("expr") is not None:
        converted_params["expr"] = _convert_text(params.get("expr"))
    if params.get("window") is not None:
        converted_params["window"] = _parse_window(params["window"])
    converted_params["metrics"] = [_convert_input(item) for item in params.get(_METRICS) or []]
    conversion = params.get("conversion_type_params")
    if isinstance(conversion, dict):
        converted_params["conversion_type_params"] = {
            **conversion,
            **{
                key: _convert_input(conversion[key])
                for key in ("base_measure", "conversion_measure")
                if conversion.get(key) is not None
            },
            "window": _parse_window(conversion.get("window")),
        }
    if str(raw.get("type", "")).lower() == "cumulative":
        cumulative = dict(params.get("cumulative_type_params") or {})
        window = cumulative.get("window") or params.get("window")
        converted_params["cumulative_type_params"] = {
            **cumulative,
            "window": _parse_window(window),
            "grain_to_date": cumulative.get("grain_to_date") or params.get("grain_to_date"),
            "period_agg": cumulative.get("period_agg") or _DEFAULT_PERIOD_AGG,
        }
    return {
        **raw,
        "label": raw.get("label") or raw.get("name"),
        "description": raw.get("description"),
        "filter": _parse_filter(raw.get("filter")),
        "config": {**config, "meta": {**(raw.get("meta") or {}), **(config.get("meta") or {})}},
        "type_params": converted_params,
    }


def _convert_newer_metric(
    raw: dict[str, Any], semantic_model: str | None, agg_time_dimension: str | None
) -> dict[str, Any]:
    """
    Returns a metric of dbt's newer YAML, without `type_params`, as dbt parses it, e.g. a simple
    metric's `agg` as its aggregation of `semantic_model`.
    """
    metric_type = str(raw.get("type", "")).lower()
    params: dict[str, Any] = {
        "numerator": _convert_optional_input(raw.get("numerator")),
        "denominator": _convert_optional_input(raw.get("denominator")),
        "expr": _convert_text(raw.get("expr")),
        "window": _parse_window(raw.get("window")),
        "metrics": [_convert_input(item) for item in raw.get("input_metrics") or []],
        "conversion_type_params": None,
        "cumulative_type_params": None,
        "metric_aggregation_params": None,
        "fill_nulls_with": raw.get("fill_nulls_with"),
        "join_to_timespine": bool(raw.get("join_to_timespine")),
        "is_private": bool(raw.get("hidden")),
    }
    if raw.get("agg") is not None:
        percentile_type = str(raw.get("percentile_type") or "").lower()
        non_additive = raw.get("non_additive_dimension")
        params["metric_aggregation_params"] = {
            "semantic_model": semantic_model,
            "agg": raw["agg"],
            "agg_params": {
                "percentile": raw.get("percentile"),
                "use_discrete_percentile": percentile_type == "discrete",
                "use_approximate_percentile": percentile_type == "continuous",
            },
            "agg_time_dimension": raw.get("agg_time_dimension") or agg_time_dimension,
            "non_additive_dimension": (
                {
                    "name": non_additive.get("name"),
                    "window_choice": non_additive.get("window_agg"),
                    "window_groupings": list(non_additive.get("group_by") or []),
                }
                if isinstance(non_additive, dict)
                else None
            ),
        }
    if metric_type == "conversion":
        params["conversion_type_params"] = {
            "base_metric": _convert_optional_input(raw.get("base_metric")),
            "conversion_metric": _convert_optional_input(raw.get("conversion_metric")),
            "entity": raw.get("entity"),
            "calculation": raw.get("calculation") or "conversion_rate",
            "window": _parse_window(raw.get("window")),
            "constant_properties": raw.get("constant_properties"),
        }
    if metric_type == "cumulative":
        params["cumulative_type_params"] = {
            "window": _parse_window(raw.get("window")),
            "grain_to_date": raw.get("grain_to_date"),
            "period_agg": raw.get("period_agg") or _DEFAULT_PERIOD_AGG,
            "metric": _convert_optional_input(raw.get("input_metric")),
        }
    config = dict(raw.get("config") or {})
    return {
        "name": raw.get("name"),
        "label": raw.get("label") or raw.get("name"),
        "description": raw.get("description"),
        "type": raw.get("type"),
        "time_granularity": raw.get("time_granularity"),
        "type_params": params,
        "filter": _parse_filter(raw.get("filter")),
        "config": {**config, "meta": dict(config.get("meta") or {})},
    }


def _convert_column_entity(column: dict[str, Any]) -> dict[str, Any] | None:
    """Returns the entity a column of dbt's newer YAML declares, as dbt parses it, if any."""
    entity = column.get("entity")
    column_meta = _get_column_meta(column)
    if isinstance(entity, str):
        return {
            "name": column.get("name"),
            "type": entity,
            "description": column.get("description") or "",
            "label": None,
            "config": {"meta": column_meta},
        }
    if not isinstance(entity, dict):
        return None
    name = entity.get("name") or column.get("name")
    return {
        "name": name,
        "type": entity.get("type"),
        "description": entity.get("description") or column.get("description") or "",
        "label": entity.get("label"),
        # The column's own name, when the entity has another.
        "expr": column.get("name") if name != column.get("name") else None,
        "config": {"meta": {**column_meta, **((entity.get("config") or {}).get("meta") or {})}},
    }


def _convert_column_dimension(column: dict[str, Any]) -> dict[str, Any] | None:
    """Returns the dimension a column of dbt's newer YAML declares, as dbt parses it, if any."""
    dimension = column.get("dimension")
    column_meta = _get_column_meta(column)
    if isinstance(dimension, str):
        return {
            "name": column.get("name"),
            "type": dimension,
            "description": column.get("description") or "",
            "config": {"meta": column_meta},
        }
    if not isinstance(dimension, dict):
        return None
    name = dimension.get("name") or column.get("name")
    granularity = column.get("granularity")
    validity = dimension.get("validity_params")
    return {
        "name": name,
        "type": dimension.get("type"),
        "description": dimension.get("description") or column.get("description") or "",
        "label": dimension.get("label"),
        "is_partition": bool(dimension.get("is_partition")),
        "type_params": (
            {
                "time_granularity": granularity,
                "validity_params": (
                    {
                        "is_start": bool(validity.get("is_start")),
                        "is_end": bool(validity.get("is_end")),
                    }
                    if isinstance(validity, dict)
                    else None
                ),
            }
            if granularity is not None
            else None
        ),
        # The column's own name, when the dimension has another.
        "expr": column.get("name") if name != column.get("name") else None,
        "config": {"meta": {**column_meta, **((dimension.get("config") or {}).get("meta") or {})}},
    }


def _convert_derived_entity(entity: dict[str, Any]) -> dict[str, Any]:
    """Returns a `derived_semantics` entity of dbt's newer YAML, as dbt parses it."""
    return {
        "name": entity.get("name"),
        "type": entity.get("type"),
        "description": entity.get("description"),
        "label": entity.get("label"),
        "expr": _convert_text(entity.get("expr")),
        "config": {"meta": dict((entity.get("config") or {}).get("meta") or {})},
    }


def _convert_derived_dimension(dimension: dict[str, Any]) -> dict[str, Any]:
    """Returns a `derived_semantics` dimension of dbt's newer YAML, as dbt parses it."""
    granularity = dimension.get("granularity")
    validity = dimension.get("validity_params")
    return {
        "name": dimension.get("name"),
        "type": dimension.get("type"),
        "description": dimension.get("description"),
        "label": dimension.get("label"),
        "is_partition": bool(dimension.get("is_partition")),
        "type_params": (
            {
                "time_granularity": granularity,
                "validity_params": (
                    {
                        "is_start": bool(validity.get("is_start")),
                        "is_end": bool(validity.get("is_end")),
                    }
                    if isinstance(validity, dict)
                    else None
                ),
            }
            if granularity is not None
            else None
        ),
        "expr": _convert_text(dimension.get("expr")),
        "config": {"meta": dict((dimension.get("config") or {}).get("meta") or {})},
    }


def _get_column_meta(column: dict[str, Any]) -> dict[str, Any]:
    """Returns a column's meta, its own merged with its config's, as dbt merges them."""
    return {**(column.get("meta") or {}), **((column.get("config") or {}).get("meta") or {})}


def _convert_optional_input(value: Any) -> dict[str, Any] | None:
    """Returns a metric's input in full, or None for none."""
    return None if value is None else _convert_input(value)


def _convert_input(value: Any) -> dict[str, Any]:
    """Returns a metric's input measure or metric, given by name or in full, in full."""
    if not isinstance(value, dict):
        return {"name": str(value)}
    converted = {**value, "filter": _parse_filter(value.get("filter"))}
    if value.get("offset_window") is not None:
        converted["offset_window"] = _parse_window(value["offset_window"])
    return converted


def _parse_filter(value: Any) -> dict[str, Any] | None:
    """Returns a filter, a string or a list of them, as a where filter intersection."""
    if value is None:
        return None
    filters = value if isinstance(value, list) else [value]
    return {"where_filters": [{"where_sql_template": str(item)} for item in filters]}


def _parse_window(value: Any) -> dict[str, Any] | None:
    """Returns a window such as `7 days` as its count and granularity, or None for none."""
    if value is None:
        return None
    if isinstance(value, dict):
        return value
    parts = str(value).lower().split()
    if len(parts) != 2 or not parts[0].isdigit():
        raise ValueError(f"Invalid window `{value}`: it must be `<count> <granularity>`")
    granularity = parts[1]
    # As dbt parses it: `days` is `day`, but a custom granularity keeps its `s`.
    if granularity.endswith("s") and granularity[:-1] in _STANDARD_GRANULARITIES:
        granularity = granularity[:-1]
    return {"count": int(parts[0]), "granularity": granularity}


def _parse_ref(value: Any) -> str | None:
    """
    Returns the model name a static `ref(...)` names, e.g. `orders` for `ref('orders')` or
    `ref('shop', 'orders', v=2)`, or None if `value` isn't one.
    """
    if not isinstance(value, str):
        return None
    try:
        call = ast.parse(value.strip(), mode="eval").body
    except SyntaxError:
        return None
    if not (
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Name)
        and call.func.id == "ref"
        and 1 <= len(call.args) <= 2
        and all(isinstance(arg, ast.Constant) and isinstance(arg.value, str) for arg in call.args)
    ):
        return None
    last = call.args[-1]
    assert isinstance(last, ast.Constant)
    return str(last.value)


def _render_ref(ref: str) -> str:
    """Returns a `ref(...)` call as the Jinja expression dbt renders to its relation."""
    return "{{ " + ref.strip() + " }}"


def _convert_text(value: Any) -> str | None:
    """
    Returns a scalar YAML value, e.g. the `1` of `expr: 1`, as the SQL text it stands for, or
    None for none.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    return str(value)


def _is_enabled(raw: dict[str, Any]) -> bool:
    """Returns whether `raw`'s schema YAML leaves it enabled: its `config.enabled` isn't false."""
    return (raw.get("config") or {}).get("enabled", True) is not False


def _get_entries(value: Any) -> Iterator[dict[str, Any]]:
    """Yields the mappings of a schema file's list, skipping anything else."""
    if isinstance(value, list):
        for entry in value:
            if isinstance(entry, dict):
                yield entry


def _get_directories(project: Path, config: dict[str, Any]) -> list[Path]:
    """Returns the directories dbt reads schema files from."""
    directories: list[Path] = []
    for key, default in _PATH_KEYS.items():
        for name in config.get(key) or default:
            directory = project / str(name)
            if directory.is_dir() and directory not in directories:
                directories.append(directory)
    return directories


def _is_in_schema_directory(project: Path, path: Path) -> bool:
    """Returns whether `path` is in one of the directories dbt reads `project`'s schema files from."""
    config = _load_yaml(project / "dbt_project.yml")
    resolved = path.resolve()
    return any(
        resolved.is_relative_to(directory.resolve())
        for directory in _get_directories(project, config)
    )


def _find_schema_files(project: Path, config: dict[str, Any], ignored: Any) -> list[Path]:
    """
    Returns the project's schema files, in a stable order, without those `ignored`, the
    `.dbtignore` patterns, matches.
    """
    files: list[Path] = []
    for directory in _get_directories(project, config):
        for path in sorted(directory.rglob("*")):
            if (
                path.is_file()
                and path.suffix in _YAML_SUFFIXES
                and path not in files
                and not _is_ignored(project, ignored, path)
            ):
                files.append(path)
    return files


def _get_model_directories(project: Path, config: dict[str, Any]) -> list[Path]:
    """Returns the directories dbt reads models from."""
    return [project / str(name) for name in config.get("model-paths") or _PATH_KEYS["model-paths"]]


def _find_node_names(project: Path, config: dict[str, Any], ignored: Any) -> set[str]:
    """
    Returns the names of the project's SQL and Python models, CSV seeds and SQL snapshots that
    `ignored`, the `.dbtignore` patterns, doesn't match.
    """
    names = {
        path.stem
        for path in _find_files(project, _get_model_directories(project, config), ignored)
        if path.suffix in _MODEL_SUFFIXES
    }
    seed_directories = [project / str(name) for name in _get_paths(config, "seed-paths")]
    names |= {
        path.stem
        for path in _find_files(project, seed_directories, ignored)
        if path.suffix == ".csv"
    }
    snapshot_directories = [project / str(name) for name in _get_paths(config, "snapshot-paths")]
    for path in _find_files(project, snapshot_directories, ignored):
        if path.suffix == ".sql":
            names |= set(_SNAPSHOT_BLOCK.findall(path.read_text()))
    return names


def _get_paths(config: dict[str, Any], key: str) -> list[Any]:
    """Returns the paths `dbt_project.yml` sets for `key`, e.g. `seed-paths`, or dbt's default."""
    return config.get(key) or _PATH_KEYS[key]


def _find_files(project: Path, directories: list[Path], ignored: Any) -> list[Path]:
    """Returns the files in `directories` that `ignored`, the `.dbtignore` patterns, doesn't match."""
    return [
        path
        for directory in directories
        if directory.is_dir()
        for path in directory.rglob("*")
        if path.is_file() and not _is_ignored(project, ignored, path)
    ]


def _find_legacy_time_spine(project: Path, config: dict[str, Any], ignored: Any) -> bool:
    """
    Returns whether the project has a `metricflow_time_spine` model that `ignored`, the
    `.dbtignore` patterns, doesn't match.
    """
    model_paths = config.get("model-paths") or _PATH_KEYS["model-paths"]
    for name in model_paths:
        directory = project / str(name)
        for suffix in (".sql", ".py"):
            for path in directory.rglob(f"{_LEGACY_TIME_SPINE}{suffix}"):
                if not _is_ignored(project, ignored, path):
                    return True
    return False


def _load_ignore_spec(project: Path) -> Any:
    """
    Returns the patterns of `project`'s `.dbtignore`, as dbt reads them, or None if it has none.
    """
    path = project / ".dbtignore"
    if not path.is_file():
        return None
    try:
        import pathspec  # noqa: PLC0415 - optional dependency
    except ImportError as error:
        raise ImportError(
            "Reading `.dbtignore` requires pathspec, which metricflow-sql's `yaml` and `server` "
            "extras install"
        ) from error
    # dbt's pattern type, which pathspec 1 deprecates for others that differ in edge cases.
    with path.open() as lines, warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        return pathspec.PathSpec.from_lines("gitwildmatch", lines)


def _is_ignored(project: Path, ignored: Any, path: Path) -> bool:
    """
    Returns whether `ignored`, the `.dbtignore` patterns, match `path`.

    dbt matches each file by its path from the project's directory.
    """
    if ignored is None:
        return False
    relative = os.path.relpath(path.resolve(), project.resolve())
    return bool(ignored.match_file(Path(relative).as_posix()))


def _load_yaml(path: Path) -> Any:
    """
    Loads the YAML file at `path`, as YAML 1.1, as dbt reads it.

    Returns the parsed document. Raises `ValueError` for invalid YAML.
    """
    try:
        from ruamel.yaml import YAML  # noqa: PLC0415 - optional dependency
        from ruamel.yaml.error import YAMLError  # noqa: PLC0415
    except ImportError as error:
        raise ImportError(
            "Converting MetricFlow v1 YAML requires ruamel-yaml, which metricflow-sql's `yaml` "
            "and `server` extras install"
        ) from error
    yaml = YAML(typ="safe", pure=True)
    yaml.version = (1, 1)
    try:
        return yaml.load(path.read_text())
    except YAMLError as error:
        raise ValueError(f"Invalid YAML in `{path}`: {error}") from error


def _protect_dataset(dataset: dict[str, Any]) -> dict[str, Any]:
    """Returns `dataset` with its strings kept from Jinja, except its source's location."""
    protected: dict[str, Any] = {}
    for key, value in dataset.items():
        if key == "source" and isinstance(value, dict):
            protected[key] = {
                name: item if name == "location" else _protect_jinja(item)
                for name, item in value.items()
            }
        else:
            protected[key] = _protect_jinja(value)
    return protected


def _protect_jinja(value: Any) -> Any:
    """Returns `value` with each string that looks like Jinja wrapped so dbt keeps it as it is."""
    if isinstance(value, dict):
        return {key: _protect_jinja(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_protect_jinja(item) for item in value]
    if isinstance(value, str) and any(marker in value for marker in _JINJA):
        return "{% raw %}" + value + "{% endraw %}"
    return value


def _represent_str(representer: Any, value: str) -> Any:
    """Returns `value`'s YAML node, a literal block if it has several lines."""
    return representer.represent_scalar(
        "tag:yaml.org,2002:str", value, style="|" if "\n" in value else None
    )


def _delete_key(mapping: Any, key: str) -> None:
    """
    Deletes `key` from the round-trip `mapping`, if it has it.

    Deletes the comment lines just above it too. Keeps the comment lines after its value, which
    describe what comes after it, by moving them to the key before it.
    """
    if key not in mapping:
        return
    keys = list(mapping)
    index = keys.index(key)
    _, _, following = _take_trailing_comment(mapping, key)
    del mapping[key]
    if index == 0:
        return
    previous = keys[index - 1]
    token, own, lines = _take_trailing_comment(mapping, previous)
    if index == len(keys) - 1:
        # What separated the deleted key from the key before it separates nothing now.
        lines = []
    # The comment lines just above the deleted key were about it.
    while lines and lines[-1].lstrip().startswith("#"):
        lines.pop()
    _set_trailing_comment(
        mapping, previous, token, own, _collapse_blank_lines([*lines, *following])
    )


def _get_trailing_slot(container: Any, key: Any) -> tuple[list[Any], int, list[Any]]:
    """
    Returns where ruamel keeps the comment after `container[key]`: the comment slots of its
    deepest last element, and which of them. A flow collection, e.g. `[unique]`, is an element
    of its own, as ruamel keeps the comment after it in its parent's slots.

    Also returns the block sequences on the way to that element, outermost first.
    """
    value = container[key]
    sequences = [container] if _is_block_sequence(container) else []
    if hasattr(value, "ca") and len(value) > 0 and not value.fa.flow_style():
        last = list(value)[-1] if isinstance(value, dict) else len(value) - 1
        slots, slot, inner = _get_trailing_slot(value, last)
        return slots, slot, [*sequences, *inner]
    if isinstance(container, dict):
        return container.ca.items.setdefault(key, [None, None, None, None]), 2, sequences
    return container.ca.items.setdefault(key, [None, None]), 0, sequences


def _is_block_sequence(value: Any) -> bool:
    """Returns whether `value` is a round-trip sequence in block style, e.g. `- a`."""
    return isinstance(value, list) and hasattr(value, "ca") and not value.fa.flow_style()


def _take_trailing_comment(container: Any, key: Any) -> tuple[Any, str, list[str]]:
    """
    Removes the comment after `container[key]`'s value.

    Returns ruamel's comment token, or None if there's none; the comment on the value's own line,
    e.g. `# note`; and the lines after it, blank lines as empty strings.
    """
    slots, slot, sequences = _get_trailing_slot(container, key)
    token = slots[slot]
    slots[slot] = None
    text = str(token.value) if token is not None else ""
    # After a flow collection without a comment on its line, ruamel keeps the lines after it at
    # the end of the innermost block sequence around it.
    if sequences and sequences[-1].ca.end:
        end = sequences[-1].ca.end
        text = (text or "\n") + "".join(str(item.value) for item in end)
        token = token or end[0]
        sequences[-1].ca.end = []
    if token is None:
        return None, "", []
    own, _, following = text.partition("\n")
    return token, own, following.split("\n")[:-1]


def _set_trailing_comment(container: Any, key: Any, token: Any, own: str, lines: list[str]) -> None:
    """
    Sets the comment after `container[key]`'s value, in `token` if there is one, so a comment on
    the value's own line keeps its column.
    """
    from ruamel.yaml.tokens import CommentToken  # noqa: PLC0415 - optional dependency

    if not own and not lines:
        return
    value = own + "\n" + "".join(line + "\n" for line in lines)
    if token is None:
        token = CommentToken(value, _CommentMark(), None)
    else:
        token.value = value
    slots, slot, _ = _get_trailing_slot(container, key)
    slots[slot] = token


class _CommentMark:
    """Where a moved comment starts: ruamel reads only its column, to align a comment it adds."""

    column = 0


def _collapse_blank_lines(lines: list[str]) -> list[str]:
    """Returns `lines` without a blank line right after another."""
    collapsed: list[str] = []
    for line in lines:
        if not line.strip() and collapsed and not collapsed[-1].strip():
            continue
        collapsed.append(line)
    return collapsed


def _dump(yaml: Any, document: dict[str, Any]) -> str:
    stream = io.StringIO()
    yaml.dump(document, stream)
    return stream.getvalue()
