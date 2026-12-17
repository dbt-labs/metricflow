"""Builds a MetricFlow bundle from the semantics a dbt project's YAML declares.

Semantics are declared under a schema file's `semantics` key, and on its models, seeds, snapshots
and source tables:

    models:
      - name: orders
        columns:
          - name: amount
            data_type: numeric
        calculations:
          - name: revenue
            expr: SUM(amount)

      - name: customers
        dataset: true

    knowledge:
      constellations:
        - name: sales
          metrics:
            - name: revenue
              expr: AGG(orders.revenue)

The `knowledge` key's `datasets`, `entities`, `constellations`, `pages`, `policies` and `indexes`,
and a node's dataset fields, are v1 fragment objects (metricflow-sql's `metricflow_sql.schemas.v1`),
with dbt's conveniences:

- A node that sets a dataset's fields - `calculations`, `relationships`, `parameters`,
  `primary_key`, `unique_keys`, `permissions` or `policy` - or `dataset: true`, is a dataset named after it. Its source is the
  node's relation, with its documented columns, and its description is the node's. So for source
  tables: `source('stripe', 'payments')` is the dataset `payments`.
- A node's columns may set a column's `permissions` or `policy`, which also makes it a dataset:
  they restrict who can read the column, so they're never left out.
- A root dataset's `source` may be `ref(...)` or `source(...)` for the same.
- An unquoted `on` key, e.g. a key condition's, is `on` again: dbt reads YAML 1.1, where it's `true`.

Each schema file with semantics becomes one fragment of the bundle, at its path within its
dbt package with a `.json` suffix, e.g. `jaffle_shop/models/schema.json`; MetricFlow merges a
bundle's fragments. The root `fragment.json` declares nothing: its `generation_meta` describes
the dbt invocation that built the bundle. Every fragment names the same bundle, the
dbt project's. Unless `metricflow_convert_legacy` is false, the project's legacy MetricFlow
semantics, its semantic models and metrics, are converted into one more fragment,
`LEGACY_FRAGMENT` (see `metricflow_sql.converters.legacy`), and each thing that can't be converted
is a warning. With the var unset, a conversion that fails is one warning, and leaves them out. A page's
`path` is relative to its schema file, and the bundle carries the file it names, or for a glob,
as dbt's `path:` selector, the `.md` files it matches or that are under a directory it matches.
Semantics' and dataset fields' strings, and pages' files, are rendered with dbt's Jinja, the dbt
package's macros and `doc`, e.g. `{{ order_size('amount') }}`; a `sql` source's SQL isn't, as
its `{{ }}` are its parameters, filled in as it's queried. dbt renders schema files without macros,
so it's kept from rendering nodes' dataset and column fields (see `skip_rendering_dataset_fields`).
"""

from __future__ import annotations

import errno
import io
import json
import logging
import os
import posixpath
import time
import zipfile
from collections.abc import Callable, Iterable
from copy import copy
from importlib import metadata, resources
from pathlib import Path
from typing import Any, cast

import jsonschema
from dbt.artifacts.resources.types import NodeType
from dbt.artifacts.resources.v1.components import RefArgs
from dbt.clients.jinja import get_rendered
from dbt.clients.jinja_static import statically_parse_ref_or_source
from dbt.config.renderer import Keypath
from dbt.config.runtime import RuntimeConfig
from dbt.context.docs import generate_runtime_docs_context
from dbt.context.providers import generate_runtime_macro_context
from dbt.contracts.files import FilePath, ParseFileType, SchemaSourceFile
from dbt.contracts.graph.manifest import Disabled, Manifest
from dbt.contracts.graph.nodes import Macro, ManifestNode, ModelNode, SourceDefinition
from dbt.contracts.graph.semantic_manifest import SemanticManifest
from dbt.exceptions import AmbiguousResourceNameRefError, ParsingError
from dbt.parser.schema_renderer import SchemaYamlRenderer
from dbt_common.events.base_types import EventLevel
from dbt_common.events.functions import fire_event
from dbt_common.events.types import Note
from dbt_common.exceptions import DbtRuntimeError
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify_columns import quote_identifiers

from dbt_metricflow_sql.client import MetricFlowError
from dbt_metricflow_sql.evals_v2.spec import AGENTS_KEY, EVALS_KEY

logger = logging.getLogger(__name__)

GENERATOR_NAME = "dbt-metricflow-sql"

# A page's `path` that isn't a file is a page for each file with this suffix it matches, as
# metricflow-sql's bundle reads it.
MARKDOWN_SUFFIX = ".md"
# The bundle's fragment of nothing but `generation_meta`; schema files' are under their dbt packages.
ROOT_FRAGMENT = "fragment.json"
# The bundle's fragment of the project's legacy MetricFlow semantics, unless
# `metricflow_convert_legacy` is false.
LEGACY_FRAGMENT = "legacy_semantic_manifest.json"
# Converts a legacy semantic manifest into a fragment of the bundle, and what it didn't convert,
# e.g. metricflow-sql's `metricflow-serve convert-legacy`, raising `MetricFlowError` if it can't. The
# callable it's given raises `SemanticsError` for a fragment that isn't valid.
LegacyConverter = Callable[
    [dict[str, Any], Callable[[dict[str, Any]], None]], tuple[dict[str, Any], list[str]]
]

# Keys of a schema file's YAML that hold nodes whose entries may be datasets.
_NODE_KEYS = ("models", "seeds", "snapshots")
# The node types `_NODE_KEYS` declare.
_NODE_TYPES = (NodeType.Model, NodeType.Seed, NodeType.Snapshot)

_KNOWLEDGE_KEY = "knowledge"
# Used by older schema files and retained as the rendering context's macro name.
_SEMANTICS_KEY = "semantics"
# The named collections of objects a schema file's semantics may declare.
_COLLECTIONS = ("datasets", "entities", "constellations", "pages", "policies", "indexes")
# The fields of a dataset that a node may set, making it one; the rest are the node's.
_DATASET_FIELDS = (
    "parameters",
    "key",
    "primary_key",
    "unique_keys",
    "calculations",
    "relationships",
    "permissions",
    "policy",
)
# The fields of a column that a node's column may set, making the node a dataset; the rest, e.g.
# `data_type`, are dbt's.
_COLUMN_FIELDS = ("permissions", "policy")
# A node's flag making it a dataset without setting any of `_DATASET_FIELDS`.
_DATASET_FLAG = "dataset"
# The definitions of dbt's schema file JSON Schema that `_NODE_KEYS` and sources' tables are.
_DBT_NODE_DEFINITIONS = ("ModelProperties", "SeedProperties", "SnapshotProperties", "Tables")
# The definitions of dbt's schema file JSON Schema that their columns are. Not a model version's
# columns: only a node's own columns carry `_COLUMN_FIELDS`.
_DBT_COLUMN_DEFINITIONS = ("ColumnProperties",)

Files = dict[str, bytes]

# A `sql` source's SQL is a template of its parameters, rendered as it's queried.
_UNRENDERED_KEY = "sql"

# Fixed timestamp for archive entries, so equal bundles produce identical archives.
_ZIP_DATE_TIME = (1980, 1, 1, 0, 0, 0)


class SemanticsError(ValueError):
    """Invalid semantics in a schema file."""


def declare_keys(model_configs: tuple[str, ...]) -> None:
    """
    Declares the semantics' keys, and the `model_configs` keys, in dbt's JSON Schema for schema
    files and configs, so dbt, which validates them against it on some adapters, doesn't warn of
    each as a custom key; typos still warn. The semantics' values are validated as the bundle's
    fragments. dbt before 1.10 doesn't validate them, and may have no schema.
    """
    try:
        from dbt.jsonschemas.jsonschemas import resources_schema  # noqa: PLC0415
    except ImportError:
        return
    # The schema dbt validates against, which it loads once.
    schema = resources_schema()
    properties = schema.setdefault("properties", {})
    properties.setdefault(_KNOWLEDGE_KEY, {})
    # Read and checked by `dbt_metricflow_sql.evals.parse`.
    for key in (AGENTS_KEY, EVALS_KEY):
        properties.setdefault(key, {})
    properties.setdefault(_SEMANTICS_KEY, {}).setdefault("deprecated", True)
    definitions = schema.get("definitions", {})
    for names, fields in (
        (_DBT_NODE_DEFINITIONS, (*_DATASET_FIELDS, _DATASET_FLAG)),
        (_DBT_COLUMN_DEFINITIONS, _COLUMN_FIELDS),
    ):
        for name in names:
            definition = definitions.get(name)
            if definition is not None:
                for field in fields:
                    definition.setdefault("properties", {}).setdefault(field, {})
    model_config = schema.get("definitions", {}).get("ModelConfig")
    if model_config is not None:
        for key in model_configs:
            model_config.setdefault("properties", {}).setdefault(key, {"type": "boolean"})


# dbt's own, which `_should_render_keypath` defers to.
_dbt_should_render_keypath = SchemaYamlRenderer.should_render_keypath


def skip_rendering_dataset_fields() -> None:
    """
    Has dbt leave nodes' and source tables' dataset fields, and their columns' `_COLUMN_FIELDS`,
    unrendered, as it does descriptions: it renders schema files without macros, so the bundle
    renders them, with.
    """
    SchemaYamlRenderer.should_render_keypath = _should_render_keypath  # ty: ignore[invalid-assignment]


def _should_render_keypath(renderer: SchemaYamlRenderer, keypath: Keypath) -> bool:
    # A source's keypaths are within it, e.g. `("tables", 0, "calculations")`.
    fields = keypath[2:] if renderer.key == "sources" and keypath[:1] == ("tables",) else keypath
    if fields and fields[0] in _DATASET_FIELDS:
        return False
    # A column's are within it, e.g. `("columns", 0, "permissions")`.
    if len(fields) >= 3 and fields[0] == "columns" and fields[2] in _COLUMN_FIELDS:
        return False
    return _dbt_should_render_keypath(renderer, keypath)


def build_bundle(
    manifest: Manifest,
    config: RuntimeConfig,
    convert_legacy: LegacyConverter | None = None,
    legacy_failure_warns: bool = False,
) -> Files:
    """
    The bundle's files by path: one fragment per schema file declaring semantics, the files its
    pages reference, `LEGACY_FRAGMENT` with `convert_legacy`, and `ROOT_FRAGMENT`. Empty if
    there are no semantics. With `legacy_failure_warns`, a conversion that fails is a warning,
    leaving `LEGACY_FRAGMENT` out; otherwise it's an error.

    The fragments' SQL is in the dialect of `config`'s warehouse. Raises `SemanticsError` for
    semantics that don't make a valid fragment, or don't render, naming the schema file.
    """
    builder = _Builder(manifest, config)
    files: Files = {}
    fragments: list[str] = []
    for source_file in sorted(_schema_files(manifest), key=lambda f: f.file_id):
        built = builder.build(source_file)
        files.update(built)
        package = source_file.project_name
        assert package is not None
        fragment = (
            package + "/" + posixpath.splitext(source_file.path.original_file_path)[0] + ".json"
        )
        if fragment in built:
            fragments.append(fragment)
    if convert_legacy is not None:
        legacy = builder.legacy(convert_legacy, legacy_failure_warns)
        files.update(legacy)
        if LEGACY_FRAGMENT in legacy:
            fragments.append(LEGACY_FRAGMENT)
    builder.omit_disabled_document_indexes(files, fragments)
    if files:
        files[ROOT_FRAGMENT] = builder.root()
    return files


def zip_bundle(files: Files) -> bytes:
    """`files` as the zip archive that MetricFlow's bundle API takes, in a fixed order."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(files):
            info = zipfile.ZipInfo(path, date_time=_ZIP_DATE_TIME)
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, files[path])
    return buffer.getvalue()


def write_bundle(files: Files, directory: Path) -> None:
    """
    Replaces what's in `directory`, creating it if needed, with `files`.

    It removes only what isn't in `files`, and writes only the files whose content changed, rather
    than emptying the directory and writing it again. On Windows another program, e.g. a virus
    scanner, a search indexer or a sync client, often opens a file just after it's written; until it
    lets go, the file can't be removed, nor its name reused. So each removal and write is also
    retried for a while before it fails.
    """
    directory.mkdir(parents=True, exist_ok=True)
    wanted = {directory / path for path in files}
    # Every wanted file's directories, up to `directory`, which stay.
    parents = {parent for file in wanted for parent in file.parents}
    # Deepest first, so a directory is emptied before it's removed.
    for existing in sorted(directory.rglob("*"), reverse=True):
        if existing.is_dir() and not existing.is_symlink():
            if existing not in parents:
                _retry_on_windows_lock(existing.rmdir)
        elif existing not in wanted:
            _retry_on_windows_lock(existing.unlink)
    for path, content in files.items():
        file = directory / path
        try:
            if file.read_bytes() == content:
                continue
        except OSError:
            pass
        file.parent.mkdir(parents=True, exist_ok=True)
        _retry_on_windows_lock(lambda file=file, content=content: file.write_bytes(content))


# How long a removal or write in the bundle's directory is retried before it fails, and how long it
# waits between tries.
_LOCK_RETRY_SECONDS = 5.0
_LOCK_RETRY_INTERVAL_SECONDS = 0.1
_WINDOWS = os.name == "nt"


def _retry_on_windows_lock(action: Callable[[], object]) -> None:
    """
    Runs `action`, retrying it for up to `_LOCK_RETRY_SECONDS` while it fails as a file another
    program holds open fails on Windows: `PermissionError`, or for a directory whose files are still
    being removed, not being empty. Elsewhere, and once the time is up, the error is raised.
    """
    deadline = time.monotonic() + _LOCK_RETRY_SECONDS
    while True:
        try:
            action()
            return
        except OSError as error:
            locked = isinstance(error, PermissionError) or error.errno == errno.ENOTEMPTY
            if not _WINDOWS or not locked or time.monotonic() >= deadline:
                raise
        time.sleep(_LOCK_RETRY_INTERVAL_SECONDS)


def _schema_files(manifest: Manifest) -> list[SchemaSourceFile]:
    return [
        cast(SchemaSourceFile, source_file)
        for source_file in manifest.files.values()
        if source_file.parse_file_type == ParseFileType.Schema
    ]


def _validator() -> jsonschema.protocols.Validator:
    assert __package__ is not None, "imported as part of its package"
    schema = json.loads(
        resources.files(__package__).joinpath("fragment.schema.json").read_text(encoding="utf-8")
    )
    return jsonschema.validators.validator_for(schema)(schema)


class _Builder:
    def __init__(self, manifest: Manifest, config: RuntimeConfig) -> None:
        self.manifest = manifest
        self.config = config
        self.dialect = config.credentials.type
        # By dbt package, as each renders with its own macros first.
        self.contexts: dict[str, dict[str, Any]] = {}
        # The bundle is named for the root project, whichever dbt package a schema file is from.
        project_name = manifest.metadata.project_name
        assert project_name is not None, "set on a parsed manifest"
        self.root_project = project_name
        self.generation_meta = {
            key: value
            for key, value in {
                "generator_name": GENERATOR_NAME,
                "generator_version": metadata.version(GENERATOR_NAME),
                "generated_at": manifest.metadata.generated_at.isoformat(),
                "env": config.target_name,
                "invocation_id": manifest.metadata.invocation_id,
            }.items()
            if value is not None
        }
        self.validator = _validator()
        # The nodes `_NODE_KEYS` declare, by package and name: for a versioned model, its latest.
        self.nodes: dict[tuple[str, str], ManifestNode] = {}
        for node in manifest.nodes.values():
            if node.resource_type not in _NODE_TYPES:
                continue
            if node.resource_type == NodeType.Model:
                model: ModelNode = node
                if model.version is not None and model.version != model.latest_version:
                    continue
            self.nodes[(node.package_name, node.name)] = node
        # Source tables by package, source and table name.
        self.sources: dict[tuple[str, str, str], SourceDefinition] = {
            (source.package_name, source.source_name, source.name): source
            for source in manifest.sources.values()
        }

    def omit_disabled_document_indexes(self, files: Files, fragments: list[str]) -> None:
        """Omit indexes for disabled model datasets, after all fragments are known."""
        disabled = {
            (node.package_name, node.name)
            for nodes in self.manifest.disabled.values()
            for node in nodes
            if node.resource_type in _NODE_TYPES
        }
        disabled_names: set[str] = set()
        for source_file in _schema_files(self.manifest):
            for key in _NODE_KEYS:
                for entry in _entries(source_file.dfy.get(key)):
                    name = entry.get("name")
                    if (
                        not isinstance(name, str)
                        or (source_file.project_name, name) not in disabled
                    ):
                        continue
                    if (
                        entry.get(_DATASET_FLAG) is True
                        or any(field in entry for field in _DATASET_FIELDS)
                        or any(
                            field in column
                            for column in _entries(entry.get("columns"))
                            for field in _COLUMN_FIELDS
                        )
                    ):
                        disabled_names.add(name)
        if not disabled_names:
            return
        documents = {path: json.loads(files[path]) for path in fragments}
        if not any(document.get("indexes") for document in documents.values()):
            return
        dialect = Dialect.get_or_raise(self.dialect)
        dialects = {
            name: copy(Dialect.get_or_raise(name))
            for name in {document["dialect"] for document in documents.values()}
        }
        for fragment_dialect in dialects.values():
            fragment_dialect.normalization_strategy = dialect.normalization_strategy
        disabled_datasets = {_dataset_name(name, dialect) for name in disabled_names}
        active_datasets = {
            _dataset_name(dataset["name"], dialects[document["dialect"]])
            for document in documents.values()
            for dataset in document.get("datasets", [])
        }
        # An active definition in any fragment wins: dataset names are bundle-wide.
        disabled_datasets -= active_datasets
        for path, document in documents.items():
            indexes = document.get("indexes")
            if not isinstance(indexes, list):
                continue
            remaining = [
                index
                for index in indexes
                if index.get("type") != "document_index"
                or _dataset_name(index["source"], dialects[document["dialect"]])
                not in disabled_datasets
            ]
            if len(remaining) != len(indexes):
                document["indexes"] = remaining
                files[path] = _json(document)

    def root(self) -> bytes:
        """`ROOT_FRAGMENT`: the bundle's `generation_meta`."""
        document = {
            "schema_version": "v1",
            "bundle": self.root_project,
            "dialect": self.dialect,
            "generation_meta": self.generation_meta,
        }
        self._validate(document)
        return _json(document)

    def legacy(self, convert: LegacyConverter, failure_warns: bool = False) -> Files:
        """
        `LEGACY_FRAGMENT`, of the project's legacy semantic models and metrics, if it has any,
        warning of each thing that can't be converted. Raises `MetricFlowError` or
        `SemanticsError` if the conversion fails, or with `failure_warns`, warns and returns none.
        """
        # As dbt writes `semantic_manifest.json`.
        semantic_manifest = json.loads(
            SemanticManifest(self.manifest)._get_pydantic_semantic_manifest().json()  # noqa: SLF001
        )
        if not semantic_manifest.get("semantic_models") and not semantic_manifest.get("metrics"):
            return {}

        def check(fragment: dict[str, Any]) -> None:
            try:
                self._validate(fragment)
            except SemanticsError as error:
                raise SemanticsError(f"Invalid legacy semantics: {error}") from error

        try:
            fragment, warnings = convert(semantic_manifest, check)
        except (MetricFlowError, SemanticsError) as error:
            if not failure_warns:
                raise
            reason = str(error).rstrip(".")
            fire_event(
                Note(
                    msg="MetricFlow couldn't convert the project's MetricFlow v1 semantics, so "
                    f"MetricFlow v2 leaves them out: {reason}. Set the `metricflow_convert_legacy` "
                    "var to false to stop converting them."
                ),
                level=EventLevel.WARN,
            )
            return {}
        for warning in warnings:
            fire_event(
                Note(msg=f"MetricFlow: legacy {warning} (not converted)"), level=EventLevel.WARN
            )
        return {LEGACY_FRAGMENT: _json(fragment)}

    def build(self, source_file: SchemaSourceFile) -> Files:
        """The bundle files for `source_file`, if it declares semantics."""
        path = source_file.path.original_file_path
        try:
            return self._build(source_file)
        except SemanticsError as error:
            raise SemanticsError(f"Invalid semantics in `{path}`: {error}") from error

    def _build(self, source_file: SchemaSourceFile) -> Files:
        yaml = source_file.dfy
        package = source_file.project_name
        assert package is not None, "set on the files of a parsed manifest"
        relation_datasets = [
            (relation, self._render(fields, package), self._render(columns, package))
            for relation, fields, columns in self._relation_datasets(yaml, package)
        ]
        if _SEMANTICS_KEY in yaml:
            path = source_file.path.original_file_path
            # Keep existing projects working with dbt's --warn-error.
            fire_event(
                Note(
                    msg=f"MetricFlow: `{_SEMANTICS_KEY}` is deprecated in `{path}`. "
                    f"Rename it to `{_KNOWLEDGE_KEY}`."
                )
            )
        collections, roots = _collections(yaml)
        semantics = self._render(collections, package)
        if not relation_datasets and not semantics:
            return {}

        document: dict[str, Any] = {
            "schema_version": "v1",
            "bundle": self.root_project,
            "dialect": self.dialect,
        }
        files: Files = {}
        # Values that aren't lists pass through, for the fragment's validation to report.
        datasets = declared = semantics.get("datasets")
        if datasets is None or type(datasets) is list:
            datasets = [
                self._dataset(
                    dataset, package, f"{roots['datasets']}.datasets.{_member_name(dataset, index)}"
                )
                for index, dataset in enumerate(datasets or [])
            ] + [
                self._relation_dataset(relation, fields, columns)
                for relation, fields, columns in relation_datasets
            ]
        if datasets or type(datasets) is not list:
            document["datasets"] = datasets
        if "entities" in semantics:
            entities = semantics["entities"]
            document["entities"] = (
                [_with_on(entity, "sources") for entity in entities]
                if type(entities) is list
                else entities
            )
        for key in ("constellations", "pages", "policies", "indexes"):
            if key in semantics:
                document[key] = semantics[key]
        for page in _entries(semantics.get("pages")):
            if type(page.get("path")) is str:
                files.update(self._page_files(source_file, page["path"], package))

        self._validate(document, len(declared) if type(declared) is list else 0, roots)
        fragment_path = posixpath.splitext(source_file.path.original_file_path)[0] + ".json"
        files[f"{package}/{fragment_path}"] = _json(document)
        return files

    def _render(self, value: Any, package: str) -> Any:
        """`value`, with its strings rendered with dbt's context and `package`'s macros."""
        if type(value) is dict:
            return {
                key: item if key == _UNRENDERED_KEY else self._render(item, package)
                for key, item in value.items()
            }
        if type(value) is list:
            return [self._render(item, package) for item in value]
        if type(value) is not str:
            return value
        try:
            return get_rendered(value, self._context(package))
        # Any of dbt's, e.g. a missing `env_var`, or a query, as there's no connection yet.
        except DbtRuntimeError as error:
            raise SemanticsError(error.msg) from error

    def _context(self, package: str) -> dict[str, Any]:
        context = self.contexts.get(package)
        if context is None:
            # dbt renders with macros in the context of a macro being run, so this one stands for
            # the semantics.
            macro = Macro(
                name=_SEMANTICS_KEY,
                resource_type=NodeType.Macro,
                package_name=package,
                path="",
                original_file_path="",
                unique_id=f"macro.{package}.{_SEMANTICS_KEY}",
                macro_sql="",
            )
            context = generate_runtime_macro_context(macro, self.config, self.manifest, package)
            # dbt has `doc` only in its context for descriptions, which has no macros.
            docs = generate_runtime_docs_context(self.config, macro, self.manifest, package)
            context["doc"] = docs["doc"]
            self.contexts[package] = context
        return context

    def _dataset(self, dataset: Any, package: str, where: str) -> Any:
        """`dataset`, with a `ref(...)` or `source(...)` source resolved and its key's `on` keys
        restored; the rest validates as it is."""
        dataset = _with_key_conditions(dataset)
        if type(dataset) is not dict or type(dataset.get("source")) is not str:
            return dataset
        source = self._relation_source(dataset["source"], package, f"{where}.source")
        return {**dataset, "source": source}

    def _relation_datasets(
        self, yaml: dict[str, Any], package: str
    ) -> list[tuple[ManifestNode | SourceDefinition, dict[str, Any], dict[str, dict[str, Any]]]]:
        """
        The nodes and source tables `yaml` makes datasets, with the dataset fields each sets, and
        the `_COLUMN_FIELDS` each of its columns sets, by column name. Disabled ones, e.g. by
        `enabled: false`, aren't part of the project, so aren't datasets.
        """
        entries: list[tuple[ManifestNode | SourceDefinition | None, dict[str, Any], str]] = []
        for key in _NODE_KEYS:
            for entry in _entries(yaml.get(key)):
                name = str(entry.get("name"))
                entries.append((self.nodes.get((package, name)), entry, name))
        for source in _entries(yaml.get("sources")):
            for table in _entries(source.get("tables")):
                source_name, name = str(source.get("name")), str(table.get("name"))
                entries.append(
                    (self.sources.get((package, source_name, name)), table, f"{source_name}.{name}")
                )
        found: list[
            tuple[ManifestNode | SourceDefinition, dict[str, Any], dict[str, dict[str, Any]]]
        ] = []
        for relation, entry, where in entries:
            flag = entry.get(_DATASET_FLAG, False)
            if type(flag) is not bool:
                raise SemanticsError(f"`{where}.{_DATASET_FLAG}` must be true or false")
            fields = {field: entry[field] for field in _DATASET_FIELDS if field in entry}
            fields = _with_key_conditions(fields)
            columns = {
                str(column.get("name")): {
                    field: column[field] for field in _COLUMN_FIELDS if field in column
                }
                for column in _entries(entry.get("columns"))
                if any(field in column for field in _COLUMN_FIELDS)
            }
            if relation is not None and (flag or fields or columns):
                found.append((relation, fields, columns))
        return found

    @staticmethod
    def _relation_dataset(
        relation: ManifestNode | SourceDefinition,
        fields: dict[str, Any],
        columns: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        dataset = {"name": relation.name, **fields, "source": _source(relation, columns)}
        if relation.description:
            dataset["description"] = relation.description
        return dataset

    def _relation_source(self, value: str, package: str, where: str) -> dict[str, Any]:
        """The source of the node `value`, a `ref(...)` or `source(...)`, names from `package`."""
        try:
            reference = statically_parse_ref_or_source(value)
        except ParsingError:
            raise SemanticsError(
                f"`{where}` must be `ref(...)`, `source('<source>', '<table>')`, or a mapping, "
                f"not `{value}`"
            ) from None
        current_project = self.manifest.metadata.project_name
        assert current_project is not None, "set on a parsed manifest"
        relation: ManifestNode | SourceDefinition | Disabled[Any] | None
        try:
            # dbt's union of the two, which only `isinstance` tells apart.
            if isinstance(reference, RefArgs):
                relation = self.manifest.resolve_ref(
                    # The node referencing it, which only ambiguity errors name.
                    None,  # ty: ignore[invalid-argument-type]
                    reference.name,
                    reference.package,
                    reference.version,
                    current_project,
                    package,
                )
            else:
                source_name, table_name = reference
                relation = self.manifest.resolve_source(
                    source_name, table_name, current_project, package
                )
        except AmbiguousResourceNameRefError as error:
            raise SemanticsError(f"`{where}`: {error.msg}") from error
        if relation is None or isinstance(relation, Disabled):
            raise SemanticsError(f"`{where}`: `{value}` doesn't name a node of the project")
        return _source(relation)

    def _page_files(self, source_file: SchemaSourceFile, path: str, package: str) -> Files:
        """
        The file a page's `path` names, or for a glob, as dbt's `path:` selector, the markdown
        files it matches, or that are under a directory it matches.
        """
        # Relative to the schema file, as the bundle resolves it relative to its fragment.
        relative = posixpath.normpath(
            posixpath.join(posixpath.dirname(source_file.path.original_file_path), path)
        )
        if relative == ".." or relative.startswith("../") or posixpath.isabs(relative):
            raise SemanticsError(f"Page at `{path}`: it's outside the project")
        root = Path(cast(FilePath, source_file.path).project_root)
        if (root / relative).is_file():
            markdown = [root / relative]
        else:
            matches: set[Path] = set()
            for match in [root] if relative == "." else root.glob(relative):
                if match.is_dir():
                    matches.update(match.rglob(f"*{MARKDOWN_SUFFIX}"))
                elif match.name.endswith(MARKDOWN_SUFFIX):
                    matches.add(match)
            # As a bundle skips hidden files, e.g. `.git`, so does a page's glob.
            markdown = sorted(
                file
                for file in matches
                if file.is_file()
                and not any(part.startswith(".") for part in file.relative_to(root).parts)
            )
            if not markdown:
                raise SemanticsError(f"Page at `{path}`: it matches no markdown files")
        files: Files = {}
        for file in markdown:
            try:
                text = self._render(file.read_text(encoding="utf-8"), package)
            except SemanticsError as error:
                raise SemanticsError(f"Page at `{path}`: {error}") from error
            files[f"{package}/{file.relative_to(root).as_posix()}"] = text.encode()
        return files

    def _validate(
        self,
        document: dict[str, Any],
        declared_datasets: int = 0,
        roots: dict[str, str] | None = None,
    ) -> None:
        """
        Raises `SemanticsError` if `document` isn't a valid fragment, naming where.

        `roots` gives each collection its spelling in the schema file, e.g.
        `knowledge.datasets.plans.source`. Datasets after the first `declared_datasets` come
        from dbt nodes, e.g. `datasets.orders.calculations.revenue`.
        """
        error = jsonschema.exceptions.best_match(self.validator.iter_errors(document))
        if error is None:
            return
        path = list(error.absolute_path)
        parts = _location(document, path)
        of_node = path[:1] == ["datasets"] and len(path) > 1 and type(path[1]) is int
        if roots and parts and parts[0] in roots and not (of_node and path[1] >= declared_datasets):
            parts.insert(0, roots[parts[0]])
        location = ".".join(parts)
        raise SemanticsError(f"at `{location}`: {error.message}" if location else error.message)


def _collections(yaml: dict[str, Any]) -> tuple[dict[str, Any], dict[str, str]]:
    """Collect the declarations and remember each collection's original top-level key."""
    collections: dict[str, Any] = {}
    roots: dict[str, str] = {}
    for root in (_KNOWLEDGE_KEY, _SEMANTICS_KEY):
        section = yaml.get(root)
        if section is None:
            continue
        if type(section) is not dict:
            raise SemanticsError(f"`{root}` must be a mapping")
        for name, value in section.items():
            if name not in _COLLECTIONS:
                raise SemanticsError(f"`{root}.{name}` isn't one of {', '.join(_COLLECTIONS)}")
            if name in collections:
                raise SemanticsError(
                    f"`{root}.{name}` and `{roots[name]}.{name}` are both declared. "
                    f"Move the declarations into `{_KNOWLEDGE_KEY}.{name}`."
                )
            collections[name] = value
            roots[name] = root
    return collections, roots


def _dataset_name(name: str, dialect: Dialect) -> exp.Table:
    """Match the bundle loader's dataset names without importing the sidecar."""
    table = exp.to_table(name, dialect=dialect)
    if not table.db:
        table = exp.table_(table.this, db=exp.to_identifier("public"))
    return quote_identifiers(normalize_identifiers(table, dialect=dialect), dialect=dialect)


def _json(document: dict[str, Any]) -> bytes:
    return (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()


def _source(
    relation: ManifestNode | SourceDefinition,
    column_fields: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """
    The dataset source for a dbt relation, with its documented columns, and their fields by name
    from `column_fields`, e.g. `permissions`, which dbt doesn't keep.
    """
    if relation.relation_name is None:
        raise SemanticsError(f"`{relation.name}` has no relation, e.g. as an ephemeral model")
    columns = [
        {"name": column.name}
        | {
            key: value
            for key, value in {
                "datatype": column.data_type,
                "description": column.description,
            }.items()
            if value
        }
        | (column_fields or {}).get(column.name, {})
        for column in relation.columns.values()
    ]
    return {"location": relation.relation_name, "columns": columns}


def _with_key_conditions(dataset: Any) -> Any:
    dataset = _with_on(_with_on(dataset, "key"), "primary_key")
    if type(dataset) is not dict or type(dataset.get("unique_keys")) is not list:
        return dataset
    return {
        **dataset,
        "unique_keys": [
            [_restore_on(part) for part in key] if type(key) is list else key
            for key in dataset["unique_keys"]
        ],
    }


def _with_on(value: Any, key: str) -> Any:
    """
    `value`, with the `on` keys of the mappings in its list `key` restored, e.g. an entity's
    `sources` or a dataset's `key` conditions: dbt reads YAML 1.1, where an unquoted `on` is the
    boolean `true`, e.g. `{on: customer_id = :id}` reads as `{True: "customer_id = :id"}`. The
    rest validates as it is.
    """
    if type(value) is not dict or type(value.get(key)) is not list:
        return value
    return {**value, key: [_restore_on(item) for item in value[key]]}


def _restore_on(item: Any) -> Any:
    if type(item) is not dict or True not in item:
        return item
    return {"on" if key is True else key: value for key, value in item.items()}


def _member_name(member: Any, index: int) -> str:
    """How errors name a member of a named collection: by its name, e.g. a constellation's
    `sales`, a source's dataset, a fact's alias or dataset, or else by its index."""
    if type(member) is dict:
        for key in ("name", "alias", "dataset", "role"):
            if type(member.get(key)) is str:
                return str(member[key])
    return str(index)


def _location(document: Any, path: Iterable[str | int]) -> list[str]:
    """
    The parts of a JSON path into `document`, with members of lists named as `_member_name`
    does, e.g. `constellations.sales.metrics.revenue` for `constellations.0.metrics.0`.
    """
    parts: list[str] = []
    node = document
    for part in path:
        if type(part) is int and type(node) is list:
            parts.append(_member_name(node[part], part))
            node = node[part]
        else:
            parts.append(str(part))
            node = node.get(part) if type(node) is dict else None
    return parts


def _entries(value: Any) -> list[dict[str, Any]]:
    """The mappings of a list of YAML entries, e.g. a schema file's `models`; dbt, or the
    fragment's validation, reports the rest."""
    return [entry for entry in value if type(entry) is dict] if type(value) is list else []
