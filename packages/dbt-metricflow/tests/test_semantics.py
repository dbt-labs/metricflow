"""`dbt parse` builds the bundle of the semantics a project's YAML declares."""

from __future__ import annotations

import errno
import json
import logging
import os
from importlib import metadata
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from metricflow_sql.objects.dataset import Calculation
from metricflow_sql.objects.document_index import DocumentIndex
from metricflow_sql.schemas import generate
from metricflow_sql.schemas.bundle import Bundle, bundle_name, load_bundle
from tests.utils import copy_project, invoke

if TYPE_CHECKING:
    from dbt.config.runtime import RuntimeConfig
    from dbt.contracts.graph.manifest import Manifest

# dbt and the plugin are only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
plugin = pytest.importorskip("dbt_metricflow_sql")
semantics = pytest.importorskip("dbt_metricflow_sql.semantics")

logger = logging.getLogger(__name__)


def _parse(project: Path) -> Any:
    return invoke(project, "parse")


def _bundle(project: Path) -> Bundle:
    return Bundle.from_directory(project / "target" / "metricflow")


def _document_indexes(project: Path) -> list[DocumentIndex]:
    return [obj for obj in load_bundle(_bundle(project)) if isinstance(obj, DocumentIndex)]


def _document(project: Path, path: str = "shop/models/schema.json") -> dict[str, Any]:
    document: dict[str, Any] = json.loads(_bundle(project).files[path])
    return document


def _member(collection: list[dict[str, Any]], name: str) -> dict[str, Any]:
    """The member of a fragment's named collection named `name`."""
    (member,) = (member for member in collection if member["name"] == name)
    return member


def test_renaming_semantics_preserves_bundle_and_removes_the_notice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    schema = project / "models" / "schema.yml"
    knowledge = schema.read_text()
    schema.write_text(knowledge.replace("\nknowledge:\n", "\nsemantics:\n", 1))

    legacy = invoke(project, "parse", "--warn-error")
    assert legacy.success, legacy.exception
    notice = "`semantics` is deprecated in `models/schema.yml`. Rename it to `knowledge`."
    assert notice in capsys.readouterr().out
    legacy_sha = _bundle(project).sha()

    schema.write_text(knowledge)
    current = _parse(project)
    assert current.success, current.exception
    assert notice not in capsys.readouterr().out
    assert _bundle(project).sha() == legacy_sha


def test_a_file_can_use_both_keys_for_different_collections(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "search.yml").write_text(
        "semantics:\n  datasets:\n    - name: indexed_customers\n"
        "      source: ref('customers')\n      key: [customer_id]\n"
        "knowledge:\n  indexes:\n    - type: document_index\n"
        "      source: indexed_customers\n      title: plan\n      content: plan\n      url: plan\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    (index,) = _document_indexes(project)
    assert index.dataset.name == "indexed_customers"
    assert index.document_id is None


def test_vendored_schema_matches_metricflow_sql() -> None:
    vendored = Path(plugin.__file__).parent / "fragment.schema.json"
    assert vendored.read_text() == generate.ARTIFACT.read_text(), (
        "run `task mfsql:generate-jsonschema`"
    )


def test_parse_builds_bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    # Only this copy needs an unquoted entity source key. A boolean key in the shared
    # project prevents dbt from reading its partial parse cache on the next invocation.
    schema = project / "models" / "schema.yml"
    text = schema.read_text()
    assert '"on":' in text
    schema.write_text(text.replace('"on":', "on:"))

    result = _parse(project)

    assert result.success, result.exception
    bundle = _bundle(project)
    assert sorted(bundle.files) == [
        "fragment.json",
        "shop/models/sales.md",
        "shop/models/schema.json",
    ]
    # The root fragment describes the bundle's generation, which the others don't repeat.
    root = _document(project, "fragment.json")
    assert root["generation_meta"]["env"] == "dev"
    assert "project_name" not in root["generation_meta"]
    assert bundle_name(bundle) == "shop"
    assert root["bundle"] == "shop"
    document = _document(project)
    assert document["bundle"] == "shop"
    assert document["dialect"] == "duckdb"
    assert "generation_meta" not in document
    # A model's semantics is a dataset of its relation and documented columns.
    assert _member(document["datasets"], "customers") == {
        "name": "customers",
        "description": "One row per customer.",
        "source": {
            "location": '"shop"."main"."customers"',
            "columns": [
                {"name": "customer_id", "datatype": "integer"},
                {"name": "plan", "description": "The customer's subscription plan."},
            ],
        },
    }
    # YAML 1.1's `on: ...`, i.e. `true: ...`, is `on` again.
    (customer,) = document["entities"]
    assert customer["sources"] == [{"dataset": "customers", "on": "customer_id = :id"}]
    assert customer["key"] == [{"name": "id"}]
    (sales,) = document["constellations"]
    assert sales["facts"] == [
        {"dataset": "orders", "roles": [{"name": "customer", "expr": "customer"}]}
    ]
    ids = {obj.id.text() for obj in load_bundle(bundle)}
    assert {
        "t:public:orders",
        "f:public:orders:revenue",
        "t:public:customer",
        "f:public:sales:revenue",
        "p:sales",
    } <= ids


@pytest.mark.parametrize("path", ["wiki", "wiki/**/*.md", "wiki/*"])
def test_parse_bundles_the_markdown_files_a_page_glob_matches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "wiki.yml").write_text(f"semantics:\n  pages:\n    - path: '{path}'\n")
    wiki = project / "models" / "wiki"
    (wiki / "guides").mkdir(parents=True)
    (wiki / "guides" / "onboarding.md").write_text(
        "---\nlabel: Onboarding\n---\nSee [sales](../../sales.md)."
    )
    (wiki / "notes.txt").write_text("not a page")
    (wiki / ".drafts").mkdir()
    (wiki / ".drafts" / "hidden.md").write_text("hidden")

    result = _parse(project)

    assert result.success, result.exception
    bundle = _bundle(project)
    assert sorted(bundle.files) == [
        "fragment.json",
        "shop/models/sales.md",
        "shop/models/schema.json",
        "shop/models/wiki.json",
        "shop/models/wiki/guides/onboarding.md",
    ]
    pages = {obj.id.text(): obj for obj in load_bundle(bundle) if obj.id.text().startswith("p:")}
    assert set(pages) == {"p:sales", "p:guides%2Fonboarding"}
    assert next(iter(pages["p:guides%2Fonboarding"].associations())).target.text() == "p:sales"


def test_a_model_with_permissions_is_a_dataset_with_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rendered with the project's Jinja, like a dataset's other fields."""
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "access.yml").write_text(
        "models:\n"
        "  - name: revenue_by_plan\n"
        "    permissions:\n"
        "      - groups: [finance_team]\n"
        "        where: \"plan = '{{ var('plan', 'pro') }}'\"\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    (dataset,) = _document(project, "shop/models/access.json")["datasets"]
    assert dataset["name"] == "revenue_by_plan"
    assert dataset["permissions"] == [{"groups": ["finance_team"], "where": "plan = 'pro'"}]


def test_columns_permissions_reach_the_dataset(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rendered with the project's macros, like a dataset's other fields, for models and source
    tables; a column's permissions alone make its node a dataset."""
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "macros").mkdir()
    (project / "macros" / "masks.sql").write_text(
        "{% macro email_mask(column) %}CONCAT(LEFT({{ column }}, 1), '***'){% endmacro %}\n"
    )
    (project / "models" / "access.yml").write_text(
        "models:\n"
        "  - name: revenue_by_plan\n"
        "    key: [plan]\n"
        "    permissions: [{groups: [finance]}]\n"
        "    columns:\n"
        "      - name: plan\n"
        "        data_type: text\n"
        "      - name: revenue\n"
        "        permissions: [{groups: [finance]}]\n"
        "sources:\n"
        "  - name: raw\n"
        "    tables:\n"
        "      - name: signups\n"
        "        columns:\n"
        "          - name: email\n"
        "            permissions:\n"
        "              - groups: [finance]\n"
        "              - groups: [sales]\n"
        "                mask: \"{{ email_mask('email') }}\"\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    datasets = _document(project, "shop/models/access.json")["datasets"]
    assert _member(datasets, "revenue_by_plan")["source"]["columns"] == [
        {"name": "plan", "datatype": "text"},
        {"name": "revenue", "permissions": [{"groups": ["finance"]}]},
    ]
    assert _member(datasets, "signups")["source"]["columns"] == [
        {
            "name": "email",
            "permissions": [
                {"groups": ["finance"]},
                {"groups": ["sales"], "mask": "CONCAT(LEFT(email, 1), '***')"},
            ],
        }
    ]
    ids = {obj.id.text() for obj in load_bundle(_bundle(project))}
    assert {"t:public:revenue_by_plan", "t:public:signups"} <= ids


def test_columns_reference_policies(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "access.yml").write_text(
        "models:\n"
        "  - name: revenue_by_plan\n"
        "    columns:\n"
        "      - name: plan\n"
        "        policy: finance_only\n"
        "semantics:\n"
        "  policies:\n"
        "    - name: finance_only\n"
        "      permissions:\n"
        "        - groups: [finance]\n"
        "          mask: \"'{{ var('hidden', '***') }}'\"\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    document = _document(project, "shop/models/access.json")
    assert document["policies"] == [
        {"name": "finance_only", "permissions": [{"groups": ["finance"], "mask": "'***'"}]}
    ]
    (dataset,) = document["datasets"]
    assert dataset["source"]["columns"] == [{"name": "plan", "policy": "finance_only"}]
    ids = {obj.id.text() for obj in load_bundle(_bundle(project))}
    assert "t:public:revenue_by_plan" in ids


def test_key_conditions_with_unquoted_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """YAML 1.1's `on: ...`, i.e. `true: ...`, is `on` again, in datasets' keys as in entities'
    sources."""
    project = copy_project("shop", tmp_path, monkeypatch)
    condition = ":as_of >= valid_from AND :as_of <= valid_to"
    other = ":seen >= valid_from AND :seen <= valid_to"
    (project / "models" / "segments.yml").write_text(
        "models:\n"
        "  - name: revenue_by_plan\n"
        f"    unique_keys: [[{{on: '{other}'}}]]\n"
        "    primary_key:\n"
        "      - plan\n"
        f"      - on: '{condition}'\n"
        "semantics:\n"
        "  datasets:\n"
        "    - name: segments\n"
        "      source:\n"
        "        type: sql\n"
        "        sql: SELECT 1 AS segment_id, DATE '2026-01-01' AS valid_from, NULL AS valid_to\n"
        "        columns: [{name: segment_id}, {name: valid_from}, {name: valid_to}]\n"
        "      key:\n"
        "        - segment_id\n"
        f"        - on: '{condition}'\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    datasets = _document(project, "shop/models/segments.json")["datasets"]
    revenue = _member(datasets, "revenue_by_plan")
    assert revenue["unique_keys"] == [[{"on": other}]]
    assert revenue["primary_key"] == ["plan", {"on": condition}]
    assert _member(datasets, "segments")["key"] == ["segment_id", {"on": condition}]
    ids = {obj.id.text() for obj in load_bundle(_bundle(project))}
    assert {"t:public:segments", "t:public:revenue_by_plan"} <= ids


def test_dataset_source_refs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "plans.yml").write_text(
        "semantics:\n"
        "  datasets:\n"
        "    - name: plans\n"
        "      source: ref('customers')\n"
        "      calculations:\n"
        "        - name: customer_count\n"
        "          expr: COUNT(*)\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    (dataset,) = _document(project, "shop/models/plans.json")["datasets"]
    assert dataset["source"]["location"] == '"shop"."main"."customers"'
    assert dataset["calculations"] == [{"name": "customer_count", "expr": "COUNT(*)"}]


def test_expressions_call_the_projects_macros(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "macros").mkdir()
    (project / "macros" / "shop.sql").write_text(
        "{% macro double(x) %}{{ return(adapter.dispatch('double')(x)) }}{% endmacro %}\n"
        "{% macro default__double(x) %}{{ x }} * {{ var('factor', 2) }}{% endmacro %}\n"
    )
    schema = project / "models" / "schema.yml"
    schema.write_text(
        schema.read_text().replace("expr: SUM(amount)", "expr: \"SUM({{ double('amount') }})\"")
    )
    (project / "models" / "plans.yml").write_text(
        "semantics:\n"
        "  datasets:\n"
        "    - name: plans\n"
        "      source: ref('customers')\n"
        "      calculations:\n"
        "        - name: doubled\n"
        "          expr: \"{{ double('customer_id') }}\"\n"
        "sources:\n"
        "  - name: raw\n"
        "    tables:\n"
        "      - name: payments\n"
        "        calculations:\n"
        "          - name: doubled\n"
        "            expr: \"SUM({{ double('amount') }})\"\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    calculations = {
        obj.id.text(): obj.expr.meta["sql"]
        for obj in load_bundle(_bundle(project))
        if type(obj) is Calculation
    }
    assert calculations["f:public:orders:revenue"] == "SUM(amount * 2)"
    assert calculations["f:public:plans:doubled"] == "customer_id * 2"
    assert calculations["f:public:payments:doubled"] == "SUM(amount * 2)"


def test_descriptions_and_pages_are_rendered_but_sql_sources_are_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "docs.md").write_text(
        "{% docs big_orders %}Orders over the minimum.{% enddocs %}\n"
    )
    (project / "models" / "guide.md").write_text("Amounts are in {{ var('currency', 'USD') }}.")
    # A template of the dataset's parameters, rendered as it's queried.
    sql = "SELECT * FROM orders WHERE amount > {{ min_amount }}"
    (project / "models" / "big_orders.yml").write_text(
        "semantics:\n"
        "  datasets:\n"
        "    - name: big_orders\n"
        "      description: \"{{ doc('big_orders') }}\"\n"
        "      parameters:\n"
        "        - name: min_amount\n"
        "          datatype: INT\n"
        "          default: '100'\n"
        f"      source: {{type: sql, sql: '{sql}'}}\n"
        "  pages:\n"
        "    - path: guide.md\n"
        "      label: \"{{ var('currency', 'USD') }} guide\"\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    document = _document(project, "shop/models/big_orders.json")
    dataset = _member(document["datasets"], "big_orders")
    assert dataset["description"] == "Orders over the minimum."
    assert dataset["source"]["sql"] == sql
    assert document["pages"] == [{"path": "guide.md", "label": "USD guide"}]
    assert _bundle(project).files["shop/models/guide.md"] == b"Amounts are in USD."


@pytest.mark.parametrize(
    ("expr", "message"),
    [
        pytest.param("{{ triple('customer_id') }}", "'triple' is undefined", id="undefined"),
        pytest.param("{{ env_var('MISSING_VAR') }}", "MISSING_VAR", id="env-var"),
        # The bundle is built as dbt parses, without connecting to the warehouse.
        pytest.param("{{ run_query('SELECT 1') }}", "connection", id="query"),
    ],
)
def test_an_expression_that_does_not_render_fails_naming_its_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, expr: str, message: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "plans.yml").write_text(
        "semantics:\n"
        "  datasets:\n"
        "    - name: plans\n"
        "      source: ref('customers')\n"
        "      calculations:\n"
        "        - name: broken\n"
        f'          expr: "{expr}"\n'
    )

    result = _parse(project)

    assert not result.success
    assert "Invalid semantics in `models/plans.yml`" in str(result.exception)
    assert message in str(result.exception)


def test_dataset_source_refs_resolve_as_dbts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    for version in (1, 2):
        (project / "models" / f"plans_v{version}.sql").write_text("SELECT 'pro' AS plan\n")
    (project / "models" / "plans.yml").write_text(
        "models:\n"
        "  - name: plans\n"
        "    latest_version: 2\n"
        "    versions:\n"
        "      - v: 1\n"
        "      - v: 2\n"
        "semantics:\n"
        "  datasets:\n"
        "    - name: latest_plans\n"
        "      source: ref('shop', 'plans')\n"
        "    - name: old_plans\n"
        "      source: ref('plans', v=1)\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    datasets = _document(project, "shop/models/plans.json")["datasets"]
    assert _member(datasets, "latest_plans")["source"]["location"] == '"shop"."main"."plans_v2"'
    assert _member(datasets, "old_plans")["source"]["location"] == '"shop"."main"."plans_v1"'


def test_source_tables_are_datasets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "raw.yml").write_text(
        "sources:\n"
        "  - name: raw\n"
        "    tables:\n"
        "      - name: events\n"
        "        description: What customers did.\n"
        "        columns:\n"
        "          - name: event_id\n"
        "        calculations:\n"
        "          - name: event_count\n"
        "            expr: COUNT(*)\n"
        "      - name: sessions\n"
        "        dataset: true\n"
        "      - name: undeclared\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    datasets = _document(project, "shop/models/raw.json")["datasets"]
    # Only the tables that opt in.
    assert [dataset["name"] for dataset in datasets] == ["events", "sessions"]
    assert _member(datasets, "events") == {
        "name": "events",
        "description": "What customers did.",
        "source": {"location": '"shop"."raw"."events"', "columns": [{"name": "event_id"}]},
        "calculations": [{"name": "event_count", "expr": "COUNT(*)"}],
    }


def test_dbt_knows_the_semantics_keys(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "typo.yml").write_text(
        "models:\n"
        "  - name: revenue_by_plan\n"
        "    descripton: A typo.\n"
        "    columns:\n"
        "      - name: plan\n"
        "        permissions: [{groups: [finance]}]\n"
        "      - name: revenue\n"
        "        policy: finance_only\n"
        "semantics:\n"
        "  policies:\n"
        "    - name: finance_only\n"
        "      permissions: [{groups: [finance]}]\n"
    )
    # Before 1.10, dbt doesn't validate schema files, even where it has their schema.
    if tuple(int(part) for part in metadata.version("dbt-core").split(".")[:2]) < (1, 10):
        pytest.skip("dbt validates schema files from 1.10")
    jsonschemas = pytest.importorskip("dbt.jsonschemas.jsonschemas")
    # As on an adapter dbt validates schema files for, e.g. Snowflake.
    monkeypatch.setattr(jsonschemas, "_can_run_validations", lambda: True)
    warnings: list[tuple[str, str]] = []
    monkeypatch.setattr(
        jsonschemas.deprecations,
        "warn",
        lambda name, **kwargs: warnings.append(
            (kwargs["file"], kwargs.get("key", kwargs.get("msg")))
        ),
    )

    result = _parse(project)

    assert result.success, result.exception
    # Only the typo, none of `schema.yml`'s semantics.
    assert warnings == [("models/typo.yml", "descripton")]


@pytest.mark.parametrize(
    ("yaml", "message"),
    [
        (
            "semantics:\n  datasets:\n    - name: plans\n      source: ref('missing')\n",
            "`semantics.datasets.plans.source`: `ref('missing')` doesn't name a node",
        ),
        (
            "semantics:\n  datasets:\n    - name: plans\n      source: ref(customers)\n",
            "`semantics.datasets.plans.source` must be `ref(...)`, `source('<source>', '<table>')`, or a "
            "mapping, not `ref(customers)`",
        ),
        (
            "semantics:\n  constellations:\n    - name: sales\n      metrics:\n"
            "        - name: revenue\n          exprr: SUM(amount)\n",
            "at `semantics.constellations.sales.metrics.revenue`",
        ),
        (
            "semantics:\n  pages:\n    - name: guide\n      path: ../../guide.md\n",
            "Page at `../../guide.md`: it's outside the project",
        ),
        (
            "semantics:\n  pages:\n    - path: 'wiki/*.md'\n",
            "Page at `wiki/*.md`: it matches no markdown files",
        ),
        (
            "models:\n  - name: revenue_by_plan\n    dataset: please\n",
            "`revenue_by_plan.dataset` must be true or false",
        ),
        # Named collections are lists, not mappings keyed by name.
        (
            "semantics:\n  datasets:\n    plans:\n      source: ref('customers')\n",
            "at `semantics.datasets`: {'plans': {'source': \"ref('customers')\"}} is not of type 'array'",
        ),
        (
            "semantics:\n  constellations:\n    - name: sales\n      facts:\n"
            "        - dataset: orders\n          roles:\n            customer: {expr: customer}\n",
            "at `semantics.constellations.sales.facts.orders.roles`",
        ),
        (
            "semantics:\n  dialect: snowflake\n",
            "`semantics.dialect` isn't one of datasets, entities, constellations, pages, policies, "
            "indexes",
        ),
        # A policy is nothing without its permissions.
        (
            "semantics:\n  policies:\n    - name: finance_policy\n",
            "at `semantics.policies.finance_policy`: 'permissions' is a required property",
        ),
        # A document index names its documents' fields.
        (
            "semantics:\n  indexes:\n    - type: document_index\n      source: orders\n"
            "      title: order_id\n      url: order_id\n",
            "at `semantics.indexes.0`: 'content' is a required property",
        ),
        (
            "semantics:\n  datasets: []\nknowledge:\n  indexes:\n"
            "    - type: document_index\n      source: orders\n"
            "      title: order_id\n      url: order_id\n",
            "at `knowledge.indexes.0`: 'content' is a required property",
        ),
        (
            "knowledge:\n  indexes: []\nsemantics:\n  indexes: []\n",
            "`semantics.indexes` and `knowledge.indexes` are both declared",
        ),
        # A model's dataset fields aren't under `semantics:`.
        (
            "models:\n  - name: revenue_by_plan\n    calculations:\n"
            "      - name: revenue\n        exprr: SUM(amount)\n",
            "at `datasets.revenue_by_plan.calculations.revenue`",
        ),
        ("semantics: []\n", "`semantics` must be a mapping"),
    ],
)
def test_parse_rejects_invalid_semantics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, yaml: str, message: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "invalid.yml").write_text(yaml)

    result = _parse(project)

    assert not result.success
    assert "Invalid semantics in `models/invalid.yml`" in str(result.exception)
    assert message in str(result.exception)


def test_indexes_are_carried_into_the_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "search.yml").write_text(
        "knowledge:\n"
        "  indexes:\n"
        "    - type: document_index\n"
        "      source: customers\n"
        "      id: customer_id\n"
        "      title: plan\n"
        "      content: \"{{ var('content_column', 'plan') }}\"\n"
        "      url: plan\n"
    )

    result = _parse(project)

    assert result.success, result.exception
    assert _document(project, "shop/models/search.json")["indexes"] == [
        {
            "type": "document_index",
            "source": "customers",
            "id": "customer_id",
            "title": "plan",
            "content": "plan",
            "url": "plan",
        }
    ]
    (index,) = _document_indexes(project)
    assert index.dataset.sql("duckdb") == '"public"."customers"'


@pytest.mark.parametrize("source", ["documents", "public.documents"])
def test_disabled_model_document_index_is_omitted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "documents.sql").write_text(
        "{{ config(enabled=var('include_documents', false)) }} select 1 as id"
    )
    (project / "models" / "documents.yml").write_text(
        "models:\n  - name: documents\n    dataset: true\n"
    )
    (project / "models" / "search.yml").write_text(
        "semantics:\n  indexes:\n"
        f"    - type: document_index\n      source: {source}\n"
        "      id: id\n      title: title\n      content: content\n      url: url\n"
        "    - type: document_index\n      source: customers\n"
        "      id: customer_id\n      title: plan\n      content: plan\n      url: plan\n"
    )

    result = invoke(project, "parse", dbt_vars={"include_documents": False})
    assert result.success, result.exception
    assert [index.dataset.name for index in _document_indexes(project)] == ["customers"]

    result = invoke(project, "parse", "--no-partial-parse", dbt_vars={"include_documents": True})
    assert result.success, result.exception
    assert {index.dataset.name for index in _document_indexes(project)} == {
        "customers",
        "documents",
    }


def test_unknown_document_index_source_is_kept_for_the_registry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "search.yml").write_text(
        "semantics:\n  indexes:\n"
        "    - type: document_index\n      source: missing\n"
        "      id: id\n      title: title\n      content: content\n      url: url\n"
    )

    result = _parse(project)
    assert result.success, result.exception
    (index,) = _document(project, "shop/models/search.json")["indexes"]
    assert index["source"] == "missing"


def test_active_cross_file_dataset_is_not_hidden_by_disabled_model(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "documents.sql").write_text("{{ config(enabled=false) }} select 1 as id")
    (project / "models" / "documents.yml").write_text(
        "models:\n  - name: documents\n    dataset: true\n"
    )
    (project / "models" / "search.yml").write_text(
        "semantics:\n  indexes:\n"
        "    - type: document_index\n      source: documents\n"
        "      id: id\n      title: title\n      content: content\n      url: url\n"
    )
    (project / "models" / "semantic_dataset.yml").write_text(
        "semantics:\n  datasets:\n    - name: public.documents\n      source: ref('customers')\n"
    )

    result = _parse(project)
    assert result.success, result.exception
    (index,) = _document_indexes(project)
    assert index.dataset.name == "documents"


@pytest.mark.parametrize(
    ("source", "active_dataset", "kept"),
    [
        ("documents", "PUBLIC.DOCUMENTS", True),
        ("DOCUMENTS", None, False),
        ('"documents"', None, True),
        ('"PUBLIC"."DOCUMENTS"', None, False),
    ],
)
def test_snowflake_disabled_model_filter_respects_identifier_case(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    active_dataset: str | None,
    kept: bool,
) -> None:
    # Only bundle generation uses Snowflake names. The parse needs no Snowflake credentials.
    builder_type = semantics._Builder  # noqa: SLF001

    def snowflake_builder(manifest: Manifest, config: RuntimeConfig) -> semantics._Builder:
        builder = builder_type(manifest, config)
        builder.dialect = "snowflake"
        return builder

    monkeypatch.setattr(semantics, "_Builder", snowflake_builder)
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "documents.sql").write_text("{{ config(enabled=false) }} select 1 as id")
    (project / "models" / "documents.yml").write_text(
        "models:\n  - name: documents\n    dataset: true\n"
    )
    (project / "models" / "search.yml").write_text(
        "semantics:\n  indexes:\n"
        f"    - type: document_index\n      source: {json.dumps(source)}\n"
        "      id: id\n      title: title\n      content: content\n      url: url\n"
    )
    if active_dataset is not None:
        (project / "models" / "semantic_dataset.yml").write_text(
            "semantics:\n  datasets:\n"
            f"    - name: {json.dumps(active_dataset)}\n      source: ref('customers')\n"
        )

    result = _parse(project)

    assert result.success, result.exception
    assert bool(_document(project, "shop/models/search.json")["indexes"]) is kept
    if active_dataset is not None:
        (index,) = _document_indexes(project)
        assert index.dataset.sql("snowflake") == '"PUBLIC"."DOCUMENTS"'


def test_disabled_model_without_dataset_does_not_filter_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = copy_project("shop", tmp_path, monkeypatch)
    (project / "models" / "documents.sql").write_text("{{ config(enabled=false) }} select 1 as id")
    (project / "models" / "documents.yml").write_text("models:\n  - name: documents\n")
    (project / "models" / "search.yml").write_text(
        "semantics:\n  indexes:\n"
        "    - type: document_index\n      source: documents\n"
        "      id: id\n      title: title\n      content: content\n      url: url\n"
    )

    result = _parse(project)
    assert result.success, result.exception
    (index,) = _document(project, "shop/models/search.json")["indexes"]
    assert index["source"] == "documents"


def test_write_bundle_replaces_only_what_changed(tmp_path: Path) -> None:
    directory = tmp_path / "metricflow"
    semantics.write_bundle(
        {"fragment.json": b"{}", "shop/models/schema.json": b"1", "old/stale.json": b"x"},
        directory,
    )
    unchanged = directory / "fragment.json"
    # An mtime no write would set, so a rewrite shows.
    os.utime(unchanged, ns=(0, 0))

    semantics.write_bundle(
        {"fragment.json": b"{}", "shop/models/schema.json": b"2", "new.json": b"3"}, directory
    )

    assert sorted(path.relative_to(directory).as_posix() for path in directory.rglob("*")) == [
        "fragment.json",
        "new.json",
        "shop",
        "shop/models",
        "shop/models/schema.json",
    ]
    assert (directory / "shop/models/schema.json").read_bytes() == b"2"
    assert unchanged.stat().st_mtime_ns == 0


def test_write_bundle_swaps_a_file_and_a_directory(tmp_path: Path) -> None:
    directory = tmp_path / "metricflow"
    semantics.write_bundle({"a": b"file", "b/c.json": b"1"}, directory)

    semantics.write_bundle({"a/c.json": b"2", "b": b"file"}, directory)

    assert Bundle.from_directory(directory).files == {"a/c.json": b"2", "b": b"file"}


def test_bundle_writes_retry_while_windows_holds_a_file(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(semantics, "_WINDOWS", True)
    monkeypatch.setattr(semantics, "_LOCK_RETRY_INTERVAL_SECONDS", 0)
    failures = [PermissionError(13, "Access is denied"), OSError(errno.ENOTEMPTY, "not empty")]
    calls = []

    def action() -> None:
        calls.append(None)
        if failures:
            raise failures.pop(0)

    semantics._retry_on_windows_lock(action)  # noqa: SLF001

    assert len(calls) == 3


def test_bundle_writes_fail_at_once_off_windows_or_for_other_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def denied() -> None:
        raise PermissionError(13, "Permission denied")

    def missing() -> None:
        raise FileNotFoundError(2, "No such file")

    monkeypatch.setattr(semantics, "_WINDOWS", False)
    with pytest.raises(PermissionError):
        semantics._retry_on_windows_lock(denied)  # noqa: SLF001
    monkeypatch.setattr(semantics, "_WINDOWS", True)
    with pytest.raises(FileNotFoundError):
        semantics._retry_on_windows_lock(missing)  # noqa: SLF001


def test_bundle_writes_give_up_once_windows_holds_a_file_too_long(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(semantics, "_WINDOWS", True)
    monkeypatch.setattr(semantics, "_LOCK_RETRY_SECONDS", 0.05)
    monkeypatch.setattr(semantics, "_LOCK_RETRY_INTERVAL_SECONDS", 0.01)

    def denied() -> None:
        raise PermissionError(13, "Access is denied")

    with pytest.raises(PermissionError):
        semantics._retry_on_windows_lock(denied)  # noqa: SLF001
