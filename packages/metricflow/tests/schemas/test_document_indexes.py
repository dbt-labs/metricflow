from __future__ import annotations

import json
from typing import Any

import msgspec
import pytest
from sqlglot import exp

from metricflow_sql.objects.base import Id, Prefix
from metricflow_sql.objects.document_index import DocumentIndex
from metricflow_sql.registry.memory import InMemoryRegistry
from metricflow_sql.registry.operation import Batch, Insert
from metricflow_sql.schemas.bundle import Bundle, load_bundle
from metricflow_sql.schemas.load import Fragment
from metricflow_sql.testing import names
from metricflow_sql.utils.ordered_set import OrderedSet


def _fragment(**sections: Any) -> dict[str, Any]:
    return {"schema_version": "v1", "bundle": "test", "dialect": "duckdb", **sections}


def _bundle(*fragments: dict[str, Any]) -> Bundle:
    return Bundle(
        {
            f"f{index}.json": json.dumps(fragment).encode()
            for index, fragment in enumerate(fragments)
        }
    )


def _pages(key: list[Any] | None = None, name: str = "notion_page") -> dict[str, Any]:
    dataset: dict[str, Any] = {"name": name, "source": {"location": f"db.{name}"}}
    if key is not None:
        dataset["key"] = key
    return dataset


def _index(**fields: Any) -> dict[str, Any]:
    return {
        "type": "document_index",
        "source": "notion_page",
        "title": "page_title",
        "content": "content",
        "url": "page_url",
        **fields,
    }


def _indexes(bundle: Bundle) -> list[DocumentIndex]:
    return [obj for obj in load_bundle(bundle) if isinstance(obj, DocumentIndex)]


def test_a_document_index_names_its_dataset_and_fields() -> None:
    bundle = _bundle(
        _fragment(datasets=[_pages(key=["page_id"])], indexes=[_index(label="Notion")])
    )

    (index,) = _indexes(bundle)

    assert index == DocumentIndex(
        dataset=exp.table_("notion_page", db="public", quoted=True),
        document_id=None,
        title=exp.to_identifier("page_title", quoted=True),
        content=exp.to_identifier("content", quoted=True),
        url=exp.to_identifier("page_url", quoted=True),
        label="Notion",
    )


def test_an_explicit_id_needs_no_key() -> None:
    bundle = _bundle(_fragment(datasets=[_pages()], indexes=[_index(id="page_id")]))

    (index,) = _indexes(bundle)

    assert index.effective_document_id(None) == exp.to_identifier("page_id", quoted=True)


def test_a_document_index_may_index_another_fragments_dataset() -> None:
    bundle = _bundle(_fragment(datasets=[_pages(key=["page_id"])]), _fragment(indexes=[_index()]))

    (index,) = _indexes(bundle)

    assert index.dataset == exp.table_("notion_page", db="public", quoted=True)


def test_a_document_index_depends_on_its_dataset_and_fields() -> None:
    bundle = _bundle(_fragment(indexes=[_index(id="page_id")]))
    dataset = exp.table_("notion_page", db="public", quoted=True)

    (index,) = _indexes(bundle)

    assert index.id == Id(Prefix.DOCUMENT_INDEX, (dataset,))
    assert index.id.text() == "di:public:notion_page"
    assert Id.parse(index.id.text()) == index.id
    assert Id.resolve("document_index:notion_page", "duckdb", names.STRATEGY) == index.id
    assert list(index.dependencies()) == [
        Id(Prefix.TABLE, (dataset,)),
        *[
            Id(Prefix.FIELD, (dataset, names.name(field)))
            for field in ("page_id", "page_title", "content", "page_url")
        ],
    ]
    # It depends on its dataset, but isn't one of its members, as a field is.
    assert index.associations() == OrderedSet()


def test_a_registry_holds_document_indexes_by_id() -> None:
    source_bundle = _bundle(_fragment(datasets=[_pages(key=["page_id"])]))
    index_bundle = _bundle(
        _fragment(bundle="index", indexes=[_index(label="Notion", description="Specs")])
    )
    registry = InMemoryRegistry(dialect="duckdb")
    (definition,) = _indexes(index_bundle)
    registry.apply(Batch([Insert(obj) for obj in [definition, *load_bundle(source_bundle)]]))

    objects = registry.get_objects([definition.id, definition.source_id])
    index = objects[definition.id]
    assert isinstance(index, DocumentIndex)
    assert index.document_id is None
    assert index.effective_document_id(objects[index.source_id]) == names.name("page_id")
    assert index.id in {hit.id for hit in registry.search("specs").hits}


def test_fragments_defining_the_same_document_index_merge() -> None:
    bundle = _bundle(
        _fragment(datasets=[_pages(key=["page_id"])], indexes=[_index()]),
        _fragment(indexes=[_index(label="Notion")]),
    )

    (index,) = _indexes(bundle)

    assert index.label == "Notion"


def test_conflicting_definitions_fail_to_merge() -> None:
    bundle = _bundle(
        _fragment(indexes=[_index()]),
        _fragment(indexes=[_index(title="heading")]),
    )
    with pytest.raises(ValueError, match=r"defined by .* with different `title`"):
        load_bundle(bundle)


@pytest.mark.parametrize(
    "index",
    [
        _index(type="rollup_table"),
        {key: value for key, value in _index().items() if key != "content"},
        _index(fields=["page_title"]),
    ],
)
def test_the_schema_rejects_unknown_types_and_missing_or_unknown_fields(
    index: dict[str, Any],
) -> None:
    with pytest.raises(msgspec.ValidationError):
        msgspec.convert(_fragment(indexes=[index]), Fragment)
