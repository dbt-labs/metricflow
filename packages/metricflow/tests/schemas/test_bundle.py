from __future__ import annotations

import importlib.metadata
import io
import json
import logging
import re
import sys
import zipfile
from pathlib import Path
from typing import Any

import msgspec
import pytest
import ruamel.yaml

from metricflow_sql.objects.base import BaseObject, Link
from metricflow_sql.objects.dataset import Table
from metricflow_sql.objects.entity import Entity
from metricflow_sql.objects.wiki import Page
from metricflow_sql.schemas.bundle import Bundle, BundleTooLarge, bundle_name, load_bundle
from metricflow_sql.schemas.load import Fragment, Loader
from metricflow_sql.testing import names

logger = logging.getLogger(__name__)


def _fragment(**sections: Any) -> dict[str, Any]:
    return {
        "schema_version": "v1",
        "bundle": "test",
        "dialect": "duckdb",
        "generation_meta": {},
        **sections,
    }


def _json(document: dict[str, Any]) -> bytes:
    return json.dumps(document).encode()


def _by_id(objects: list[BaseObject]) -> dict[str, BaseObject]:
    return {obj.id.text(): obj for obj in objects}


DATASETS = _fragment(datasets=[{"name": "orders", "source": {"location": "db.orders"}}])


def test_load_bundle_resolves_page_paths_relative_to_their_fragment() -> None:
    bundle = Bundle(
        {
            "fragment.json": _json(DATASETS),
            "sales/fragment.yaml": (
                b"schema_version: v1\n"
                b"bundle: test\n"
                b"dialect: bigquery\n"
                b"generation_meta: {}\n"
                b"pages:\n"
                b"  - name: sales/orders\n"
                b"    label: Orders\n"
                b"    path: wiki/orders.md\n"
                b"  - name: sales/inline\n"
                b"    content: Inline\n"
            ),
            "sales/wiki/orders.md": "# Orders\nSee [orders](dataset:orders) \N{EN DASH} ünïcode.".encode(),
            "unreferenced.md": b"ignored",
        }
    )

    objects = _by_id(load_bundle(bundle))

    assert set(objects) == {"t:public:orders", "p:sales%2Forders", "p:sales%2Finline"}
    orders = objects["p:sales%2Forders"]
    assert orders == Page(
        dialect="bigquery",
        normalization_strategy=names.STRATEGY,
        name="sales/orders",
        label="Orders",
        content="# Orders\nSee [orders](dataset:orders) \N{EN DASH} ünïcode.",
    )
    assert list(orders.associations()) == [
        Link(target=names.object_id("t:public:orders"), label="orders")
    ]
    assert objects["p:sales%2Finline"] == Page(
        dialect="bigquery",
        normalization_strategy=names.STRATEGY,
        name="sales/inline",
        content="Inline",
    )


def test_load_bundle_resolves_page_paths_across_directories() -> None:
    bundle = Bundle(
        {
            "a/fragment.json": _json(_fragment(pages=[{"name": "p", "path": "../b/p.md"}])),
            "b/p.md": b"# P",
        }
    )

    assert load_bundle(bundle) == [
        Page(dialect=names.DIALECT, normalization_strategy=names.STRATEGY, name="p", content="# P")
    ]


# Paths escaping the bundle, or absolute, never match, even when a file of that name exists.
@pytest.mark.parametrize("path", ["missing.md", "../../outside.md", "/abs.md"])
def test_load_bundle_rejects_missing_page_files(path: str) -> None:
    bundle = Bundle(
        {
            "a/fragment.json": _json(_fragment(pages=[{"name": "p", "path": path}])),
            "outside.md": b"",
            "abs.md": b"",
        }
    )

    with pytest.raises(ValueError, match="which matches no files"):
        load_bundle(bundle)


def test_load_bundle_merges_identical_definitions() -> None:
    bundle = Bundle({"a.json": _json(DATASETS), "b.json": _json(DATASETS)})

    assert load_bundle(bundle) == Loader().load_dict(DATASETS)


@pytest.mark.parametrize(
    ("other", "message"),
    [
        # A table in one fragment, a view in the other.
        (
            {"datasets": [{"name": "orders", "source": {"type": "sql", "sql": "SELECT 1 AS id"}}]},
            "`t:public:orders` is defined by `a.json` and `b.json` as different kinds of object",
        ),
        (
            {"datasets": [{"name": "orders", "source": {"location": "db.other_orders"}}]},
            "`t:public:orders` is defined by `a.json` and `b.json` with different `location`",
        ),
    ],
)
def test_load_bundle_rejects_conflicting_definitions(other: dict[str, Any], message: str) -> None:
    bundle = Bundle({"a.json": _json(DATASETS), "b.json": _json(_fragment(**other))})

    with pytest.raises(ValueError, match=re.escape(message)):
        load_bundle(bundle)


def test_load_bundle_requires_a_fragment() -> None:
    with pytest.raises(ValueError, match="no fragment files"):
        load_bundle(Bundle({"page.md": b"# Page"}))


def test_load_bundle_reports_the_invalid_fragment() -> None:
    bundle = Bundle(
        {"bad.json": _json(_fragment(pages=[{"name": "p", "content": "x", "path": "x.md"}]))}
    )

    with pytest.raises(ValueError, match=r"Invalid fragment `bad.json`.*exactly one"):
        load_bundle(bundle)


def test_load_bundle_reports_invalid_yaml() -> None:
    bundle = Bundle({"bad.yaml": b"pages: [unclosed"})

    with pytest.raises(ValueError, match=r"Invalid fragment `bad.yaml`"):
        load_bundle(bundle)


def test_yaml_fragments_require_ruamel_yaml(monkeypatch: pytest.MonkeyPatch) -> None:
    # A `None` entry makes importing the module raise `ImportError`, as if not installed.
    monkeypatch.setitem(sys.modules, ruamel.yaml.__name__, None)

    # JSON fragments don't need it.
    assert len(load_bundle(Bundle({"fragment.json": _json(DATASETS)}))) == 1
    with pytest.raises(ImportError, match=r"`fragment.yaml`.*requires ruamel-yaml"):
        load_bundle(Bundle({"fragment.yaml": b"schema_version: v1"}))
    # Nor do pages without frontmatter, but pages with it do.
    page = _json(_fragment(pages=[{"name": "guide", "path": "wiki/guide.md"}]))
    assert len(load_bundle(Bundle({"f.json": page, "wiki/guide.md": b"# Guide"}))) == 1
    frontmatter = b"---\nlabel: Guide\n---\n# Guide"
    with pytest.raises(ImportError, match=r"`wiki/guide.md`.*requires ruamel-yaml"):
        load_bundle(Bundle({"f.json": page, "wiki/guide.md": frontmatter}))


def test_server_extra_reads_yaml() -> None:
    # The sidecar's executable and the hosted service install only the `server` extra, and read
    # bundles with YAML fragments and pages' frontmatter.
    requirements = importlib.metadata.requires("metricflow-sql") or []
    assert any(
        re.match(r"ruamel-yaml\b.*extra == .server.", requirement) for requirement in requirements
    ), requirements


@pytest.mark.parametrize("path", ["/a.json", "../a.json", "a/../b.json", "./a.json", "a//b.json"])
def test_bundle_rejects_unnormalized_paths(path: str) -> None:
    with pytest.raises(ValueError, match="Invalid bundle path"):
        Bundle({path: b""})


def test_zip_round_trip_is_deterministic() -> None:
    bundle = Bundle({"fragment.json": _json(DATASETS), "wiki/a.md": b"# A"})

    archive = bundle.to_zip()

    assert Bundle.from_zip(archive) == bundle
    assert Bundle({"wiki/a.md": b"# A", "fragment.json": _json(DATASETS)}).to_zip() == archive


def test_from_zip_skips_directories_and_hidden_files() -> None:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("wiki/", b"")
        archive.writestr("wiki/a.md", b"# A")
        archive.writestr("__MACOSX/wiki/._a.md", b"")
        archive.writestr(".DS_Store", b"")

    assert Bundle.from_zip(buffer.getvalue()) == Bundle({"wiki/a.md": b"# A"})


def test_from_directory(tmp_path: Path) -> None:
    (tmp_path / "wiki").mkdir()
    (tmp_path / "wiki" / "a.md").write_bytes(b"# A")
    (tmp_path / "fragment.json").write_bytes(b"{}")
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").write_bytes(b"ref")

    assert Bundle.from_directory(tmp_path) == Bundle({"fragment.json": b"{}", "wiki/a.md": b"# A"})


def test_sha_depends_on_paths_and_contents() -> None:
    bundle = Bundle({"a.md": b"x", "b.md": b"y"})

    assert bundle.sha() == Bundle({"b.md": b"y", "a.md": b"x"}).sha()
    assert bundle.sha() != Bundle({"a.md": b"x", "c.md": b"y"}).sha()
    assert bundle.sha() != Bundle({"a.md": b"xy", "b.md": b""}).sha()


def test_from_fragment_loads_like_the_fragment() -> None:
    fragment = msgspec.convert(DATASETS, Fragment)

    objects = load_bundle(Bundle.from_fragment(fragment))

    assert objects == Loader().load(fragment)
    assert [type(obj) for obj in objects] == [Table]


def test_load_bundle_composes_an_entity_from_several_fragments() -> None:
    """
    A team adds a source and attributes to an entity another team's fragment defines, and
    a calculation to a dataset it doesn't own, without redefining either.
    """
    bundle = Bundle(
        {
            "commerce.json": _json(
                _fragment(
                    datasets=[{"name": "customers", "source": {"location": "db.customers"}}],
                    entities=[
                        {
                            "name": "customer",
                            "key": [{"name": "id", "datatype": "INT"}],
                            "sources": [{"dataset": "customers", "on": "customer_id = :id"}],
                            "attributes": [{"name": "plan", "expr": "customers.plan"}],
                        }
                    ],
                )
            ),
            "operations.json": _json(
                _fragment(
                    datasets=[
                        {"name": "delivery_profiles", "source": {"location": "db.delivery"}},
                        {
                            "name": "customers",
                            "calculations": [{"name": "customer_count", "expr": "COUNT(1)"}],
                        },
                    ],
                    entities=[
                        {
                            "name": "customer",
                            "sources": [
                                {"dataset": "delivery_profiles", "on": "customer_id = :id"}
                            ],
                            "attributes": [
                                {"name": "delivery_zone", "expr": "delivery_profiles.zone"}
                            ],
                        }
                    ],
                )
            ),
        }
    )

    objects = _by_id(load_bundle(bundle))

    assert set(objects) == {
        "t:public:customers",
        "t:public:delivery_profiles",
        "f:public:customers:customer_count",
        "t:public:customer",
        "s:public:customer:public:customers",
        "s:public:customer:public:delivery_profiles",
        "f:public:customer:plan",
        "f:public:customer:delivery_zone",
    }
    # The entity keeps the key only Commerce's fragment declares.
    customer = objects["t:public:customer"]
    assert type(customer) is Entity
    assert list(customer.key) == [names.name("id")]


def test_bundle_name_is_the_bundle_every_fragment_names() -> None:
    bundle = Bundle({"a.json": _json(DATASETS), "b/c.json": _json({**DATASETS, "datasets": []})})
    assert bundle_name(bundle) == "test"


def test_bundle_name_rejects_fragments_naming_different_bundles() -> None:
    bundle = Bundle({"a.json": _json(DATASETS), "b.json": _json({**DATASETS, "bundle": "other"})})
    with pytest.raises(ValueError, match="disagree on the bundle's name: other, test"):
        bundle_name(bundle)


def test_bundle_name_requires_a_fragment() -> None:
    with pytest.raises(ValueError, match="no fragment files"):
        bundle_name(Bundle({}))


def test_fragments_require_a_bundle() -> None:
    document = {key: value for key, value in DATASETS.items() if key != "bundle"}
    with pytest.raises(ValueError, match="missing required field `bundle`"):
        bundle_name(Bundle({"fragment.json": _json(document)}))
    with pytest.raises(ValueError, match="Expected `str` of length >= 1"):
        bundle_name(Bundle({"fragment.json": _json({**DATASETS, "bundle": ""})}))


def test_a_bundle_name_cannot_contain_a_slash() -> None:
    with pytest.raises(ValueError, match="Expected `str` matching regex"):
        bundle_name(Bundle({"fragment.json": _json({**DATASETS, "bundle": "a/b"})}))
    assert bundle_name(Bundle({"fragment.json": _json({**DATASETS, "bundle": "a b"})})) == "a b"


def test_from_zip_rejects_bundles_over_the_limit_by_uncompressed_size() -> None:
    # Compresses to a few hundred bytes, so only the declared uncompressed size is over.
    data = Bundle({"a.txt": b"x" * 10_000}).to_zip()
    assert len(data) < 1_000
    assert Bundle.from_zip(data, max_bytes=10_000).files["a.txt"] == b"x" * 10_000
    with pytest.raises(BundleTooLarge, match="10000 bytes, over the limit of 9999"):
        Bundle.from_zip(data, max_bytes=9_999)


def test_from_zip_does_not_count_hidden_files_against_the_limit() -> None:
    data = Bundle({"a.txt": b"x", ".hidden": b"x" * 100}).to_zip()
    assert Bundle.from_zip(data, max_bytes=1).files == {"a.txt": b"x"}


def test_from_directory_rejects_bundles_over_the_limit(tmp_path: Path) -> None:
    (tmp_path / "a.txt").write_bytes(b"x" * 10)
    assert Bundle.from_directory(tmp_path, max_bytes=10).files == {"a.txt": b"x" * 10}
    with pytest.raises(BundleTooLarge):
        Bundle.from_directory(tmp_path, max_bytes=9)


def test_fragments_are_parsed_once_per_bundle() -> None:
    bundle = Bundle({"a.json": _json(DATASETS), "b.json": _json({**DATASETS, "datasets": []})})

    first, second = bundle.fragments(), bundle.fragments()

    assert first is not second
    assert all(first[path] is second[path] for path in first)
    # The helpers that read them don't parse again, nor does loading.
    bundle_name(bundle)
    load_bundle(bundle)
    assert all(bundle.fragments()[path] is first[path] for path in first)


def test_a_bundle_that_fails_to_parse_fails_every_time() -> None:
    bundle = Bundle({"fragment.json": b"{"})

    for _ in range(2):
        with pytest.raises(ValueError, match="Invalid fragment"):
            bundle.fragments()


def test_sha_ignores_each_fragments_generation_meta() -> None:
    built = {"generation_meta": {"generated_at": "2026-01-01", "invocation_id": "a"}}
    rebuilt = {"generation_meta": {"generated_at": "2026-01-02", "invocation_id": "b"}}

    first = Bundle({"fragment.json": _json({**DATASETS, **built})})
    second = Bundle({"fragment.json": _json({**DATASETS, **rebuilt})})

    assert first.sha() == second.sha()
    # Anything else of a fragment still counts, as does what it was built from.
    changed = _fragment(datasets=[{"name": "orders", "source": {"location": "db.other"}}])
    assert first.sha() != Bundle({"fragment.json": _json({**changed, **built})}).sha()
    assert (
        first.sha() != Bundle({"fragment.json": _json({**DATASETS, **built}), "a.md": b"x"}).sha()
    )


def test_sha_ignores_how_a_fragment_is_formatted() -> None:
    reordered = dict(reversed(DATASETS.items()))

    assert (
        Bundle({"fragment.json": _json(DATASETS)}).sha()
        == Bundle({"fragment.json": json.dumps(reordered, indent=2).encode()}).sha()
    )


def test_sha_ignores_generation_meta_of_yaml_fragments() -> None:
    def fragment(invocation: str) -> bytes:
        return (
            b"schema_version: v1\nname: test\ndialect: duckdb\n"
            b"generation_meta:\n  invocation_id: " + invocation.encode() + b"\n"
        )

    assert (
        Bundle({"fragment.yaml": fragment("a")}).sha()
        == Bundle({"fragment.yaml": fragment("b")}).sha()
    )


def test_sha_of_a_fragment_that_does_not_parse_is_of_its_content() -> None:
    assert Bundle({"fragment.json": b"{"}).sha() != Bundle({"fragment.json": b"{ "}).sha()
    assert Bundle({"fragment.json": b"{"}).sha() == Bundle({"fragment.json": b"{"}).sha()


def _page(name: str, content: str, **fields: Any) -> Page:
    return Page(
        dialect=names.DIALECT,
        normalization_strategy=names.STRATEGY,
        name=name,
        content=content,
        **fields,
    )


def test_a_page_file_is_named_by_its_frontmatter_else_its_file() -> None:
    bundle = Bundle(
        {
            "fragment.json": _json(
                _fragment(pages=[{"path": "wiki/homepage.md"}, {"path": "wiki/margin.md"}])
            ),
            "wiki/homepage.md": b"# Home",
            "wiki/margin.md": (
                b"---\n"
                b"name: glossary/margin\n"
                b"label: Margin\n"
                b"description: What boxes earn.\n"
                b"meta: {owner: finance}\n"
                b"---\n"
                b"# Margin\n"
            ),
        }
    )

    assert load_bundle(bundle) == [
        _page("homepage", "# Home"),
        _page(
            "glossary/margin",
            "# Margin\n",
            label="Margin",
            description="What boxes earn.",
            meta={"owner": "finance"},
        ),
    ]
    margin = bundle.fragments()["fragment.json"].pages[1]
    assert margin.meta == {"owner": "finance"}


def test_a_page_directory_is_a_page_for_each_markdown_file_under_it() -> None:
    bundle = Bundle(
        {
            "models/wiki.yaml": (
                b"schema_version: v1\nbundle: test\ndialect: duckdb\npages:\n  - path: wiki\n"
            ),
            "models/wiki/homepage.md": b"# Home",
            "models/wiki/guides/onboarding.md": b"---\nlabel: Onboarding\n---\nWelcome",
            "models/wiki/guides/named.md": b"---\nname: renamed\n---\n",
            "models/wiki/image.png": b"not a page",
            "models/other.md": b"not under it",
        }
    )

    assert sorted(load_bundle(bundle), key=lambda page: page.id.text()) == [
        _page("guides/onboarding", "Welcome", label="Onboarding"),
        _page("homepage", "# Home"),
        _page("renamed", ""),
    ]


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("wiki/*", ["guides/onboarding", "homepage"]),
        ("wiki/*.md", ["homepage"]),
        ("wiki/**/*.md", ["guides/onboarding", "homepage"]),
        ("**/onboarding.md", ["wiki/guides/onboarding"]),
        ("wiki/g?ides", ["guides/onboarding"]),
        ("wiki/[gh]*", ["guides/onboarding", "homepage"]),
        (".", ["wiki/guides/onboarding", "wiki/homepage"]),
    ],
)
def test_a_page_glob_matches_like_dbts_path_selector(path: str, expected: list[str]) -> None:
    bundle = Bundle(
        {
            "models/wiki.json": _json(_fragment(pages=[{"path": path}])),
            "models/wiki/homepage.md": b"",
            "models/wiki/guides/onboarding.md": b"",
            "models/other/onboarding.txt": b"",
        }
    )

    pages = bundle.fragments()["models/wiki.json"].pages
    assert sorted(page.name or "" for page in pages) == expected


def test_a_page_directory_cannot_set_fields_of_one_page() -> None:
    bundle = Bundle(
        {
            "fragment.json": _json(_fragment(pages=[{"path": "wiki", "label": "Wiki"}])),
            "wiki/a.md": b"",
        }
    )

    with pytest.raises(ValueError, match="sets `label`, but its `path`, `wiki`, isn't a file"):
        load_bundle(bundle)


def test_a_page_and_its_frontmatter_can_set_the_same_value() -> None:
    bundle = Bundle(
        {
            "fragment.json": _json(_fragment(pages=[{"path": "a.md", "label": "A"}])),
            "a.md": b"---\nlabel: A\ndescription: Ay\n---\n",
        }
    )

    assert load_bundle(bundle) == [_page("a", "", label="A", description="Ay")]


@pytest.mark.parametrize(
    ("page", "frontmatter", "message"),
    [
        ({"label": "A"}, "label: B", r"has `label` 'A' in `fragment.json`, but 'B'"),
        ({"name": "a"}, "name: b", r"has `name` 'a' in `fragment.json`, but 'b'"),
        ({"meta": {"x": 1}}, "meta: {x: 2}", r"has `meta.x` in `fragment.json`"),
    ],
)
def test_a_page_and_its_frontmatter_cannot_conflict(
    page: dict[str, Any], frontmatter: str, message: str
) -> None:
    bundle = Bundle(
        {
            "fragment.json": _json(_fragment(pages=[{"path": "a.md", **page}])),
            "a.md": f"---\n{frontmatter}\n---\n".encode(),
        }
    )

    with pytest.raises(ValueError, match=message):
        load_bundle(bundle)


def test_relative_links_to_pages_files_become_references() -> None:
    bundle = Bundle(
        {
            "fragment.json": _json(
                _fragment(
                    pages=[
                        {"path": "wiki"},
                        {"name": "inline", "content": "[home](wiki/homepage.md)"},
                    ]
                )
            ),
            "wiki/homepage.md": (
                b'See [*the* guide](guides/on%20boarding.md#setup "Start here"), [margin][m], '
                b"[me](homepage.md), [web](https://example.com/a.md), [img](logo.png) and "
                b"`[code](guides/on boarding.md)`.\n"
                b"\n"
                b"[m]: ./margin.md\n"
            ),
            "wiki/guides/on boarding.md": b"Back [home](../homepage.md).",
            "wiki/margin.md": b"---\nname: glossary/margin\n---\n",
        }
    )

    pages = {page.name: page.content for page in bundle.fragments()["fragment.json"].pages}

    assert pages == {
        "homepage": (
            'See [*the* guide](page:guides/on%20boarding#setup "Start here"), '
            "[margin](page:glossary/margin), [me](page:homepage), "
            "[web](https://example.com/a.md), [img](logo.png) and "
            "`[code](guides/on boarding.md)`.\n"
            "\n"
            "[m]: ./margin.md\n"
        ),
        "guides/on boarding": "Back [home](page:homepage).",
        "glossary/margin": "",
        "inline": "[home](page:homepage)",
    }
    homepage = next(obj for obj in load_bundle(bundle) if obj.id == names.object_id("p:homepage"))
    assert [link.target for link in homepage.associations()] == [
        names.object_id("p:guides/on boarding"),
        names.object_id("p:glossary/margin"),
        names.object_id("p:homepage"),
    ]


def test_a_relative_link_to_a_markdown_file_must_be_to_a_page() -> None:
    bundle = Bundle(
        {
            "fragment.json": _json(_fragment(pages=[{"path": "a.md"}])),
            "a.md": b"See [b](b.md).",
            "b.md": b"",
        }
    )

    with pytest.raises(ValueError, match=r"Page 'a' links to `b.md`, which isn't a page's file"):
        load_bundle(bundle)


def test_a_relative_link_to_a_file_of_several_pages_is_ambiguous() -> None:
    bundle = Bundle(
        {
            "fragment.json": _json(
                _fragment(pages=[{"path": "a.md"}, {"name": "b", "path": "a.md"}])
            ),
            "inline.json": _json(_fragment(pages=[{"name": "c", "content": "[a](a.md)"}])),
            "a.md": b"",
        }
    )

    with pytest.raises(ValueError, match="which is the file of several pages: a, b"):
        load_bundle(bundle)
