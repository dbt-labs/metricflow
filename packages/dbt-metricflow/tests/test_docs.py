"""`dbtsl docs` prints the docs' `llms-full.txt`, which the wheel ships, a page at a time."""

from __future__ import annotations

from pathlib import Path

import pytest

# dbt is only installed in the plugin's own environment: `task mfsql:test-dbt`.
pytest.importorskip("dbt.cli.main")
cli = pytest.importorskip("dbt_metricflow_sql.cli")
docs = pytest.importorskip("dbt_metricflow_sql.docs")

LLMS_FULL = """<SYSTEM>This is the full developer documentation for MetricFlow</SYSTEM>

# Concepts

Datasets are tables.

```yaml
# Not a page: a comment, in a code block.
datasets: []
```

## Datasets

More.

# Dataset Reference

A dataset's fields.
"""


@pytest.fixture
def docs_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Stands in for the package's `llms-full.txt`, which only a bundled install has."""
    path = tmp_path.joinpath(docs.DOCS_FILE)
    path.write_text(LLMS_FULL, encoding="utf-8")
    monkeypatch.setattr(docs, "docs_path", lambda: path)
    return path


def test_pages_split_at_each_title_outside_code() -> None:
    pages = docs.split_pages(LLMS_FULL)

    assert [(page.name, page.title) for page in pages] == [
        ("concepts", "Concepts"),
        ("dataset-reference", "Dataset Reference"),
    ]
    assert pages[0].text.startswith("# Concepts\n")
    assert "# Not a page" in pages[0].text
    assert "## Datasets" in pages[0].text
    assert pages[1].text == "# Dataset Reference\n\nA dataset's fields.\n"


def test_docs_lists_the_pages(docs_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["docs"]) == 0

    out = capsys.readouterr().out
    assert "  concepts           Concepts\n" in out
    assert "  dataset-reference  Dataset Reference\n" in out
    assert "fragment.schema.json" in out


def test_docs_prints_a_page(docs_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["docs", "dataset-reference"]) == 0

    assert capsys.readouterr().out == "# Dataset Reference\n\nA dataset's fields.\n"


def test_docs_all_prints_every_page(docs_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["docs", "--all"]) == 0

    out = capsys.readouterr().out
    assert out.startswith("# Concepts\n")
    assert "<SYSTEM>" not in out
    assert out.endswith("# Dataset Reference\n\nA dataset's fields.\n")


def test_an_unknown_page_fails(docs_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["docs", "nope"]) == 1

    assert "no docs page nope, only concepts, dataset-reference" in capsys.readouterr().err


def test_an_install_without_docs_says_how_to_build_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(docs, "docs_path", lambda: tmp_path / docs.DOCS_FILE)

    assert cli.main(["docs"]) == 1

    assert "task mfsql:bundle-docs" in capsys.readouterr().err
