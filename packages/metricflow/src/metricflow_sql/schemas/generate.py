"""Generates the JSON Schema artifact for fragment documents.

The artifact is checked into the repo so consumers can validate fragments without
installing the package. Regenerate it after changing the schema models:

    uv run python -m metricflow_sql.schemas.generate
"""

from __future__ import annotations

import inspect
import json
import logging
from pathlib import Path
from typing import Any

import msgspec

from metricflow_sql import schemas
from metricflow_sql.schemas.load import Fragment

logger = logging.getLogger(__name__)

# Lives beside the schema modules; the fragment document is versioned internally
# via the `schema_version` discriminator, so one artifact covers all versions.
ARTIFACT = Path(schemas.__file__).parent / "fragment.schema.json"


def fragment_jsonschema() -> dict[str, Any]:
    """JSON Schema for fragment documents, derived from the versioned structs."""
    # `msgspec.json.schema` is typed as returning `Any`.
    jsonschema: dict[str, Any] = msgspec.json.schema(Fragment)
    return {key: _clean_descriptions(value) for key, value in jsonschema.items()}


type JsonValue = dict[str, JsonValue] | list[JsonValue] | str | int | float | bool | None


def _clean_descriptions(node: JsonValue) -> JsonValue:
    """Dedents `description` fields.

    msgspec uses struct docstrings verbatim as descriptions, indentation and all;
    `inspect.cleandoc` strips the class-body indentation.
    """
    match node:
        case dict():
            return {
                key: inspect.cleandoc(value)
                if key == "description" and type(value) is str
                else _clean_descriptions(value)
                for key, value in node.items()
            }
        case list():
            return [_clean_descriptions(item) for item in node]
        case _:
            return node


def serialize(jsonschema: dict[str, Any]) -> str:
    """Renders a JSON Schema deterministically, matching the artifact format."""
    return json.dumps(jsonschema, indent=2, sort_keys=True) + "\n"


def main() -> None:
    ARTIFACT.write_text(serialize(fragment_jsonschema()))
    logger.info("Wrote %s", ARTIFACT)


if __name__ == "__main__":
    main()
