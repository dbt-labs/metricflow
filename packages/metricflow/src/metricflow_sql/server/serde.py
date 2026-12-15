"""
JSON representation of registry objects for the API.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, NotRequired, TypedDict, assert_never

from sqlglot import exp

from metricflow_sql.objects.base import Backlink, BaseObject, Link
from metricflow_sql.objects.constellation import Assignment, Constellation, Fact, Metric, Role
from metricflow_sql.objects.dataset import (
    Calculation,
    Column,
    DatasetKey,
    KeyCondition,
    Parameter,
    Relationship,
    Table,
    View,
)
from metricflow_sql.objects.document_index import DocumentIndex
from metricflow_sql.objects.entity import Attribute, Entity, Source
from metricflow_sql.objects.field_selector import Exclude, FieldSelector, Include, IncludeAll
from metricflow_sql.objects.wiki import Page
from metricflow_sql.registry.registry import SearchHit

logger = logging.getLogger(__name__)


class ObjectDoc(TypedDict):
    id: str
    type: str
    label: str | None
    description: str | None
    meta: dict[str, Any] | None
    spec: dict[str, Any]


class LinkDoc(TypedDict):
    target: str
    label: str | None


class BackLinkDoc(TypedDict):
    source: str
    label: str | None


class SearchHitDoc(TypedDict):
    id: str
    type: str
    label: str | None
    description: str | None
    # The id of the dataset, constellation or entity the object lives on, if any.
    parent: str | None
    # A page's matching passage, and its heading trail when it's under a heading. Other objects
    # index only their names, label and description, which the fields above already give.
    section: NotRequired[list[str]]
    text: NotRequired[str]
    score: float


def object_to_json(obj: BaseObject, dialect: str) -> ObjectDoc:
    """`obj` with its type-specific `spec`, its names written in the registry's `dialect`."""
    return {
        "id": obj.id.text(),
        "type": type(obj).__name__,
        "label": obj.label,
        "description": obj.description,
        "meta": obj.meta,
        "spec": _Spec(dialect).to_json(obj),
    }


def links_to_json(links: list[Link], dialect: str) -> list[LinkDoc]:
    return [{"target": link.target.text(), "label": link.label} for link in links]


def backlinks_to_json(backlinks: list[Backlink], dialect: str) -> list[BackLinkDoc]:
    return [{"source": backlink.source.text(), "label": backlink.label} for backlink in backlinks]


def hit_to_json(hit: SearchHit, dialect: str) -> SearchHitDoc:
    parent = hit.id.parent
    doc: SearchHitDoc = {
        "id": hit.id.text(),
        "type": hit.type,
        "label": hit.label,
        "description": hit.description,
        "parent": None if parent is None else parent.text(),
        "score": hit.score,
    }
    if hit.type == Page.__name__:
        if hit.section:
            doc["section"] = list(hit.section)
        doc["text"] = hit.text
    return doc


def sql_text(expression: exp.Expr | None, dialect: str) -> str | None:
    """The expression's source text when it was parsed from one, else SQL in `dialect`."""
    if expression is None:
        return None
    match expression.meta:
        case {"sql": str(sql)}:
            return sql
        case _:
            return expression.sql(dialect)


@dataclass(frozen=True)
class _Spec:
    dialect: str

    def name(self, name: exp.Table | exp.Identifier) -> str:
        return name.sql(self.dialect)

    def sql(self, expression: exp.Expr | None) -> str | None:
        return sql_text(expression, self.dialect)

    def field_selector(self, rule: FieldSelector) -> str:
        """The fragment spelling of `rule` - the inverse of `field_selector_from_str`."""
        match rule:
            case IncludeAll():
                return "*"
            case Include(field=field):
                return self.name(field)
            case Exclude(field=field):
                return f"!{self.name(field)}"
            case _:
                assert_never(rule)

    def parameters(self, parameters: dict[exp.Identifier, Parameter]) -> dict[str, Any]:
        return {
            self.name(name): {
                "datatype": self.sql(parameter.datatype),
                "default": self.sql(parameter.default),
            }
            for name, parameter in parameters.items()
        }

    def key(self, key: DatasetKey | None) -> list[Any]:
        """The fragment spelling of `key`, e.g. `['user_id', {'params': [...], 'on': '...'}]`."""
        parts: list[Any] = []
        for part in key.parts if key is not None else ():
            match part:
                case exp.Identifier():
                    parts.append(self.name(part))
                case KeyCondition():
                    params = [
                        {"name": self.name(name), "datatype": self.sql(parameter.datatype)}
                        for name, parameter in part.parameters.items()
                    ]
                    parts.append({"params": params, "on": self.sql(part.on)})
        return parts

    def to_json(self, obj: BaseObject) -> dict[str, Any]:
        name, sql = self.name, self.sql
        match obj:
            case Table():
                return {
                    "name": name(obj.name),
                    "location": sql(obj.location),
                    "parameters": self.parameters(obj.parameters),
                    "primary_key": self.key(obj.primary_key),
                    "unique_keys": [self.key(key) for key in obj.unique_keys],
                }
            case View():
                return {
                    "name": name(obj.name),
                    "sql": obj.sql,
                    "dialect": obj.dialect,
                    "parameters": self.parameters(obj.parameters),
                    "primary_key": self.key(obj.primary_key),
                    "unique_keys": [self.key(key) for key in obj.unique_keys],
                }
            case Column():
                return {
                    "dataset": name(obj.dataset),
                    "name": name(obj.name),
                    "datatype": sql(obj.datatype),
                }
            case Calculation():
                return {
                    "dataset": name(obj.dataset),
                    "name": name(obj.name),
                    "expr": sql(obj.expr),
                    "datatype": sql(obj.datatype),
                }
            case Relationship():
                return {
                    "dataset": name(obj.dataset),
                    "name": name(obj.name),
                    "target": name(obj.target),
                    "key": {name(key): sql(expr) for key, expr in obj.key.items()},
                    "cardinality": obj.cardinality,
                    "always_matches": obj.always_matches,
                }
            case Entity():
                return {
                    "name": name(obj.name),
                    "key": {
                        name(key): {"datatype": sql(column.datatype), "optional": column.optional}
                        for key, column in obj.key.items()
                    },
                }
            case Source():
                return {
                    "dataset": name(obj.dataset),
                    "entity": name(obj.entity),
                    "on": sql(obj.on),
                }
            case Attribute():
                return {
                    "entity": name(obj.entity),
                    "name": name(obj.name),
                    "expr": sql(obj.expr),
                    "datatype": sql(obj.datatype),
                }
            case Constellation():
                return {
                    "name": name(obj.name),
                    "imports": [
                        {
                            "constellation": name(import_.constellation),
                            "fields": [self.field_selector(rule) for rule in import_.fields],
                        }
                        for import_ in obj.imports
                    ],
                }
            case Role():
                return {
                    "constellation": name(obj.constellation),
                    "name": name(obj.name),
                    "datatype": sql(obj.datatype),
                }
            case Metric():
                return {
                    "constellation": name(obj.constellation),
                    "name": name(obj.name),
                    "expr": sql(obj.expr),
                    "datatype": sql(obj.datatype),
                }
            case Fact():
                return {
                    "constellation": name(obj.constellation),
                    "name": name(obj.name),
                    "dataset": name(obj.dataset),
                }
            case Assignment():
                return {
                    "constellation": name(obj.constellation),
                    "fact": name(obj.fact),
                    "role": name(obj.role),
                    "expr": sql(obj.expr),
                }
            case Page():
                return {
                    "name": obj.name,
                    "content": obj.content,
                    "content_type": obj.content_type,
                }
            case DocumentIndex():
                return {
                    "dataset": name(obj.dataset),
                    "document_id": name(obj.document_id) if obj.document_id is not None else None,
                    "title": name(obj.title),
                    "content": name(obj.content),
                    "url": name(obj.url),
                }
            case _:
                raise ValueError(f"Unknown object type: {type(obj).__name__}")
