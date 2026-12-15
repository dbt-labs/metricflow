"""Document indexes declared in bundles and stored in the registry."""

from __future__ import annotations

from dataclasses import dataclass

from sqlglot import exp

from metricflow_sql.objects.base import BaseObject, Id, Path, Prefix
from metricflow_sql.objects.dataset import Table, View
from metricflow_sql.utils.ordered_set import OrderedSet


@dataclass(frozen=True)
class DocumentIndex(BaseObject):
    """A dataset's rows, searchable as documents, each named by the dataset's fields."""

    # The dataset, as the registry names it, e.g. `"public"."notion_page"`.
    dataset: exp.Table
    document_id: exp.Identifier | None
    title: exp.Identifier
    content: exp.Identifier
    url: exp.Identifier

    @property
    def id(self) -> Id:
        return Id(Prefix.DOCUMENT_INDEX, (self.dataset,))

    @property
    def source_id(self) -> Id:
        return Id(Prefix.TABLE, (self.dataset,))

    def dependencies(self) -> OrderedSet[Id | Path]:
        deps: OrderedSet[Id | Path] = OrderedSet([self.source_id])
        for field in (self.document_id, self.title, self.content, self.url):
            if field is not None:
                deps.add(Id(Prefix.FIELD, (self.dataset, field)))
        return deps

    def effective_document_id(self, dataset: BaseObject | None) -> exp.Identifier:
        """Use the authored ID, or inherit it from the current source dataset."""
        if self.document_id is not None:
            return self.document_id
        if isinstance(dataset, Table | View) and dataset.primary_key is not None:
            match dataset.primary_key.parts:
                case (exp.Identifier() as key,):
                    return key
        raise ValueError(
            f"Document index {self.id.text()} requires an explicit ID or a single-field dataset key"
        )
