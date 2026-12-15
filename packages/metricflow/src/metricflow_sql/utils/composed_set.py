"""A read-only set view composed from multiple collections."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Iterator, Set


class ComposedSet[T](Set[T]):
    """Treat several collections as one deduplicated, read-only set."""

    __slots__ = ("_collections",)

    def __init__(self, *collections: Collection[T]) -> None:
        self._collections = collections

    def __contains__(self, value: object) -> bool:
        return any(value in collection for collection in self._collections)

    def __iter__(self) -> Iterator[T]:
        seen: set[T] = set()
        for collection in self._collections:
            for value in collection:
                if value not in seen:
                    seen.add(value)
                    yield value

    def __len__(self) -> int:
        return sum(1 for _ in self)

    @classmethod
    def _from_iterable[S](cls, values: Iterable[S]) -> ComposedSet[S]:
        return ComposedSet(frozenset(values))
