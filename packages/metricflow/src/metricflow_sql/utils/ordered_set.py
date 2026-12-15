from collections.abc import Iterable, Iterator, MutableSet


class OrderedSet[T](MutableSet[T]):
    def __init__(self, iterable: Iterable[T] = ()) -> None:
        self._data: dict[T, None] = dict.fromkeys(iterable)

    def __contains__(self, value: object) -> bool:
        return value in self._data

    def __iter__(self) -> Iterator[T]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def add(self, value: T) -> None:
        self._data[value] = None

    def discard(self, value: T) -> None:
        self._data.pop(value, None)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({list(self)!r})"
