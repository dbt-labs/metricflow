from collections.abc import MutableSet

import pytest

from metricflow_sql.utils.ordered_set import OrderedSet


def test_empty() -> None:
    s = OrderedSet[str]()

    assert isinstance(s, MutableSet)
    assert len(s) == 0
    assert list(s) == []
    assert not s


def test_constructor_preserves_first_occurrence_order() -> None:
    s = OrderedSet(["b", "a", "b", "c", "a"])

    assert list(s) == ["b", "a", "c"]
    assert len(s) == 3


def test_constructor_accepts_generator() -> None:
    s = OrderedSet(x % 3 for x in range(6))

    assert list(s) == [0, 1, 2]


def test_membership() -> None:
    s = OrderedSet(["a", "b"])

    assert "a" in s
    assert "c" not in s


def test_add_preserves_existing_position() -> None:
    s = OrderedSet(["b", "a"])

    s.add("c")
    s.add("b")

    assert list(s) == ["b", "a", "c"]


def test_discard_and_reinsert_moves_to_end() -> None:
    s = OrderedSet(["a", "b", "c"])

    s.discard("b")
    assert list(s) == ["a", "c"]

    s.discard("missing")
    assert list(s) == ["a", "c"]

    s.add("b")
    assert list(s) == ["a", "c", "b"]


def test_remove() -> None:
    s = OrderedSet(["a", "b"])

    s.remove("a")
    assert list(s) == ["b"]

    with pytest.raises(KeyError):
        s.remove("missing")


def test_pop() -> None:
    s = OrderedSet(["a", "b"])

    value = s.pop()

    assert value in {"a", "b"}
    assert value not in s
    assert len(s) == 1

    s.pop()
    with pytest.raises(KeyError):
        s.pop()


def test_clear() -> None:
    s = OrderedSet(["a", "b"])

    s.clear()
    s.clear()  # Clearing an empty set is also valid.

    assert list(s) == []
    assert len(s) == 0


def test_equality_ignores_order() -> None:
    s = OrderedSet(["a", "b"])

    assert s == OrderedSet(["b", "a"])
    assert s == {"a", "b"}
    assert {"a", "b"} == s
    assert s == frozenset({"a", "b"})
    assert s != {"a"}
    assert s != ["a", "b"]


def test_set_comparisons() -> None:
    s = OrderedSet(["a", "b"])

    assert s <= {"a", "b"}
    assert s < {"a", "b", "c"}
    assert s >= {"a", "b"}
    assert s > {"a"}
    assert s.isdisjoint({"c", "d"})
    assert not s.isdisjoint({"b", "c"})


def test_set_operations() -> None:
    left = OrderedSet(["a", "b"])
    right = OrderedSet(["b", "c"])

    results = [
        (left | right, {"a", "b", "c"}),
        (left & right, {"b"}),
        (left - right, {"a"}),
        (left ^ right, {"a", "c"}),
    ]

    for result, expected in results:
        assert isinstance(result, OrderedSet)
        assert result == expected

    assert list(left) == ["a", "b"]
    assert list(right) == ["b", "c"]


def test_union_order() -> None:
    result = OrderedSet(["b", "a"]) | OrderedSet(["c", "a", "d"])

    assert list(result) == ["b", "a", "c", "d"]


def test_in_place_operations() -> None:
    s = OrderedSet(["a", "b"])
    original = s

    s |= OrderedSet(["b", "c"])
    assert list(s) == ["a", "b", "c"]

    s &= {"b", "c"}
    assert list(s) == ["b", "c"]

    s -= {"b"}
    assert list(s) == ["c"]

    s ^= OrderedSet(["c", "d", "e"])
    assert list(s) == ["d", "e"]

    assert s is original


def test_instances_have_independent_storage() -> None:
    first = OrderedSet(["a"])
    second = OrderedSet(first)

    first.add("b")
    second.add("c")

    assert list(first) == ["a", "b"]
    assert list(second) == ["a", "c"]


def test_unhashable_elements_are_rejected() -> None:
    with pytest.raises(TypeError):
        OrderedSet([[1]])

    s = OrderedSet[list[int]]()
    with pytest.raises(TypeError):
        s.add([1])


def test_repr() -> None:
    assert repr(OrderedSet()) == "OrderedSet([])"
    assert repr(OrderedSet(["b", "a"])) == "OrderedSet(['b', 'a'])"
