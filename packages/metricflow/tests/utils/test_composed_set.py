from collections.abc import Set

from metricflow_sql.utils.composed_set import ComposedSet


def test_empty_composed_set() -> None:
    composed = ComposedSet[int]()

    assert isinstance(composed, Set)
    assert len(composed) == 0
    assert set(composed) == set()


def test_combines_collections_and_deduplicates_values() -> None:
    composed = ComposedSet([1, 2, 3], (2, 3, 4), {4, 5})

    assert len(composed) == 5
    assert set(composed) == {1, 2, 3, 4, 5}


def test_membership_checks_all_collections() -> None:
    composed = ComposedSet([1, 2], [3, 4])

    assert 1 in composed
    assert 4 in composed
    assert 5 not in composed


def test_dict_is_treated_as_a_collection_of_keys() -> None:
    composed = ComposedSet({"alice": 1, "bob": 2}, {"bob", "carol"})

    assert set(composed) == {"alice", "bob", "carol"}


def test_reflects_mutations_to_backing_collections() -> None:
    left = {1, 2}
    right = [2, 3]
    composed = ComposedSet(left, right)

    left.add(4)
    right.append(5)
    left.remove(1)

    assert set(composed) == {2, 3, 4, 5}


def test_inherited_set_operations_return_composed_sets() -> None:
    composed = ComposedSet([1, 2, 3], [3, 4])

    intersection = composed & {2, 4, 6}
    union = composed | {5}

    assert isinstance(intersection, ComposedSet)
    assert set(intersection) == {2, 4}
    assert isinstance(union, ComposedSet)
    assert set(union) == {1, 2, 3, 4, 5}
