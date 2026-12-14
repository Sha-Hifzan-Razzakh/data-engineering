"""Clustering, the cluster guard and stable counterparty ids, without a database."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from decimal import Decimal

import pytest

pytest.importorskip("networkx")

from e1.p5.cluster import Edge, assign_ids, best_edge, cluster, connected_components

NO_LEI: dict[str, frozenset[str]] = {}


def edge(a: str, b: str, method: str = "fuzzy_auto", score: str = "0.95") -> Edge:
    left, right = sorted((a, b))
    return Edge(left, right, f"{left}|{right}", method, Decimal(score))


def ids(start: int = 100) -> Callable[[], str]:
    counter = iter(range(start, start + 1000))
    return lambda: f"CP{next(counter):08d}"


def comps(*groups: Iterable[str]) -> list[frozenset[str]]:
    return [frozenset(g) for g in groups]


def test_components_follow_edges() -> None:
    got = connected_components(["a", "b", "c", "d"], [edge("a", "b"), edge("b", "c")])
    assert got == comps({"a", "b", "c"}, {"d"})


def test_unchanged_inputs_keep_every_id() -> None:
    prior = {"a": "CP00000001", "b": "CP00000001", "c": "CP00000002"}
    result = assign_ids(comps({"a", "b"}, {"c"}), prior, ids())
    assert set(result.ids.values()) == {"CP00000001", "CP00000002"}
    assert set(result.member_kind.values()) == {"carried"}
    assert result.events == []


def test_new_records_get_new_ids_and_created_events() -> None:
    result = assign_ids(comps({"a", "b"}, {"c"}), {}, ids(), [edge("a", "b")])
    assert result.ids[frozenset({"a", "b"})] == "CP00000100"
    assert result.ids[frozenset({"c"})] == "CP00000101"
    causes = {e.counterparty_id: e.cause for e in result.events if e.event_type == "created"}
    assert causes == {"CP00000100": "fuzzy_auto", "CP00000101": "new_record"}


def test_split_keeps_the_larger_part_and_reports_unmerged() -> None:
    prior = {m: "CP00000001" for m in ("a", "b", "c")}
    # A reviewer rejected c-a: c leaves; a and b keep the id.
    result = assign_ids(
        comps({"a", "b"}, {"c"}), prior, ids(), [edge("a", "b")], {frozenset({"a", "c"}): 7}
    )
    assert result.ids[frozenset({"a", "b"})] == "CP00000001"
    assert result.ids[frozenset({"c"})] == "CP00000100"
    assert result.member_kind == {"a": "carried", "b": "carried", "c": "split_new"}
    (event,) = result.events
    assert (event.event_type, event.counterparty_id, event.related_counterparty_id) == (
        "unmerged",
        "CP00000100",
        "CP00000001",
    )
    assert event.cause == "reviewer"
    assert event.review_id == 7
    assert event.source_keys_moved == ("c",)


def test_split_without_a_reviewer_is_a_plain_split() -> None:
    prior = {m: "CP00000001" for m in ("a", "b", "c")}
    result = assign_ids(comps({"a", "b"}, {"c"}), prior, ids(), [edge("a", "b")])
    assert [e.event_type for e in result.events] == ["split"]


def test_merge_keeps_the_larger_previous_cluster() -> None:
    prior = {"a": "CP00000002", "b": "CP00000002", "c": "CP00000001"}
    result = assign_ids(comps({"a", "b", "c"}), prior, ids(), [edge("a", "c"), edge("a", "b")])
    assert result.ids[frozenset({"a", "b", "c"})] == "CP00000002"
    assert result.member_kind == {
        "a": "merge_survivor",
        "b": "merge_survivor",
        "c": "merge_retired",
    }
    (event,) = result.events
    assert (event.event_type, event.counterparty_id, event.related_counterparty_id) == (
        "merged",
        "CP00000002",
        "CP00000001",
    )
    assert event.source_keys_moved == ("c",)


def test_merge_of_equal_clusters_keeps_the_smaller_id() -> None:
    prior = {"a": "CP00000005", "b": "CP00000003"}
    result = assign_ids(comps({"a", "b"}), prior, ids(), [edge("a", "b")])
    assert result.ids[frozenset({"a", "b"})] == "CP00000003"


def test_vanished_records_retire_their_id() -> None:
    result = assign_ids(comps({"a"}), {"a": "CP00000001", "z": "CP00000009"}, ids())
    assert [(e.event_type, e.counterparty_id, e.cause) for e in result.events] == [
        ("retired", "CP00000009", "source_removed")
    ]


def test_giant_cluster_is_not_merged_and_goes_to_review() -> None:
    members = [f"fdic:{i:02d}" for i in range(6)]
    edges = [edge(members[i], members[i + 1]) for i in range(5)]
    prior = {members[0]: "CP00000001", members[1]: "CP00000001"}
    result = cluster(members, edges, NO_LEI, prior, max_cluster_size=4)
    # Last run's pair stays together; the new records stand alone.
    assert frozenset(members[:2]) in result.components
    assert len(result.components) == 5
    (flag,) = result.flags
    assert flag.reason == "giant_cluster"
    assert len(flag.queued) == 4  # every edge except the one inside last run's group
    assert result.edges == [edges[0]]
    assert set(result.guard_reason.values()) == {"giant_cluster"}


def test_two_leis_in_one_cluster_go_to_review() -> None:
    leis = {"gleif:L1": frozenset({"L1"}), "gleif:L2": frozenset({"L2"})}
    edges = [edge("fdic:1", "gleif:L1"), edge("fdic:1", "gleif:L2")]
    result = cluster(["fdic:1", "gleif:L1", "gleif:L2"], edges, leis, {}, max_cluster_size=25)
    assert result.components == comps({"fdic:1"}, {"gleif:L1"}, {"gleif:L2"})
    (flag,) = result.flags
    assert flag.reason == "multiple_lei"
    assert set(flag.queued) == set(edges)


def test_same_lei_twice_is_not_a_conflict() -> None:
    leis = {"gleif:L1": frozenset({"L1"}), "fdic:1": frozenset({"L1"})}
    result = cluster(["fdic:1", "gleif:L1"], [edge("fdic:1", "gleif:L1")], leis, {}, 25)
    assert result.flags == []
    assert result.components == comps({"fdic:1", "gleif:L1"})


def test_edges_to_records_not_in_this_run_are_ignored() -> None:
    result = cluster(["a"], [edge("a", "gone")], NO_LEI, {}, 25)
    assert result.components == comps({"a"})
    assert result.edges == []


def test_every_record_lands_in_exactly_one_component() -> None:
    members = [f"cfpb:{i}" for i in range(30)]
    edges = [edge(members[i], members[i + 1]) for i in range(0, 29, 2)]
    result = cluster(members, edges, NO_LEI, {}, 25)
    flat = [m for c in result.components for m in c]
    assert sorted(flat) == sorted(members)


def test_best_edge_prefers_reviewer_then_deterministic_then_score() -> None:
    edges = [
        edge("a", "b", "fuzzy_auto", "0.99"),
        edge("a", "c", "deterministic", "1.0"),
        edge("a", "d", "reviewer", "0.85"),
    ]
    best = best_edge("a", edges)
    assert best is not None and best.method == "reviewer"
    assert best_edge("z", edges) is None
