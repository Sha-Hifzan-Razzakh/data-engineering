"""Step 5 of counterparty matching: clusters, the cluster guard and stable counterparty ids.

The graph's nodes are this run's source records (``source:source_key``); its edges are the
pairs that match this run: threshold auto-matches, deterministic matches and reviewer
``match`` decisions, minus reviewer ``no_match`` decisions. Connected components are the
clusters.

Guard (rules M04, M07): a component over ``max_cluster_size`` records, or holding two
different LEIs, is not merged. Its members keep last run's grouping (new members stand
alone) and every edge that would have joined two of those groups goes to review.

Stable ids (ADR-036): each previous counterparty_id goes to the component holding most of
its records. A component that receives one id carries it; one that receives several keeps
the id of the larger previous cluster and retires the others (``merged`` events); one that
receives none gets a new id from ``silver.counterparty_id_seq``. Records that moved away
from their previous id are ``split`` (or ``unmerged`` when a reviewer's ``no_match`` caused
it).
"""

from __future__ import annotations

import json
import logging
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import psycopg
from psycopg import sql

log = logging.getLogger(__name__)

METHOD_PRIORITY = {"reviewer": 0, "deterministic": 1, "fuzzy_auto": 2}


@dataclass(frozen=True, order=True)
class Edge:
    """A matched pair; ``left`` < ``right`` as ``source:source_key`` strings."""

    left: str
    right: str
    pair_id: str
    method: str  # deterministic | fuzzy_auto | reviewer
    score: Decimal | None = None
    review_id: int | None = None


@dataclass(frozen=True)
class GuardFlag:
    """A component the guard refused to merge."""

    reason: str  # giant_cluster | multiple_lei
    members: frozenset[str]
    queued: tuple[Edge, ...]


@dataclass(frozen=True)
class Event:
    event_type: str
    counterparty_id: str
    related_counterparty_id: str | None
    source_keys_moved: tuple[str, ...]
    cause: str
    review_id: int | None = None


@dataclass
class Assignment:
    """Result of :func:`assign_ids`."""

    ids: dict[frozenset[str], str] = field(default_factory=dict)
    member_kind: dict[str, str] = field(default_factory=dict)  # entity -> id_assignment
    events: list[Event] = field(default_factory=list)


@dataclass(frozen=True)
class ClusterResult:
    components: list[frozenset[str]]
    edges: list[Edge]  # edges kept inside the final components
    flags: list[GuardFlag]
    guard_reason: dict[str, str]  # entity -> reason, for members of flagged components


# --------------------------------------------------------------------------- pure logic


def _component_key(c: frozenset[str]) -> str:
    return min(c)


def connected_components(entities: Iterable[str], edges: Iterable[Edge]) -> list[frozenset[str]]:
    """Components of the match graph, sorted by their smallest member."""
    import networkx as nx  # match extra; imported here so the module loads without it

    g = nx.Graph()
    g.add_nodes_from(entities)
    for e in edges:
        if e.left in g and e.right in g:
            g.add_edge(e.left, e.right)
    return sorted((frozenset(c) for c in nx.connected_components(g)), key=_component_key)


def _violation(
    members: frozenset[str], leis: Mapping[str, frozenset[str]], max_size: int
) -> str | None:
    if len(members) > max_size:
        return "giant_cluster"
    found: set[str] = set()
    for m in members:
        found |= leis.get(m, frozenset())
    if len(found) > 1:
        return "multiple_lei"
    return None


def cluster(
    entities: Iterable[str],
    edges: Sequence[Edge],
    leis: Mapping[str, frozenset[str]],
    prior: Mapping[str, str],
    max_cluster_size: int,
) -> ClusterResult:
    """Build the components and apply the guard (rules M04, M07)."""
    nodes = sorted(set(entities))
    node_set = set(nodes)
    live = sorted(e for e in edges if e.left in node_set and e.right in node_set)
    final: list[frozenset[str]] = []
    flags: list[GuardFlag] = []
    guard_reason: dict[str, str] = {}
    for comp in connected_components(nodes, live):
        reason = _violation(comp, leis, max_cluster_size)
        if reason is None:
            final.append(comp)
            continue
        # Not merged: members keep last run's grouping; new members stand alone.
        groups: dict[str, set[str]] = defaultdict(set)
        for m in comp:
            groups[prior.get(m, f"new:{m}")].add(m)
        parts: list[frozenset[str]] = []
        for g in groups.values():
            part = frozenset(g)
            if _violation(part, leis, max_cluster_size) is None:
                parts.append(part)
            else:  # even last run's grouping breaks the rule: every record stands alone
                parts.extend(frozenset({m}) for m in part)
        part_of = {m: i for i, p in enumerate(parts) for m in p}
        queued = tuple(e for e in live if e.left in comp and part_of[e.left] != part_of[e.right])
        flags.append(GuardFlag(reason, comp, queued))
        for m in comp:
            guard_reason[m] = reason
        final.extend(parts)
        log.warning(
            "cluster guard (%s): %d records not merged, %d pairs queued for review",
            reason,
            len(comp),
            len(queued),
        )
    final.sort(key=_component_key)
    comp_of = {m: i for i, c in enumerate(final) for m in c}
    kept = [e for e in live if comp_of[e.left] == comp_of[e.right]]
    return ClusterResult(final, kept, flags, guard_reason)


def component_cause(members: frozenset[str], edges: Iterable[Edge]) -> str:
    """Event cause for a component: its strongest edge method, or ``new_record``."""
    methods = {e.method for e in edges if e.left in members and e.right in members}
    if not methods:
        return "new_record"
    return min(methods, key=lambda m: METHOD_PRIORITY[m])


def assign_ids(
    components: Sequence[frozenset[str]],
    prior: Mapping[str, str],
    new_id: Callable[[], str],
    edges: Sequence[Edge] = (),
    no_match: Mapping[frozenset[str], int] | None = None,
) -> Assignment:
    """Carry previous counterparty ids forward (ADR-036).

    ``prior`` maps a record to last run's counterparty_id (records absent last run are
    missing). ``no_match`` maps the two records of each reviewer ``no_match`` decision to
    its review_id, so a split it caused is reported as ``unmerged``.
    """
    no_match = no_match or {}
    comps = sorted(components, key=_component_key)
    prior_size = Counter(prior.values())

    # Where each previous id's records went, and which component holds most of them.
    counts: dict[str, Counter[int]] = defaultdict(Counter)
    for idx, comp in enumerate(comps):
        for m in comp:
            p = prior.get(m)
            if p is not None:
                counts[p][idx] += 1
    home: dict[str, int] = {
        p: min(c.items(), key=lambda kv: (-kv[1], _component_key(comps[kv[0]])))[0]
        for p, c in counts.items()
    }
    claims: dict[int, list[str]] = defaultdict(list)
    for p, idx in sorted(home.items()):
        claims[idx].append(p)

    out = Assignment()
    retired_into: dict[str, str] = {}
    for idx, comp in enumerate(comps):
        cause = component_cause(comp, edges)
        claimants = claims.get(idx, [])
        if not claimants:
            cp = new_id()
            if not any(m in prior for m in comp):
                out.events.append(Event("created", cp, None, tuple(sorted(comp)), cause))
        elif len(claimants) == 1:
            cp = claimants[0]
        else:
            ranked = sorted(claimants, key=lambda p: (-prior_size[p], -counts[p][idx], p))
            cp = ranked[0]
            for retired in ranked[1:]:
                retired_into[retired] = cp
                moved = tuple(sorted(m for m in comp if prior.get(m) == retired))
                out.events.append(Event("merged", cp, retired, moved, cause))
        out.ids[comp] = cp
        merged_here = len(claimants) > 1
        for m in comp:
            p = prior.get(m)
            if p is None:
                kind = "new"
            elif p == cp:
                kind = "merge_survivor" if merged_here else "carried"
            elif retired_into.get(p) == cp:
                kind = "merge_retired"
            else:
                kind = "split_new"
            out.member_kind[m] = kind

    # Splits: records that left their previous id for a component it doesn't own.
    for p, idx_counts in sorted(counts.items()):
        home_comp = comps[home[p]]
        for idx in sorted(idx_counts):
            if idx == home[p]:
                continue
            comp = comps[idx]
            moved = tuple(sorted(m for m in comp if prior.get(m) == p))
            review_id = _unmerge_review(moved, home_comp, no_match)
            if review_id is not None:
                out.events.append(Event("unmerged", out.ids[comp], p, moved, "reviewer", review_id))
            else:
                out.events.append(
                    Event("split", out.ids[comp], p, moved, component_cause(comp, edges))
                )

    # Previous ids left with no records at all.
    for p in sorted(set(prior.values()) - set(counts)):
        out.events.append(Event("retired", p, None, (), "source_removed"))
    return out


def _unmerge_review(
    moved: Sequence[str], home: frozenset[str], no_match: Mapping[frozenset[str], int]
) -> int | None:
    for pair, review_id in sorted(no_match.items(), key=lambda kv: kv[1]):
        a, b = sorted(pair)
        if (a in moved and b in home) or (b in moved and a in home):
            return review_id
    return None


def best_edge(member: str, edges: Iterable[Edge]) -> Edge | None:
    """The edge that best explains a record's place in its cluster."""
    mine = [e for e in edges if member in (e.left, e.right)]
    if not mine:
        return None
    return min(
        mine,
        key=lambda e: (METHOD_PRIORITY[e.method], -(e.score or Decimal(0)), e.pair_id),
    )


# --------------------------------------------------------------------------- database


def load_entities(conn: psycopg.Connection) -> tuple[list[str], dict[str, frozenset[str]]]:
    """This run's records (from ``silver.match_name``) and the LEIs each carries."""
    leis: dict[str, set[str]] = {}
    rows = conn.execute("SELECT source || ':' || source_key, lei FROM silver.match_name").fetchall()
    for entity, lei in rows:
        found = leis.setdefault(entity, set())
        if lei:
            found.add(str(lei).strip())
    entities = sorted(leis)
    return entities, {k: frozenset(v) for k, v in leis.items()}


def load_prior(conn: psycopg.Connection) -> dict[str, tuple[str, int]]:
    """Current xref: record -> (counterparty_id, first_matched_run_id)."""
    rows = conn.execute(
        "SELECT source || ':' || source_key, counterparty_id, first_matched_run_id "
        "FROM silver.counterparty_xref"
    ).fetchall()
    return {r[0]: (r[1], int(r[2])) for r in rows}


def load_edges(conn: psycopg.Connection, run_id: int) -> list[Edge]:
    """Matching pairs of this run: scored matches plus reviewer ``match`` decisions."""
    rows = conn.execute(
        "SELECT p.left_source || ':' || p.left_key, p.right_source || ':' || p.right_key, "
        "s.pair_id, s.decision, s.decision_source, s.total_score, s.review_id "
        "FROM silver.match_score s JOIN silver.match_candidate_pair p USING (run_id, pair_id) "
        "WHERE s.run_id = %s AND s.decision IN ('auto_match', 'forced_match')",
        (run_id,),
    ).fetchall()
    method = {"deterministic": "deterministic", "threshold": "fuzzy_auto", "reviewer": "reviewer"}
    edges = {r[2].strip(): Edge(r[0], r[1], r[2].strip(), method[r[4]], r[5], r[6]) for r in rows}
    # Reviewer matches for pairs blocking didn't produce this run still join the records.
    forced = conn.execute(
        "SELECT r.left_source || ':' || r.left_key, r.right_source || ':' || r.right_key, "
        "d.pair_key, d.review_id FROM ctl.match_decision d "
        "JOIN ctl.match_review r USING (review_id) "
        "WHERE d.valid_to IS NULL AND d.decision = 'match'"
    ).fetchall()
    for left, right, key, review_id in forced:
        key = key.strip()
        if key not in edges:
            edges[key] = Edge(left, right, key, "reviewer", None, review_id)
    return sorted(edges.values())


def load_no_match(conn: psycopg.Connection) -> dict[frozenset[str], int]:
    rows = conn.execute(
        "SELECT r.left_source || ':' || r.left_key, r.right_source || ':' || r.right_key, "
        "d.review_id FROM ctl.match_decision d JOIN ctl.match_review r USING (review_id) "
        "WHERE d.valid_to IS NULL AND d.decision = 'no_match'"
    ).fetchall()
    return {frozenset((a, b)): int(rid) for a, b, rid in rows}


def next_counterparty_id(conn: psycopg.Connection) -> str:
    row = conn.execute(
        "SELECT 'CP' || lpad(nextval('silver.counterparty_id_seq')::text, 8, '0')"
    ).fetchone()
    assert row is not None
    return str(row[0])


@dataclass(frozen=True)
class ClusterSummary:
    components: int
    records: int
    new_ids: int
    events: dict[str, int]
    flags: list[GuardFlag]

    def as_dict(self) -> dict[str, Any]:
        return {
            "components": self.components,
            "records": self.records,
            "new_ids": self.new_ids,
            "events": self.events,
            "guard": [
                {"reason": f.reason, "records": len(f.members), "queued_pairs": len(f.queued)}
                for f in self.flags
            ],
        }


def run_clustering(conn: psycopg.Connection, run_id: int, max_cluster_size: int) -> ClusterSummary:
    """Cluster this run's records and write ``match_cluster``, the xref and events.

    Everything is written in one transaction, so a failure leaves last run's mapping as it
    was. ``conn`` must be autocommit.
    """
    with conn.transaction():
        entities, leis = load_entities(conn)
        prior_rows = load_prior(conn)
        prior = {k: v[0] for k, v in prior_rows.items()}
        edges = load_edges(conn, run_id)
        result = cluster(entities, edges, leis, prior, max_cluster_size)
        new_ids: list[str] = []

        def _new() -> str:
            cp = next_counterparty_id(conn)
            new_ids.append(cp)
            return cp

        assignment = assign_ids(result.components, prior, _new, result.edges, load_no_match(conn))
        _write_cluster(conn, run_id, result, assignment)
        _write_xref(conn, run_id, result, assignment, prior_rows)
        _write_events(conn, run_id, assignment.events)
        _check_m01(conn)
    events = Counter(e.event_type for e in assignment.events)
    return ClusterSummary(
        components=len(result.components),
        records=len(entities),
        new_ids=len(new_ids),
        events=dict(sorted(events.items())),
        flags=result.flags,
    )


def _split(entity: str) -> tuple[str, str]:
    source, key = entity.split(":", 1)
    return source, key


def _write_cluster(
    conn: psycopg.Connection, run_id: int, result: ClusterResult, assignment: Assignment
) -> None:
    cols = (
        "run_id",
        "source",
        "source_key",
        "component_id",
        "counterparty_id",
        "id_assignment",
        "cluster_size",
        "guard_reason",
    )
    with conn.cursor() as cur:
        cur.execute("DELETE FROM silver.match_cluster WHERE run_id = %s", (run_id,))
        copy_sql = sql.SQL("COPY silver.match_cluster ({}) FROM STDIN").format(
            sql.SQL(", ").join(sql.Identifier(c) for c in cols)
        )
        with cur.copy(copy_sql) as copy:
            for idx, comp in enumerate(result.components, start=1):
                cp = assignment.ids[comp]
                for m in sorted(comp):
                    source, key = _split(m)
                    copy.write_row(
                        (
                            run_id,
                            source,
                            key,
                            idx,
                            cp,
                            assignment.member_kind[m],
                            len(comp),
                            result.guard_reason.get(m),
                        )
                    )


def _write_xref(
    conn: psycopg.Connection,
    run_id: int,
    result: ClusterResult,
    assignment: Assignment,
    prior_rows: Mapping[str, tuple[str, int]],
) -> None:
    by_member: dict[str, list[Edge]] = defaultdict(list)
    for e in result.edges:
        by_member[e.left].append(e)
        by_member[e.right].append(e)
    rows: list[tuple[Any, ...]] = []
    for comp in result.components:
        cp = assignment.ids[comp]
        for m in sorted(comp):
            edge = best_edge(m, by_member.get(m, []))
            method = edge.method if edge else "singleton"
            score = edge.score if edge else None
            prev = prior_rows.get(m)
            first = prev[1] if prev else run_id
            source, key = _split(m)
            rows.append((source, key, cp, method, score, first, run_id))
    with conn.cursor() as cur:
        cur.execute(
            "CREATE TEMP TABLE _xref (LIKE silver.counterparty_xref INCLUDING DEFAULTS) "
            "ON COMMIT DROP"
        )
        with cur.copy(
            "COPY _xref (source, source_key, counterparty_id, match_method, score, "
            "first_matched_run_id, last_changed_run_id) FROM STDIN"
        ) as copy:
            for r in rows:
                copy.write_row(r)
        # Records gone from every source this run leave the mapping.
        cur.execute(
            "DELETE FROM silver.counterparty_xref x WHERE NOT EXISTS "
            "(SELECT 1 FROM _xref n WHERE n.source = x.source AND n.source_key = x.source_key)"
        )
        cur.execute(
            "INSERT INTO silver.counterparty_xref AS x (source, source_key, counterparty_id, "
            "match_method, score, first_matched_run_id, last_changed_run_id) "
            "SELECT source, source_key, counterparty_id, match_method, score, "
            "first_matched_run_id, last_changed_run_id FROM _xref "
            "ON CONFLICT (source, source_key) DO UPDATE SET "
            "counterparty_id = EXCLUDED.counterparty_id, match_method = EXCLUDED.match_method, "
            "score = EXCLUDED.score, _updated_at = now(), "
            "last_changed_run_id = CASE WHEN x.counterparty_id = EXCLUDED.counterparty_id "
            "THEN x.last_changed_run_id ELSE EXCLUDED.last_changed_run_id END"
        )


def _write_events(conn: psycopg.Connection, run_id: int, events: Sequence[Event]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO ctl.counterparty_event (run_id, event_type, counterparty_id, "
            "related_counterparty_id, source_keys_moved, cause, review_id) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            [
                (
                    run_id,
                    e.event_type,
                    e.counterparty_id,
                    e.related_counterparty_id,
                    json.dumps(list(e.source_keys_moved)),
                    e.cause,
                    e.review_id,
                )
                for e in events
            ],
        )


class MappingRuleError(RuntimeError):
    """Rule M01 failed: a source record is missing from, or extra in, the xref."""


def _check_m01(conn: psycopg.Connection) -> None:
    """Rule M01: every record of this run maps to exactly one counterparty_id."""
    row = conn.execute(
        "SELECT "
        "(SELECT count(*) FROM (SELECT DISTINCT source, source_key FROM silver.match_name) n "
        " WHERE NOT EXISTS (SELECT 1 FROM silver.counterparty_xref x "
        "   WHERE x.source = n.source AND x.source_key = n.source_key)), "
        "(SELECT count(*) FROM silver.counterparty_xref x WHERE NOT EXISTS "
        "   (SELECT 1 FROM silver.match_name n "
        "    WHERE n.source = x.source AND n.source_key = x.source_key))"
    ).fetchone()
    assert row is not None
    missing, extra = int(row[0]), int(row[1])
    if missing or extra:
        raise MappingRuleError(f"rule M01: {missing} records unmapped, {extra} stale mappings")
