"""ASSIST-02: BM25 tokenizer keeps identifiers; rank fusion."""

from __future__ import annotations

import pytest
from llama_index.core.schema import NodeWithScore, TextNode

from de_assist.retrieval.retriever import identifiers, route
from de_assist.store import fusion
from de_assist.store.sparse import BM25Encoder, term_index, tokenize


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Load gold.fact_transaction daily", ["gold.fact_transaction", "fact_transaction"]),
        ("see ctl.run.", ["ctl.run", "ctl", "run"]),
        ("DAG e1_berka_daily failed", ["e1_berka_daily", "e1", "berka", "daily"]),
        ("airflow/config/dags/e1_berka_daily.yaml", ["e1_berka_daily", "airflow"]),
        ("Pipeline P1 and rule D01a", ["p1", "d01a"]),
        ("run 123", ["run", "123"]),
    ],
)
def test_tokenizer_keeps_identifiers_and_emits_parts(text: str, expected: list[str]) -> None:
    terms = tokenize(text)
    for term in expected:
        assert term in terms, (term, terms)


def test_tokenizer_drops_stopwords_and_stems_parts_only() -> None:
    terms = tokenize("What are the loads of fact_transactions")
    assert "the" not in terms and "what" not in terms
    assert "load" in terms  # stemmed part
    assert "fact_transactions" in terms  # the identifier as written, unstemmed
    assert "transaction" in terms


def test_bm25_query_matches_identifier_documents() -> None:
    enc = BM25Encoder()
    doc_idx, doc_vals = enc.encode_document("dag_id: e1_berka_daily replays one Berka day")
    q_idx, q_vals = enc.encode_query("what does e1_berka_daily do")
    assert term_index("e1_berka_daily") in doc_idx
    assert term_index("e1_berka_daily") in q_idx
    assert all(v == 1.0 for v in q_vals)
    assert doc_idx == sorted(doc_idx) and len(doc_idx) == len(doc_vals)
    # repeated terms saturate (BM25), they do not grow linearly
    one = dict(zip(*enc.encode_document("ledger"), strict=True))[term_index("ledger")]
    many = dict(zip(*enc.encode_document("ledger " * 20), strict=True))[term_index("ledger")]
    assert one < many < 20 * one


def test_identifier_routing() -> None:
    assert identifiers("why did e1_berka_daily fail?") == {"dag": ["e1_berka_daily"]}
    assert "table" in identifiers("rows in gold.fact_transaction")
    assert "table" in identifiers("what is ctl.run")
    assert "pipeline" in identifiers("how reliable was P1 this week")
    assert "run" in identifiers("what happened in run 123")
    assert "rule" in identifiers("which rows failed rule D01a")
    assert identifiers("how do I start Postgres") == {}
    assert route("hybrid", "what does e1_berka_daily do") == "sparse"
    assert route("hybrid", "what does e1_berka_daily do", route_identifiers=False) == "hybrid"
    assert route("hybrid", "how do I start Postgres") == "hybrid"
    assert route("routed", "how do I start Postgres") == "dense"
    assert route("routed", "rows in gold.fact_transaction") == "sparse"
    assert route("dense", "run 5") == "sparse"


def _n(node_id: str, score: float = 0.0) -> NodeWithScore:
    return NodeWithScore(node=TextNode(id_=node_id, text=node_id), score=score)


def test_rrf_rewards_passages_both_sides_find() -> None:
    dense = [_n("a"), _n("b"), _n("c")]
    sparse = [_n("c"), _n("d")]
    fused = fusion.rrf([dense, sparse], k=60)
    assert fused[0].node.node_id == "c"
    assert {n.node.node_id for n in fused} == {"a", "b", "c", "d"}
    assert fused[0].score == pytest.approx(1 / 63 + 1 / 61, abs=1e-6)


def test_relative_score_and_interleave() -> None:
    dense = [_n("a", 0.9), _n("b", 0.1)]
    sparse = [_n("b", 12.0), _n("c", 2.0)]
    rel = fusion.relative_score(dense, sparse, alpha=0.5)
    assert rel[0].node.node_id in {"a", "b"}
    assert [n.node.node_id for n in fusion.interleave([dense, sparse])] == ["a", "b", "c"]
    assert fusion.rrf([]) == [] and fusion.interleave([]) == []
