"""ASSIST-02: Markdown / YAML readers, the section-aware parser, corpus globs."""

from __future__ import annotations

from pathlib import Path

from de_assist.config import CorpusConfig
from de_assist.ingestion.corpus import classify, discover, glob_regex
from de_assist.ingestion.reader import SEP, read_file, read_markdown, read_yaml
from de_assist.ingestion.section_parser import SectionAwareNodeParser

REPO = Path(__file__).resolve().parents[3]

MD = """---
title: ignored front matter
---
# Guide

Intro paragraph.

## 1. Install

Run this:

```bash
pip install -e ".[assist]"
# not a heading
```

| Name | Value |
|---|---|
| a | 1 |

### Details

More text
on two lines.

## 2. Use
Last words.
"""

YAML = """# A DAG spec.
# Two comment lines.
dag_id: e1_demo_daily
tags: [e1, demo]
entities:
  - name: transaction
    bronze: bronze.demo
    columns:
      - {source: id, target: id, type: bigint}
      - {source: amt, target: amount, type: numeric}
  - name: account
    columns:
      - {source: id, target: account_id}
defaults:
  load_type: watermark
  watermark: {column: updated_at}
"""


def test_markdown_blocks_and_heading_trail() -> None:
    blocks = read_markdown(MD)
    kinds = [b.kind for b in blocks]
    assert kinds == [
        "heading", "paragraph", "heading", "paragraph", "code", "table", "heading",
        "paragraph", "heading", "paragraph",
    ]  # fmt: skip
    code = next(b for b in blocks if b.kind == "code")
    assert "# not a heading" in code.text and code.text.startswith("```bash")
    table = next(b for b in blocks if b.kind == "table")
    assert table.text.splitlines()[0] == "| Name | Value |"
    assert table.section == f"Guide{SEP}1. Install"
    details = blocks[7]
    assert details.text == "More text\non two lines."
    assert details.section == f"Guide{SEP}1. Install{SEP}Details"
    assert blocks[-1].section == f"Guide{SEP}2. Use"  # level 3 dropped from the trail


def test_yaml_blocks_per_key_and_item() -> None:
    blocks = read_yaml(YAML)
    assert blocks[0].kind == "paragraph" and blocks[0].text == "A DAG spec. Two comment lines."
    assert blocks[1].text == "dag_id: e1_demo_daily" and blocks[1].section is None
    assert blocks[2].text == "tags: [e1, demo]"
    sections = [b.section for b in blocks if b.kind == "yaml"]
    assert f"entities{SEP}transaction" in sections
    cols = [b for b in blocks if b.section == f"entities{SEP}transaction{SEP}columns"]
    assert len(cols) == 2 and "target: amount" in cols[1].text
    assert any(b.section == f"entities{SEP}account{SEP}columns" for b in blocks)
    defaults = [b for b in blocks if b.section == "defaults"]
    assert [b.kind for b in defaults] == ["heading", "yaml"]
    assert "load_type: watermark" in defaults[1].text


def test_real_getting_started_guide() -> None:
    blocks = read_file(REPO / "docs/guide/getting-started.md")
    assert blocks[0].kind == "heading" and blocks[0].text == "Getting started"
    sections = {b.section for b in blocks}
    assert f"Getting started{SEP}3. Start Postgres" in sections
    assert any(b.kind == "code" for b in blocks)
    assert any(b.kind == "table" for b in blocks)


def test_real_pipeline_yaml() -> None:
    path = next(REPO.glob("specs/**/P1-core-banking-batch/pipeline.yaml"))
    blocks = read_file(path)
    assert any(b.section == f"entities{SEP}transaction{SEP}columns" for b in blocks)
    assert any("e1_p1_core_banking" in b.text for b in blocks)


def _parser(size: int = 60, overlap: int = 10, min_tokens: int = 5) -> SectionAwareNodeParser:
    return SectionAwareNodeParser(chunk_size=size, chunk_overlap=overlap, min_tokens=min_tokens)


def test_parser_splits_long_tables_with_the_header_repeated() -> None:
    rows = "\n".join(f"| row{i} | {i} | some words here |" for i in range(60))
    table = "| Name | Value | Note |\n|---|---|---|\n" + rows
    md = f"# T\n\n## Rows\n\n{table}\n"
    chunks = _parser().chunk_blocks(read_markdown(md))
    assert len(chunks) > 2
    for c in chunks:
        lines = c.text.splitlines()
        assert lines[0] == "| Name | Value | Note |"
        assert lines[1] == "|---|---|---|"
        assert c.section == f"T{SEP}Rows"
    seen = [ln for c in chunks for ln in c.text.splitlines()[2:]]
    assert len(seen) == 60  # every row once


def test_parser_never_mixes_sections_and_carries_tiny_ones() -> None:
    long = " ".join(["word"] * 30)
    md = f"# Doc\n\n## A\n\n{long}\n\n## B\n\n{long}\n\n## C\n\nTiny.\n\n## D\n\n{long}\n"
    chunks = _parser(size=200, min_tokens=10).chunk_blocks(read_markdown(md))
    sections = [c.section for c in chunks]
    assert sections[0] == f"Doc{SEP}A"
    assert sections[1] == f"Doc{SEP}B"
    # C (one word) is carried into D's chunk instead of standing alone
    assert "Tiny." in chunks[2].text and "D" in chunks[2].text
    assert len(chunks) == 3


def test_parser_overlap_within_a_section() -> None:
    paras = "\n\n".join(f"Paragraph {i} " + " ".join(["text"] * 20) for i in range(6))
    chunks = _parser(size=60, overlap=8).chunk_blocks(read_markdown(f"# S\n\n{paras}\n"))
    assert len(chunks) > 1
    tail = chunks[0].text.split()[-3:]
    assert chunks[1].text.split()[:3] == tail


def test_yaml_chunk_section_is_the_shared_trail() -> None:
    chunks = _parser(size=400).chunk_blocks(read_yaml(YAML))
    assert [c.section for c in chunks] == [None, "entities", "defaults"]
    assert chunks[0].text.startswith("A DAG spec.")
    small = _parser(size=25, overlap=2, min_tokens=2).chunk_blocks(read_yaml(YAML))
    assert f"entities{SEP}account{SEP}columns" in [c.section for c in small]


def test_corpus_globs_and_source_kinds() -> None:
    cfg = CorpusConfig()
    assert glob_regex("docs/**/*.md").match("docs/a.md")
    assert glob_regex("docs/**/*.md").match("docs/x/y/a.md")
    assert not glob_regex("airflow/config/dags/*.yaml").match("airflow/config/dags/x/a.yaml")
    assert classify("docs/e1/runbooks/backfill.md", cfg) == "runbook"
    assert classify("docs/e1/data_dictionary.md", cfg) == "spec"
    assert classify("docs/guide/getting-started.md", cfg) == "guide"
    assert classify("docs/guide/images/x.md", cfg) is None
    assert classify("README.md", cfg) == "guide"
    assert classify("airflow/config/dags/e1_berka_daily.yaml", cfg) == "dag"
    assert classify("contracts/e1/dim_date.odcs.yaml", cfg) == "contract"
    assert classify("specs/E1-uae-bank/P1-core-banking-batch/contract.yaml", cfg) == "contract"
    assert classify("specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml", cfg) == "spec"
    assert classify("de_core/cli.py", cfg) is None


def test_discover_the_real_corpus() -> None:
    files = discover(REPO, CorpusConfig())
    keys = {f.doc_key: f.source_kind for f in files}
    assert keys["docs/guide/getting-started.md"] == "guide"
    assert keys["airflow/config/dags/e1_berka_daily.yaml"] == "dag"
    assert keys["docs/e1/runbooks/backfill.md"] == "runbook"
    assert keys["docs/assist/SPEC.md"] == "spec"
    assert not any("/images/" in k for k in keys)
    assert [f.doc_key for f in files] == sorted(keys)
