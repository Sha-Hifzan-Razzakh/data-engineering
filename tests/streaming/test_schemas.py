import pytest

from streaming import register_schemas as rs


def test_three_event_contracts_with_topic_record_subjects() -> None:
    schemas = {s.event_type: s for s in rs.load_schemas()}
    assert set(schemas) == {"AccountOpened", "TransactionPosted", "LoanStatusChanged"}
    assert schemas["TransactionPosted"].subject() == (
        "e1bank.events.account-e1bank.events.TransactionPosted"
    )


def test_schemas_parse_with_fastavro() -> None:
    fastavro = pytest.importorskip("fastavro")
    for event in rs.load_schemas():
        fastavro.parse_schema(event.schema)


def test_breaking_variant_adds_a_required_field_without_default() -> None:
    event = rs.load_schemas()[0]
    variant = rs.breaking_variant(event.schema)
    added = variant["fields"][-1]
    assert added["name"] == "breaking_required_field" and "default" not in added
    assert len(event.schema["fields"]) == len(variant["fields"]) - 1  # original untouched


def test_breaking_variant_cannot_read_old_records() -> None:
    fastavro = pytest.importorskip("fastavro")
    import io

    event = next(e for e in rs.load_schemas() if e.event_type == "LoanStatusChanged")
    old = {
        "loan_id": 1,
        "account_id": 2,
        "old_status": "C",
        "new_status": "A",
        "replay_date": "2022-01-10",
    }
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fastavro.parse_schema(event.schema), old)
    buf.seek(0)
    reader = fastavro.parse_schema(rs.breaking_variant(event.schema))
    with pytest.raises(Exception):  # noqa: B017 - fastavro raises a schema resolution error
        fastavro.schemaless_reader(buf, fastavro.parse_schema(event.schema), reader)


def test_non_outbox_schemas_are_skipped() -> None:
    """coinbase_trade.avsc (namespace e1bank.market) shares the folder but isn't an outbox event."""
    names = {s.event_type for s in rs.load_schemas()}
    assert names == {"AccountOpened", "LoanStatusChanged", "TransactionPosted"}
