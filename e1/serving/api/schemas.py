"""Response models."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

from pydantic import BaseModel


class Owner(BaseModel):
    client_id: int | None
    birth_date: dt.date | None
    gender: str | None


class Balance(BaseModel):
    account_sk: int
    account_id: int | None
    region: str
    statement_frequency: str | None
    card_type: str | None
    has_loan: bool
    as_of: dt.date | None
    closing_balance_czk: Decimal | None
    closing_balance_aed: Decimal | None
    owner: Owner
    masked: bool


class Transaction(BaseModel):
    trans_id: int
    date: dt.date
    direction: str
    operation: str
    category: str
    counterparty_bank: str | None
    amount_czk: Decimal
    amount_aed: Decimal
    signed_amount_aed: Decimal
    balance_aed: Decimal


class TransactionPage(BaseModel):
    items: list[Transaction]
    limit: int
    next_cursor: str | None


class SegmentCell(BaseModel):
    snapshot_month: dt.date
    region: str
    age_band: str
    gender: str
    product_mix: str
    balance_band_aed: str
    client_count: int | None
    account_count: int | None
    total_balance_aed: Decimal | None
    avg_balance_aed: Decimal | None
    credits_aed: Decimal | None
    debits_aed: Decimal | None
    problem_loan_count: int | None
    suppressed: bool
    suppression_reason: str | None


class RegionTotal(BaseModel):
    snapshot_month: dt.date
    region: str
    client_count: int | None
    total_balance_aed: Decimal | None


class SegmentReport(BaseModel):
    cells: list[SegmentCell]
    region_totals: list[RegionTotal]
    note: str = "Cells under 10 clients are suppressed; region totals use unsuppressed cells only."


class ComplaintCounts(BaseModel):
    complaint_count: int
    timely_pct: Decimal | None
    disputed_count: int
    with_narrative_count: int


class ProductComplaints(ComplaintCounts):
    product: str


class ComplaintSummary(BaseModel):
    month: dt.date | None
    totals: ComplaintCounts
    by_product: list[ProductComplaints]
    note: str = (
        "CFPB complaints received in the month; US data, so region scopes do not apply. "
        "timely_pct counts only complaints that carry a timely-response flag."
    )
