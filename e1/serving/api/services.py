"""Use cases: apply masking, region scope and paging rules on top of the repositories."""

from __future__ import annotations

import base64
import binascii
import datetime as dt
from dataclasses import dataclass
from typing import Any

from e1.serving.api.repositories import (
    AccountRepository,
    ComplaintRepository,
    RegionScope,
    SegmentRepository,
)
from e1.serving.api.schemas import (
    Balance,
    ComplaintCounts,
    ComplaintSummary,
    Owner,
    ProductComplaints,
    RegionTotal,
    SegmentCell,
    SegmentReport,
    Transaction,
    TransactionPage,
)
from e1.serving.masking import Role, mask_value


class NotFound(Exception):
    """The resource doesn't exist or isn't visible to the caller (same answer either way)."""


class BadCursor(ValueError):
    """The pagination cursor can't be decoded."""


class NotBuilt(Exception):
    """The gold table behind a route doesn't exist in this database yet."""


@dataclass(frozen=True)
class Principal:
    role: Role
    regions: frozenset[str]

    @property
    def scope(self) -> RegionScope:
        return RegionScope(self.regions)


def date_from_sk(date_sk: int) -> dt.date:
    return dt.date(date_sk // 10_000, date_sk // 100 % 100, date_sk % 100)


def encode_cursor(date_sk: int, trans_id: int) -> str:
    return base64.urlsafe_b64encode(f"{date_sk}:{trans_id}".encode()).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[int, int]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)).decode()
        date_part, id_part = raw.split(":")
        return int(date_part), int(id_part)
    except (ValueError, binascii.Error, UnicodeDecodeError) as exc:
        raise BadCursor("invalid cursor") from exc


class AccountService:
    def __init__(self, repo: AccountRepository, salt: str, max_page_size: int) -> None:
        self._repo = repo
        self._salt = salt
        self._max = max_page_size

    def balance(self, account_sk: int, who: Principal) -> Balance:
        row = self._repo.balance(account_sk, who.scope)
        if row is None:
            raise NotFound(f"account {account_sk}")

        def m(fqn: str, column: str, value: object) -> Any:
            return mask_value(fqn, column, value, who.role, self._salt)

        return Balance(
            account_sk=row["account_sk"],
            account_id=m("gold.dim_account", "account_id", row["account_id"]),
            region=row["region"],
            statement_frequency=row["statement_frequency"],
            card_type=row["card_type"],
            has_loan=row["has_loan"],
            as_of=date_from_sk(row["date_sk"]) if row["date_sk"] is not None else None,
            closing_balance_czk=row["closing_balance_czk"],
            closing_balance_aed=row["closing_balance_aed"],
            owner=Owner(
                client_id=m("gold.dim_client", "client_id", row["client_id"]),
                birth_date=m("gold.dim_client", "birth_date", row["birth_date"]),
                gender=m("gold.dim_client", "gender", row["gender"]),
            ),
            masked=not who.role.sees_raw,
        )

    def transactions(
        self, account_sk: int, who: Principal, limit: int | None, cursor: str | None
    ) -> TransactionPage:
        size = min(limit or self._max, self._max)
        after = decode_cursor(cursor) if cursor else None
        if not self._repo.visible(account_sk, who.scope):
            raise NotFound(f"account {account_sk}")
        rows = self._repo.transactions(account_sk, who.scope, size + 1, after)
        page, more = rows[:size], len(rows) > size
        items = [
            Transaction(
                trans_id=r["trans_id"],
                date=date_from_sk(r["date_sk"]),
                direction=r["direction"],
                operation=r["operation"],
                category=r["category"],
                counterparty_bank=r["counterparty_bank"],
                amount_czk=r["amount_czk"],
                amount_aed=r["amount_aed"],
                signed_amount_aed=r["signed_amount_aed"],
                balance_aed=r["balance_aed"],
            )
            for r in page
        ]
        last = page[-1] if page and more else None
        return TransactionPage(
            items=items,
            limit=size,
            next_cursor=encode_cursor(last["date_sk"], last["trans_id"]) if last else None,
        )


class SegmentService:
    def __init__(self, repo: SegmentRepository) -> None:
        self._repo = repo

    def report(self, who: Principal, month: dt.date | None, region: str | None) -> SegmentReport:
        cells = self._repo.cells(who.scope, month, region)
        totals = self._repo.region_totals(who.scope, month, region)
        return SegmentReport(
            cells=[SegmentCell.model_validate(c) for c in cells],
            region_totals=[RegionTotal.model_validate(t) for t in totals],
        )


class ComplaintService:
    def __init__(self, repo: ComplaintRepository) -> None:
        self._repo = repo

    def summary(self, month: dt.date | None, product: str | None) -> ComplaintSummary:
        """One month of complaints (default: the latest month received), total and by product.

        CFPB complaints are public US data with no PII in these counts, so every role sees the
        same numbers and region scopes do not apply.
        """
        if not self._repo.exists():
            raise NotBuilt("gold.fact_complaint does not exist: run the P2 CFPB pipeline first")
        chosen = month.replace(day=1) if month else self._repo.latest_month()
        if chosen is None:
            empty = ComplaintCounts(
                complaint_count=0, timely_pct=None, disputed_count=0, with_narrative_count=0
            )
            return ComplaintSummary(month=None, totals=empty, by_product=[])
        [totals] = self._repo.counts(chosen, product, by_product=False)
        rows = self._repo.counts(chosen, product, by_product=True)
        return ComplaintSummary(
            month=chosen,
            totals=ComplaintCounts.model_validate(totals),
            by_product=[ProductComplaints.model_validate(r) for r in rows],
        )
