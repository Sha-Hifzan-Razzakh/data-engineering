"""SQL access to gold. Repositories return plain rows; masking happens in the services."""

from __future__ import annotations

import datetime as dt
from typing import Any

from psycopg import sql

from e1.serving.api.db import DictConnection
from e1.serving.segments import TABLE as SEGMENT_TABLE

Row = dict[str, Any]


class RegionScope:
    """Which regions a caller may read (the API's version of the UC row filters)."""

    def __init__(self, regions: frozenset[str]) -> None:
        self.regions = regions

    @property
    def all(self) -> bool:
        return not self.regions

    def params(self) -> dict[str, Any]:
        return {"all_regions": self.all, "regions": sorted(self.regions)}


_REGION_CLAUSE = "(%(all_regions)s OR d.region = ANY(%(regions)s))"


class AccountRepository:
    def __init__(self, conn: DictConnection, schema: str = "gold") -> None:
        self._conn = conn
        self._schema = sql.Identifier(schema)

    def balance(self, account_sk: int, scope: RegionScope) -> Row | None:
        query = sql.SQL(
            """
            SELECT a.account_sk, a.account_id, a.statement_frequency, a.card_type, a.has_loan,
                   d.region, c.client_id, c.birth_date, c.gender,
                   b.date_sk, b.closing_balance_czk, b.closing_balance_aed
            FROM {s}.dim_account AS a
            JOIN {s}.dim_district AS d ON d.district_sk = a.district_sk
            JOIN {s}.dim_client AS c ON c.client_sk = a.owner_client_sk
            LEFT JOIN LATERAL (
                SELECT f.date_sk, f.closing_balance_czk, f.closing_balance_aed
                FROM {s}.fact_account_balance_daily AS f
                WHERE f.account_sk = a.account_sk
                ORDER BY f.date_sk DESC
                LIMIT 1
            ) AS b ON true
            WHERE a.account_sk = %(account_sk)s AND {region}
            """
        ).format(s=self._schema, region=sql.SQL(_REGION_CLAUSE))
        return self._conn.execute(query, {"account_sk": account_sk, **scope.params()}).fetchone()

    def visible(self, account_sk: int, scope: RegionScope) -> bool:
        query = sql.SQL(
            """
            SELECT 1 FROM {s}.dim_account AS a
            JOIN {s}.dim_district AS d ON d.district_sk = a.district_sk
            WHERE a.account_sk = %(account_sk)s AND {region}
            """
        ).format(s=self._schema, region=sql.SQL(_REGION_CLAUSE))
        params = {"account_sk": account_sk, **scope.params()}
        return self._conn.execute(query, params).fetchone() is not None

    def transactions(
        self,
        account_sk: int,
        scope: RegionScope,
        limit: int,
        after: tuple[int, int] | None = None,
    ) -> list[Row]:
        """Keyset page ordered by (date_sk, trans_id); ``after`` is the last key seen."""
        keyset = (
            sql.SQL("AND (t.date_sk, t.trans_id) > (%(after_date)s, %(after_id)s)")
            if after
            else sql.SQL("")
        )
        query = sql.SQL(
            """
            SELECT t.trans_id, t.date_sk, t.direction, t.operation, t.category,
                   t.counterparty_bank, t.amount_czk, t.amount_aed, t.signed_amount_aed,
                   t.balance_aed
            FROM {s}.fact_transaction AS t
            JOIN {s}.dim_district AS d ON d.district_sk = t.district_sk
            WHERE t.account_sk = %(account_sk)s AND {region} {keyset}
            ORDER BY t.date_sk, t.trans_id
            LIMIT %(limit)s
            """
        ).format(s=self._schema, region=sql.SQL(_REGION_CLAUSE), keyset=keyset)
        params: dict[str, Any] = {"account_sk": account_sk, "limit": limit, **scope.params()}
        if after:
            params.update(after_date=after[0], after_id=after[1])
        return self._conn.execute(query, params).fetchall()


class SegmentRepository:
    def __init__(self, conn: DictConnection, schema: str = "gold") -> None:
        self._conn = conn
        self._schema = sql.Identifier(schema)

    def _where(self, month: dt.date | None, region: str | None) -> sql.Composable:
        parts = [sql.SQL(_REGION_CLAUSE)]
        if month is not None:
            parts.append(sql.SQL("d.snapshot_month = %(month)s"))
        if region is not None:
            parts.append(sql.SQL("d.region = %(region)s"))
        return sql.SQL(" AND ").join(parts)

    def cells(self, scope: RegionScope, month: dt.date | None, region: str | None) -> list[Row]:
        query = sql.SQL(
            """
            SELECT d.* FROM {s}.{t} AS d
            WHERE {where}
            ORDER BY d.snapshot_month, d.region, d.age_band, d.gender, d.product_mix,
                     d.balance_band_aed
            """
        ).format(s=self._schema, t=sql.Identifier(SEGMENT_TABLE), where=self._where(month, region))
        return self._conn.execute(
            query, {**scope.params(), "month": month, "region": region}
        ).fetchall()

    def region_totals(
        self, scope: RegionScope, month: dt.date | None, region: str | None
    ) -> list[Row]:
        """Totals from unsuppressed cells only (suppression rule 3)."""
        query = sql.SQL(
            """
            SELECT d.snapshot_month, d.region,
                   SUM(d.client_count) AS client_count,
                   SUM(d.total_balance_aed) AS total_balance_aed
            FROM {s}.{t} AS d
            WHERE NOT d.suppressed AND {where}
            GROUP BY d.snapshot_month, d.region
            ORDER BY d.snapshot_month, d.region
            """
        ).format(s=self._schema, t=sql.Identifier(SEGMENT_TABLE), where=self._where(month, region))
        return self._conn.execute(
            query, {**scope.params(), "month": month, "region": region}
        ).fetchall()


class ComplaintRepository:
    """P2 CFPB gold: ``gold.fact_complaint``, one row per complaint (not region-scoped)."""

    def __init__(self, conn: DictConnection, schema: str = "gold") -> None:
        self._conn = conn
        self._schema = schema
        self._table = sql.Identifier(schema, "fact_complaint")

    def exists(self) -> bool:
        row = self._conn.execute(
            "SELECT to_regclass(%s) IS NOT NULL AS present", (f"{self._schema}.fact_complaint",)
        ).fetchone()
        return bool(row and row["present"])

    def latest_month(self) -> dt.date | None:
        query = sql.SQL("SELECT max(date_received_sk) AS sk FROM {t}").format(t=self._table)
        row = self._conn.execute(query).fetchone()
        sk = row["sk"] if row else None
        return None if sk is None else dt.date(sk // 10_000, sk // 100 % 100, 1)

    def counts(self, month: dt.date, product: str | None, *, by_product: bool) -> list[Row]:
        """Counts for complaints received in ``month``, overall or one row per product."""
        first = month.year * 10_000 + month.month * 100
        group = sql.SQL("GROUP BY f.product ORDER BY complaint_count DESC, f.product")
        query = sql.SQL(
            """
            SELECT {product_col}
                   count(*)::integer AS complaint_count,
                   round(100.0 * count(*) FILTER (WHERE f.timely_response)
                         / NULLIF(count(f.timely_response), 0), 2) AS timely_pct,
                   count(*) FILTER (WHERE f.consumer_disputed)::integer AS disputed_count,
                   count(*) FILTER (WHERE f.has_narrative)::integer AS with_narrative_count
            FROM {t} AS f
            WHERE f.date_received_sk BETWEEN %(first)s AND %(last)s
              AND (%(product)s::text IS NULL OR f.product = %(product)s)
            {group}
            """
        ).format(
            product_col=sql.SQL("f.product," if by_product else ""),
            t=self._table,
            group=group if by_product else sql.SQL(""),
        )
        params = {"first": first + 1, "last": first + 31, "product": product}
        return self._conn.execute(query, params).fetchall()
