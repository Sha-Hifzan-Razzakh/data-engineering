"""Every Epic 1 silver and gold table, described once.

Source: the "P1 columns" tab (types, nullability, rules) and the "P6 columns" governance
register (classification, PII kind, mask, retention, row filters) of the Epic 1 specs doc.
Everything else (Unity Catalog comments, Postgres comments, the data dictionary) is
generated from this module by `python -m e1.catalog.generate`.
"""

from __future__ import annotations

from e1.catalog.model import Classification, Column, PiiKind, Table

OWNER = "hifzan"

# Audit columns shared by every silver table (Overview tab, "Layers and naming").
SILVER_AUDIT: tuple[Column, ...] = (
    Column("_run_id", "bigint", False, "Run that last wrote the row (ctl.run)."),
    Column("_ingested_at", "timestamptz", False, "When the row first landed, UTC."),
    Column("_source_ref", "text", False, "Source table and watermark range, file or offset."),
    Column("_row_hash", "char(64)", False, "SHA-256 of the business columns; drives hash-diff."),
    Column("_src_updated_at", "timestamptz", False, "Source updated_at; newer wins in MERGE."),
    Column("is_deleted", "boolean", False, "Set by the weekly key reconciliation."),
)

# Audit columns shared by every gold table.
GOLD_AUDIT: tuple[Column, ...] = (
    Column("_run_id", "bigint", False, "Run that last wrote the row (ctl.run)."),
    Column("_updated_at", "timestamptz", False, "When the row was last written, UTC."),
)

_MONEY: Classification = "confidential"


def _c(
    name: str,
    pg_type: str,
    nullable: bool,
    description: str,
    classification: Classification = "internal",
    *,
    pii_kind: PiiKind | None = None,
    mask: str | None = None,
) -> Column:
    return Column(name, pg_type, nullable, description, classification, pii_kind, mask)


# --------------------------------------------------------------------------- silver

SILVER_TRANSACTION = Table(
    schema="silver",
    name="transaction",
    grain="One transaction",
    owner=OWNER,
    description="Berka transactions, typed and translated from src.transaction.",
    retention="R2",
    primary_key=("trans_id",),
    columns=(
        _c("trans_id", "bigint", False, "Transaction id (primary key)."),
        _c("account_id", "bigint", False, "Account; unknown accounts get an inferred member."),
        _c("trans_date", "date", False, "Business date, shifted +28 years; <= replay clock."),
        _c("direction", "text", False, "credit (PRIJEM) or debit (VYDAJ, VYBER)."),
        _c("type_code", "text", False, "Czech transaction type as received."),
        _c("operation_en", "text", False, "Operation in English; null becomes 'none'."),
        _c("category_en", "text", False, "k_symbol in English; blank becomes 'unspecified'."),
        _c("amount_czk", "numeric(12,2)", False, "Amount in CZK, zero or more.", _MONEY),
        _c("signed_amount_czk", "numeric(12,2)", False, "Negative for debits.", _MONEY),
        _c("balance_czk", "numeric(12,2)", False, "Balance after the transaction.", _MONEY),
        _c("counterparty_bank", "char(2)", True, "Counterparty bank code; blank becomes null."),
        _c(
            "counterparty_account",
            "text",
            True,
            "Counterparty account; blank or 0 becomes null.",
            "pii",
            pii_kind="direct",
            mask="mask_id_string",
        ),
        *SILVER_AUDIT,
    ),
)

SILVER_ACCOUNT = Table(
    schema="silver",
    name="account",
    grain="One account",
    owner=OWNER,
    description="Berka accounts with statement frequency in English.",
    retention="R2",
    primary_key=("account_id",),
    columns=(
        _c("account_id", "bigint", False, "Account id (primary key)."),
        _c("district_id", "integer", False, "Branch district; must exist in silver.district."),
        _c("statement_frequency", "text", False, "monthly, weekly or after each transaction."),
        _c("opened_date", "date", False, "Opening date, shifted +28 years."),
        _c("current_balance_czk", "numeric(12,2)", False, "Balance kept by the replay.", _MONEY),
        *SILVER_AUDIT,
    ),
)

SILVER_CLIENT = Table(
    schema="silver",
    name="client",
    grain="One client",
    owner=OWNER,
    description="Berka clients; birth date and gender derived from the birth number.",
    retention="R2",
    primary_key=("client_id",),
    columns=(
        _c("client_id", "bigint", False, "Client id (primary key)."),
        _c(
            "birth_date",
            "date",
            False,
            "From the birth number (month minus 50 when above 50), plus 28 years.",
            "pii",
            pii_kind="quasi",
            mask="mask_birth_date",
        ),
        _c(
            "gender",
            "char(1)",
            False,
            "F when the birth-number month is above 50, else M.",
            "pii",
            pii_kind="quasi",
            mask="mask_string_null",
        ),
        _c("district_id", "integer", False, "Home district."),
        *SILVER_AUDIT,
    ),
)

SILVER_DISPOSITION = Table(
    schema="silver",
    name="disposition",
    grain="One client-account link",
    owner=OWNER,
    description="Which client holds which account, and in what role.",
    retention="R2",
    primary_key=("disp_id",),
    columns=(
        _c("disp_id", "bigint", False, "Disposition id (primary key)."),
        _c("client_id", "bigint", False, "Client."),
        _c("account_id", "bigint", False, "Account."),
        _c("role", "text", False, "owner (OWNER) or authorised user (DISPONENT)."),
        *SILVER_AUDIT,
    ),
)

SILVER_LOAN = Table(
    schema="silver",
    name="loan",
    grain="One loan",
    owner=OWNER,
    description="Berka loans with maturity date and status in English.",
    retention="R2",
    primary_key=("loan_id",),
    columns=(
        _c("loan_id", "bigint", False, "Loan id (primary key)."),
        _c("account_id", "bigint", False, "Account the loan belongs to."),
        _c("granted_date", "date", False, "Grant date, shifted +28 years."),
        _c("maturity_date", "date", False, "Granted date plus duration months."),
        _c("amount_czk", "numeric(12,2)", False, "Loan amount, above zero.", _MONEY),
        _c("duration_months", "smallint", False, "One of 12, 24, 36, 48, 60."),
        _c("payment_czk", "numeric(12,2)", False, "Monthly payment, above zero.", _MONEY),
        _c("status_code", "char(1)", False, "A, B, C or D."),
        _c("status_en", "text", False, "Status in English.", _MONEY),
        _c("is_finished", "boolean", False, "Status A or B."),
        _c("is_problem", "boolean", False, "Status B or D.", _MONEY),
        *SILVER_AUDIT,
    ),
)

SILVER_CARD = Table(
    schema="silver",
    name="card",
    grain="One card",
    owner=OWNER,
    description="Cards issued to dispositions.",
    retention="R2",
    primary_key=("card_id",),
    columns=(
        _c("card_id", "bigint", False, "Card id (primary key)."),
        _c("disp_id", "bigint", False, "Disposition holding the card."),
        _c("card_type", "text", False, "junior, classic or gold."),
        _c("issued_date", "date", False, "Issue date, shifted +28 years."),
        *SILVER_AUDIT,
    ),
)

SILVER_STANDING_ORDER = Table(
    schema="silver",
    name="standing_order",
    grain="One standing order",
    owner=OWNER,
    description="Standing payment orders from Berka order.asc.",
    retention="R2",
    primary_key=("order_id",),
    columns=(
        _c("order_id", "bigint", False, "Order id (primary key)."),
        _c("account_id", "bigint", False, "Paying account."),
        _c("recipient_bank", "char(2)", False, "Recipient bank code."),
        _c(
            "recipient_account",
            "text",
            False,
            "Recipient account number.",
            "pii",
            pii_kind="direct",
            mask="mask_id_string",
        ),
        _c("amount_czk", "numeric(12,2)", False, "Amount, above zero.", _MONEY),
        _c("purpose_en", "text", False, "k_symbol in English; blank becomes 'unspecified'."),
        *SILVER_AUDIT,
    ),
)

SILVER_DISTRICT = Table(
    schema="silver",
    name="district",
    grain="One district",
    owner=OWNER,
    description="Berka district demographics (A1-A16); '?' values become null with a flag.",
    retention="R3",
    primary_key=("district_id",),
    columns=(
        _c("district_id", "integer", False, "District id (A1, primary key).", "public"),
        _c("name", "text", False, "District name (A2).", "public"),
        _c("region", "text", False, "Region (A3).", "public"),
        _c("inhabitants", "integer", False, "Inhabitants (A4).", "public"),
        _c("munis_lt_500", "integer", True, "Municipalities under 500 inhabitants.", "public"),
        _c("munis_500_1999", "integer", True, "Municipalities of 500-1,999.", "public"),
        _c("munis_2000_9999", "integer", True, "Municipalities of 2,000-9,999.", "public"),
        _c("munis_ge_10000", "integer", True, "Municipalities of 10,000 or more.", "public"),
        _c("cities", "integer", True, "Number of cities (A9).", "public"),
        _c("urban_ratio_pct", "numeric(5,1)", True, "Percent urban inhabitants.", "public"),
        _c("avg_salary_czk", "integer", True, "Average salary in CZK (A11).", "public"),
        _c("unemployment_rate_95", "numeric(5,2)", True, "1995 rate; '?' becomes null.", "public"),
        _c("unemployment_rate_95_missing", "boolean", False, "True when it was '?'.", "public"),
        _c("unemployment_rate_96", "numeric(5,2)", True, "1996 rate (A13).", "public"),
        _c("entrepreneurs_per_1000", "integer", True, "Entrepreneurs per 1,000.", "public"),
        _c("crimes_95", "integer", True, "1995 crimes; '?' becomes null.", "public"),
        _c("crimes_95_missing", "boolean", False, "True when it was '?'.", "public"),
        _c("crimes_96", "integer", True, "1996 crimes (A16).", "public"),
        *SILVER_AUDIT,
    ),
)

SILVER_CODE_MAP = Table(
    schema="silver",
    name="code_map",
    grain="One code in one domain",
    owner=OWNER,
    description="Czech code translations used by every silver transform.",
    retention="R3",
    primary_key=("domain", "code"),
    columns=(
        _c("domain", "text", False, "trans_type, operation, k_symbol, frequency, ..."),
        _c("code", "text", False, "Czech code as received; empty string for blank."),
        _c("english", "text", False, "Translation used in silver."),
    ),
)

SILVER_FX_RATE_DAILY = Table(
    schema="silver",
    name="fx_rate_daily",
    grain="One currency on one calendar day",
    owner=OWNER,
    description="ECB reference rates with AED derived via EUR/USD and the 3.6725 peg.",
    retention="R3",
    primary_key=("currency", "rate_date"),
    columns=(
        _c("currency", "char(3)", False, "USD, CZK or AED.", "public"),
        _c("rate_date", "date", False, "Every calendar day.", "public"),
        _c("per_eur", "numeric(18,6)", False, "Units per euro.", "public"),
        _c("aed_per_unit", "numeric(18,8)", False, "AED per one unit of currency.", "public"),
        _c("source_date", "date", False, "ECB date the rate came from.", "public"),
        _c("rate_carried_forward", "boolean", False, "source_date before rate_date.", "public"),
    ),
)

# ----------------------------------------------------------------------------- gold

GOLD_DIM_DATE = Table(
    schema="gold",
    name="dim_date",
    grain="One calendar day",
    owner=OWNER,
    description="Calendar dimension, 2021-01-01 to 2027-12-31.",
    retention="R3",
    primary_key=("date_sk",),
    kind="dimension",
    columns=(
        _c("date_sk", "integer", False, "yyyymmdd.", "public"),
        _c("date", "date", False, "Calendar date.", "public"),
        _c("day_of_week", "smallint", False, "1 Monday to 7 Sunday.", "public"),
        _c("day_name", "text", False, "English day name.", "public"),
        _c("month_name", "text", False, "English month name.", "public"),
        _c("iso_week", "smallint", False, "ISO week number.", "public"),
        _c("month", "smallint", False, "Month number.", "public"),
        _c("quarter", "smallint", False, "Quarter number.", "public"),
        _c("year", "smallint", False, "Year.", "public"),
        _c("is_weekend", "boolean", False, "Saturday or Sunday (UAE weekend).", "public"),
        _c("is_month_end", "boolean", False, "Last calendar day of the month.", "public"),
        _c("is_ecb_working_day", "boolean", False, "ECB published a rate.", "public"),
        *GOLD_AUDIT,
    ),
)

GOLD_DIM_DISTRICT = Table(
    schema="gold",
    name="dim_district",
    grain="One district",
    owner=OWNER,
    description="District dimension; unknown member -1.",
    retention="R3",
    primary_key=("district_sk",),
    kind="dimension",
    row_filter="region_filter",
    row_filter_column="region",
    columns=(
        _c("district_sk", "integer", False, "Surrogate key.", "public"),
        _c("district_id", "integer", False, "Natural key.", "public"),
        _c("name", "text", False, "District name.", "public"),
        _c("region", "text", False, "Region; drives the row filter.", "public"),
        _c("inhabitants", "integer", False, "Inhabitants.", "public"),
        _c("urban_ratio_pct", "numeric(5,1)", True, "Percent urban inhabitants.", "public"),
        _c("avg_salary_czk", "integer", True, "Average salary in CZK.", "public"),
        _c("unemployment_rate_96", "numeric(5,2)", True, "1996 unemployment rate.", "public"),
        _c("crimes_96_per_1000", "numeric(8,2)", True, "Crimes per 1,000 inhabitants.", "public"),
        _c("entrepreneurs_per_1000", "integer", True, "Entrepreneurs per 1,000.", "public"),
        *GOLD_AUDIT,
    ),
)

GOLD_DIM_CLIENT = Table(
    schema="gold",
    name="dim_client",
    grain="One client",
    owner=OWNER,
    description="Client dimension (SCD Type 1); inferred members allowed.",
    retention="R2",
    primary_key=("client_sk",),
    kind="dimension",
    row_filter="district_filter",
    row_filter_column="district_sk",
    columns=(
        _c("client_sk", "bigint", False, "Surrogate key."),
        _c(
            "client_id",
            "bigint",
            False,
            "Natural key.",
            "pii",
            pii_kind="direct",
            mask="mask_id_bigint",
        ),
        _c(
            "birth_date",
            "date",
            True,
            "Birth date, shifted +28 years; null for the unknown and inferred members.",
            "pii",
            pii_kind="quasi",
            mask="mask_birth_date",
        ),
        _c("birth_year", "smallint", True, "Year of birth_date.", "confidential"),
        _c(
            "gender",
            "char(1)",
            True,
            "F or M; null for the unknown and inferred members.",
            "pii",
            pii_kind="quasi",
            mask="mask_string_null",
        ),
        _c("district_sk", "integer", False, "Home district; -1 if missing."),
        _c("is_inferred", "boolean", False, "Created from a fact before the client arrived."),
        *GOLD_AUDIT,
    ),
)

GOLD_DIM_ACCOUNT = Table(
    schema="gold",
    name="dim_account",
    grain="One account",
    owner=OWNER,
    description="Account dimension (SCD Type 1) with owner, card and loan flags.",
    retention="R2",
    primary_key=("account_sk",),
    kind="dimension",
    row_filter="district_filter",
    row_filter_column="district_sk",
    columns=(
        _c("account_sk", "bigint", False, "Surrogate key."),
        _c(
            "account_id",
            "bigint",
            False,
            "Natural key.",
            "pii",
            pii_kind="direct",
            mask="mask_id_bigint",
        ),
        _c("statement_frequency", "text", True, "Null while inferred."),
        _c("opened_date", "date", True, "Null while inferred."),
        _c("district_sk", "integer", False, "Branch district; -1 while inferred."),
        _c("owner_client_sk", "bigint", False, "Client with role owner."),
        _c("authorised_user_count", "smallint", False, "Dispositions with role authorised."),
        _c("card_type", "text", True, "Highest of gold, classic, junior; null if no card."),
        _c("has_loan", "boolean", False, "Account has a loan.", _MONEY),
        _c("is_inferred", "boolean", False, "True until the account row arrives."),
        *GOLD_AUDIT,
    ),
)

GOLD_FACT_TRANSACTION = Table(
    schema="gold",
    name="fact_transaction",
    grain="One transaction",
    owner=OWNER,
    description="Transaction fact in CZK and AED; partitioned by month of trans_date.",
    retention="R2",
    primary_key=("trans_id",),
    kind="transaction_fact",
    row_filter="district_filter",
    row_filter_column="district_sk",
    columns=(
        _c("trans_id", "bigint", False, "Degenerate key."),
        _c("date_sk", "integer", False, "Transaction date."),
        _c("account_sk", "bigint", False, "Account; inferred member if unknown."),
        _c("owner_client_sk", "bigint", False, "Account owner."),
        _c("district_sk", "integer", False, "Account district; drives the row filter."),
        _c("direction", "text", False, "credit or debit."),
        _c("operation", "text", False, "Operation in English."),
        _c("category", "text", False, "Category in English."),
        _c("counterparty_bank", "char(2)", True, "Counterparty bank code."),
        _c("amount_czk", "numeric(12,2)", False, "Amount in CZK.", _MONEY),
        _c("signed_amount_czk", "numeric(12,2)", False, "Signed amount in CZK.", _MONEY),
        _c("amount_aed", "numeric(12,2)", False, "Amount in AED at trans_date rate.", _MONEY),
        _c("signed_amount_aed", "numeric(12,2)", False, "Signed amount in AED.", _MONEY),
        _c("balance_czk", "numeric(12,2)", False, "Balance after the transaction.", _MONEY),
        _c("balance_aed", "numeric(12,2)", False, "Balance in AED.", _MONEY),
        _c("rate_carried_forward", "boolean", False, "AED rate carried from earlier day."),
        _c(
            "client_age_at_transaction",
            "smallint",
            True,
            "Whole years; null when the owner is the unknown or an inferred client.",
            "confidential",
        ),
        *GOLD_AUDIT,
    ),
)

GOLD_FACT_ACCOUNT_BALANCE_DAILY = Table(
    schema="gold",
    name="fact_account_balance_daily",
    grain="One open account per day",
    owner=OWNER,
    description="Periodic snapshot; balances are semi-additive (sum across accounts only).",
    retention="R2",
    primary_key=("date_sk", "account_sk"),
    kind="periodic_snapshot",
    row_filter="account_filter",
    row_filter_column="account_sk",
    columns=(
        _c("date_sk", "integer", False, "Day, from opened_date to the replay clock."),
        _c("account_sk", "bigint", False, "Account."),
        _c("closing_balance_czk", "numeric(12,2)", False, "Last balance that day.", _MONEY),
        _c("closing_balance_aed", "numeric(12,2)", False, "Closing balance in AED.", _MONEY),
        _c("credits_czk", "numeric(12,2)", False, "Credits that day.", _MONEY),
        _c("debits_czk", "numeric(12,2)", False, "Debits that day.", _MONEY),
        _c("transaction_count", "integer", False, "Transactions that day."),
        _c("is_carried", "boolean", False, "No transaction that day."),
        *GOLD_AUDIT,
    ),
)

GOLD_FACT_LOAN = Table(
    schema="gold",
    name="fact_loan",
    grain="One loan",
    owner=OWNER,
    description="Accumulating snapshot tracking payments and finish date.",
    retention="R2",
    primary_key=("loan_id",),
    kind="accumulating_snapshot",
    row_filter="account_filter",
    row_filter_column="account_sk",
    columns=(
        _c("loan_id", "bigint", False, "Loan id."),
        _c("account_sk", "bigint", False, "Account."),
        _c("owner_client_sk", "bigint", False, "Account owner."),
        _c("granted_date_sk", "integer", False, "Grant date."),
        _c("maturity_date_sk", "integer", False, "Maturity date."),
        _c("first_payment_date_sk", "integer", True, "First UVER debit after grant."),
        _c("last_payment_date_sk", "integer", True, "Latest UVER debit."),
        _c("finished_date_sk", "integer", True, "Set when status becomes A or B."),
        _c("amount_czk", "numeric(12,2)", False, "Loan amount in CZK.", _MONEY),
        _c("amount_aed", "numeric(12,2)", False, "Loan amount in AED at grant date.", _MONEY),
        _c("payment_czk", "numeric(12,2)", False, "Monthly payment in CZK.", _MONEY),
        _c("payment_aed", "numeric(12,2)", False, "Monthly payment in AED.", _MONEY),
        _c("duration_months", "smallint", False, "Duration in months."),
        _c("payments_made", "smallint", False, "UVER debits since grant."),
        _c("paid_to_date_czk", "numeric(12,2)", False, "UVER debits summed.", _MONEY),
        _c("status_code", "text", False, "A, B, C or D.", _MONEY),
        _c("status_en", "text", False, "Status in English.", _MONEY),
        _c("is_problem", "boolean", False, "Status B or D.", _MONEY),
        *GOLD_AUDIT,
    ),
)

GOLD_AGG_ACCOUNT_MONTH = Table(
    schema="gold",
    name="agg_account_month",
    grain="One account per month",
    owner=OWNER,
    description="Monthly account totals from the transaction fact and the daily snapshot.",
    retention="R2",
    primary_key=("account_sk", "month_start"),
    kind="aggregate",
    row_filter="account_filter",
    row_filter_column="account_sk",
    columns=(
        _c("account_sk", "bigint", False, "Account."),
        _c("month_start", "date", False, "First day of month."),
        _c("credits_aed", "numeric(14,2)", False, "Credits in AED.", _MONEY),
        _c("debits_aed", "numeric(14,2)", False, "Debits in AED.", _MONEY),
        _c("closing_balance_aed", "numeric(12,2)", False, "Last day of month.", _MONEY),
        _c("avg_daily_balance_aed", "numeric(12,2)", False, "Mean daily closing.", _MONEY),
        _c("transaction_count", "integer", False, "Transactions in the month."),
        *GOLD_AUDIT,
    ),
)

TABLES: tuple[Table, ...] = (
    SILVER_TRANSACTION,
    SILVER_ACCOUNT,
    SILVER_CLIENT,
    SILVER_DISPOSITION,
    SILVER_LOAN,
    SILVER_CARD,
    SILVER_STANDING_ORDER,
    SILVER_DISTRICT,
    SILVER_CODE_MAP,
    SILVER_FX_RATE_DAILY,
    GOLD_DIM_DATE,
    GOLD_DIM_DISTRICT,
    GOLD_DIM_CLIENT,
    GOLD_DIM_ACCOUNT,
    GOLD_FACT_TRANSACTION,
    GOLD_FACT_ACCOUNT_BALANCE_DAILY,
    GOLD_FACT_LOAN,
    GOLD_AGG_ACCOUNT_MONTH,
)


def table(fqn: str) -> Table:
    """Look up a table by `schema.name`."""
    for t in TABLES:
        if t.fqn == fqn:
            return t
    raise KeyError(fqn)
