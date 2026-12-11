"""Replayed core-banking source (src) and the replay staging schema.

``src`` holds the Berka bank as its own system would: Czech codes, raw formats, dates shifted
by 28 years, ``created_at``/``updated_at`` on every table (set by a trigger) and an index on
``updated_at`` for watermark reads. ``replay`` holds the whole parsed dataset; ``replay advance``
moves one day at a time from ``replay`` into ``src``.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-11
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SRC_TABLES = (
    "district",
    "account",
    "client",
    "disposition",
    "standing_order",
    "transaction",
    "loan",
    "card",
)

AUDIT = """
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()"""

SRC_SQL = f"""
CREATE OR REPLACE FUNCTION src.set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

CREATE TABLE src.district (
    district_id            integer PRIMARY KEY,
    name                   text NOT NULL,
    region                 text NOT NULL,
    inhabitants            integer NOT NULL,
    munis_lt_500           integer,
    munis_500_1999         integer,
    munis_2000_9999        integer,
    munis_ge_10000         integer,
    cities                 integer,
    urban_ratio            numeric(5,1),
    avg_salary             integer,
    unemp_rate_95          text,
    unemp_rate_96          numeric(5,2),
    entrepreneurs_per_1000 integer,
    crimes_95              text,
    crimes_96              integer,{AUDIT}
);

CREATE TABLE src.account (
    account_id      integer PRIMARY KEY,
    district_id     integer NOT NULL REFERENCES src.district,
    frequency       text NOT NULL,
    opened_date     date NOT NULL,
    current_balance numeric(12,2) NOT NULL DEFAULT 0,{AUDIT}
);

CREATE TABLE src.client (
    client_id    integer PRIMARY KEY,
    birth_number char(6) NOT NULL,
    district_id  integer NOT NULL REFERENCES src.district,{AUDIT}
);

CREATE TABLE src.disposition (
    disp_id    integer PRIMARY KEY,
    client_id  integer NOT NULL REFERENCES src.client,
    account_id integer NOT NULL REFERENCES src.account,
    type       text NOT NULL,{AUDIT}
);

CREATE TABLE src.standing_order (
    order_id   integer PRIMARY KEY,
    account_id integer NOT NULL REFERENCES src.account,
    bank_to    char(2) NOT NULL,
    account_to text NOT NULL,
    amount     numeric(12,2) NOT NULL,
    k_symbol   text,{AUDIT}
);

CREATE TABLE src.transaction (
    trans_id   integer PRIMARY KEY,
    account_id integer NOT NULL,
    trans_date date NOT NULL,
    type       text NOT NULL,
    operation  text,
    amount     numeric(12,2) NOT NULL,
    balance    numeric(12,2) NOT NULL,
    k_symbol   text,
    bank       char(2),
    account    text,{AUDIT}
);
CREATE INDEX transaction_account_date_idx ON src.transaction (account_id, trans_date);

CREATE TABLE src.loan (
    loan_id      integer PRIMARY KEY,
    account_id   integer NOT NULL REFERENCES src.account,
    granted_date date NOT NULL,
    amount       numeric(12,2) NOT NULL,
    duration     smallint NOT NULL,
    payments     numeric(12,2) NOT NULL,
    status       char(1) NOT NULL,{AUDIT}
);

CREATE TABLE src.card (
    card_id     integer PRIMARY KEY,
    disp_id     integer NOT NULL REFERENCES src.disposition,
    type        text NOT NULL,
    issued_date date NOT NULL,{AUDIT}
);

CREATE TABLE src.replay_clock (
    id          smallint PRIMARY KEY CHECK (id = 1),
    replay_date date NOT NULL,
    advanced_at timestamptz NOT NULL
);
"""

REPLAY_SQL = """
CREATE SCHEMA IF NOT EXISTS replay;

CREATE TABLE replay.district (LIKE src.district INCLUDING DEFAULTS);
ALTER TABLE replay.district DROP COLUMN created_at, DROP COLUMN updated_at;

CREATE TABLE replay.account (
    account_id  integer PRIMARY KEY,
    district_id integer NOT NULL,
    frequency   text NOT NULL,
    opened_date date NOT NULL
);
CREATE INDEX ON replay.account (opened_date);

CREATE TABLE replay.client (
    client_id    integer PRIMARY KEY,
    birth_number char(6) NOT NULL,
    district_id  integer NOT NULL,
    first_date   date              -- opening date of the client's first account
);
CREATE INDEX ON replay.client (first_date);

CREATE TABLE replay.disposition (
    disp_id    integer PRIMARY KEY,
    client_id  integer NOT NULL,
    account_id integer NOT NULL,
    type       text NOT NULL
);
CREATE INDEX ON replay.disposition (account_id);

CREATE TABLE replay.standing_order (
    order_id   integer PRIMARY KEY,
    account_id integer NOT NULL,
    bank_to    char(2) NOT NULL,
    account_to text NOT NULL,
    amount     numeric(12,2) NOT NULL,
    k_symbol   text
);
CREATE INDEX ON replay.standing_order (account_id);

CREATE TABLE replay.transaction (
    trans_id   integer PRIMARY KEY,
    account_id integer NOT NULL,
    trans_date date NOT NULL,
    type       text NOT NULL,
    operation  text,
    amount     numeric(12,2) NOT NULL,
    balance    numeric(12,2) NOT NULL,
    k_symbol   text,
    bank       char(2),
    account    text
);
CREATE INDEX ON replay.transaction (trans_date);

CREATE TABLE replay.loan (
    loan_id       integer PRIMARY KEY,
    account_id    integer NOT NULL,
    granted_date  date NOT NULL,
    amount        numeric(12,2) NOT NULL,
    duration      smallint NOT NULL,
    payments      numeric(12,2) NOT NULL,
    final_status  char(1) NOT NULL,
    insert_status char(1),         -- status written on the grant date
    maturity_date date             -- grant date plus duration months
);
CREATE INDEX ON replay.loan (granted_date);
CREATE INDEX ON replay.loan (maturity_date);

CREATE TABLE replay.card (
    card_id     integer PRIMARY KEY,
    disp_id     integer NOT NULL,
    type        text NOT NULL,
    issued_date date NOT NULL
);
CREATE INDEX ON replay.card (issued_date);
"""


def upgrade() -> None:
    op.execute(SRC_SQL)
    for table in SRC_TABLES:
        op.execute(f"CREATE INDEX {table}_updated_at_idx ON src.{table} (updated_at)")
        op.execute(
            f"CREATE TRIGGER {table}_set_updated_at BEFORE UPDATE ON src.{table}"
            " FOR EACH ROW EXECUTE FUNCTION src.set_updated_at()"
        )
    op.execute(REPLAY_SQL)


def downgrade() -> None:
    op.execute("DROP SCHEMA IF EXISTS replay CASCADE")
    op.execute("DROP TABLE IF EXISTS src.replay_clock")
    for table in reversed(SRC_TABLES):
        op.execute(f"DROP TABLE IF EXISTS src.{table}")
    op.execute("DROP FUNCTION IF EXISTS src.set_updated_at()")
