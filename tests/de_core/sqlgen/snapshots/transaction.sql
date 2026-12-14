-- silver ddl
CREATE TABLE IF NOT EXISTS "silver"."transaction" (
    "trans_id" bigint NOT NULL,
    "account_id" bigint NOT NULL,
    "trans_date" date NOT NULL,
    "direction" text NOT NULL,
    "type_code" text NOT NULL,
    "operation_en" text NOT NULL,
    "category_en" text NOT NULL,
    "amount_czk" numeric(12,2) NOT NULL,
    "signed_amount_czk" numeric(12,2) NOT NULL,
    "balance_czk" numeric(12,2) NOT NULL,
    "counterparty_bank" char(2),
    "counterparty_account" text,
    _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(),
    _source_ref text NOT NULL,
    _row_hash char(64) NOT NULL,
    _src_updated_at timestamptz NOT NULL,
    is_deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY ("trans_id")
);

-- staging ddl
CREATE UNLOGGED TABLE IF NOT EXISTS "stage"."transaction" (
    "trans_id" bigint,
    "account_id" bigint,
    "trans_date" date,
    "direction" text,
    "type_code" text,
    "operation_en" text,
    "category_en" text,
    "amount_czk" numeric(12,2),
    "signed_amount_czk" numeric(12,2),
    "balance_czk" numeric(12,2),
    "counterparty_bank" char(2),
    "counterparty_account" text,
    "_row_hash" char(64) NOT NULL,
    "_src_updated_at" timestamptz NOT NULL,
    "_run_id" bigint NOT NULL,
    "_source_ref" text NOT NULL
);

-- row hash
encode(sha256(convert_to(jsonb_build_array("s"."account_id", "s"."trans_date", "s"."direction", "s"."type_code", "s"."operation_en", "s"."category_en", "s"."amount_czk", "s"."signed_amount_czk", "s"."balance_czk", "s"."counterparty_bank", "s"."counterparty_account")::text, 'UTF8')), 'hex');

-- merge
MERGE INTO "silver"."transaction" AS t
USING "stage"."transaction" AS s
   ON t."trans_id" = s."trans_id"
WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"
             AND s._row_hash <> t._row_hash THEN
  UPDATE SET "account_id" = s."account_id",
             "trans_date" = s."trans_date",
             "direction" = s."direction",
             "type_code" = s."type_code",
             "operation_en" = s."operation_en",
             "category_en" = s."category_en",
             "amount_czk" = s."amount_czk",
             "signed_amount_czk" = s."signed_amount_czk",
             "balance_czk" = s."balance_czk",
             "counterparty_bank" = s."counterparty_bank",
             "counterparty_account" = s."counterparty_account",
             "_row_hash" = s."_row_hash",
             "_src_updated_at" = s."_src_updated_at",
             "_run_id" = s."_run_id",
             is_deleted = false
WHEN NOT MATCHED THEN
  INSERT ("trans_id", "account_id", "trans_date", "direction", "type_code", "operation_en", "category_en", "amount_czk", "signed_amount_czk", "balance_czk", "counterparty_bank", "counterparty_account", "_row_hash", "_src_updated_at", "_run_id", "_source_ref", "_ingested_at", "is_deleted")
  VALUES (s."trans_id", s."account_id", s."trans_date", s."direction", s."type_code", s."operation_en", s."category_en", s."amount_czk", s."signed_amount_czk", s."balance_czk", s."counterparty_bank", s."counterparty_account", s."_row_hash", s."_src_updated_at", s."_run_id", s."_source_ref", now(), false);

-- soft delete (keys in stage.transaction_keys)
UPDATE "silver"."transaction" AS t
   SET is_deleted = true, _run_id = %(run_id)s
 WHERE NOT t.is_deleted
   AND NOT EXISTS (SELECT 1 FROM "stage"."transaction_keys" AS k WHERE k."trans_id" = t."trans_id");

-- projection
SELECT "trans_id", "account_id", "trans_date", "type", "operation", "k_symbol", "amount", "balance", "bank", "account" FROM "src"."transaction" WHERE (trans_date <= (SELECT replay_date FROM src.replay_clock));

