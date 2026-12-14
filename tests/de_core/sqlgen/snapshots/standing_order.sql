-- silver ddl
CREATE TABLE IF NOT EXISTS "silver"."standing_order" (
    "order_id" bigint NOT NULL,
    "account_id" bigint NOT NULL,
    "recipient_bank" char(2) NOT NULL,
    "recipient_account" text NOT NULL,
    "amount_czk" numeric(12,2) NOT NULL,
    "purpose_en" text NOT NULL,
    _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(),
    _source_ref text NOT NULL,
    _row_hash char(64) NOT NULL,
    _src_updated_at timestamptz NOT NULL,
    is_deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY ("order_id")
);

-- staging ddl
CREATE UNLOGGED TABLE IF NOT EXISTS "stage"."standing_order" (
    "order_id" bigint,
    "account_id" bigint,
    "recipient_bank" char(2),
    "recipient_account" text,
    "amount_czk" numeric(12,2),
    "purpose_en" text,
    "_row_hash" char(64) NOT NULL,
    "_src_updated_at" timestamptz NOT NULL,
    "_run_id" bigint NOT NULL,
    "_source_ref" text NOT NULL
);

-- row hash
encode(sha256(convert_to(jsonb_build_array("s"."account_id", "s"."recipient_bank", "s"."recipient_account", "s"."amount_czk", "s"."purpose_en")::text, 'UTF8')), 'hex');

-- merge
MERGE INTO "silver"."standing_order" AS t
USING "stage"."standing_order" AS s
   ON t."order_id" = s."order_id"
WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"
             AND s._row_hash <> t._row_hash THEN
  UPDATE SET "account_id" = s."account_id",
             "recipient_bank" = s."recipient_bank",
             "recipient_account" = s."recipient_account",
             "amount_czk" = s."amount_czk",
             "purpose_en" = s."purpose_en",
             "_row_hash" = s."_row_hash",
             "_src_updated_at" = s."_src_updated_at",
             "_run_id" = s."_run_id",
             is_deleted = false
WHEN NOT MATCHED THEN
  INSERT ("order_id", "account_id", "recipient_bank", "recipient_account", "amount_czk", "purpose_en", "_row_hash", "_src_updated_at", "_run_id", "_source_ref", "_ingested_at", "is_deleted")
  VALUES (s."order_id", s."account_id", s."recipient_bank", s."recipient_account", s."amount_czk", s."purpose_en", s."_row_hash", s."_src_updated_at", s."_run_id", s."_source_ref", now(), false);

-- soft delete (keys in stage.standing_order_keys)
UPDATE "silver"."standing_order" AS t
   SET is_deleted = true, _run_id = %(run_id)s
 WHERE NOT t.is_deleted
   AND NOT EXISTS (SELECT 1 FROM "stage"."standing_order_keys" AS k WHERE k."order_id" = t."order_id");

-- projection
SELECT "order_id", "account_id", "bank_to", "account_to", "amount", "k_symbol" FROM "src"."standing_order";

