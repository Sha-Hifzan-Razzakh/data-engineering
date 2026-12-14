-- silver ddl
CREATE TABLE IF NOT EXISTS "silver"."account" (
    "account_id" bigint NOT NULL,
    "district_id" integer NOT NULL,
    "statement_frequency" text NOT NULL,
    "opened_date" date NOT NULL,
    "current_balance_czk" numeric(12,2) NOT NULL,
    _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(),
    _source_ref text NOT NULL,
    _row_hash char(64) NOT NULL,
    _src_updated_at timestamptz NOT NULL,
    is_deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY ("account_id")
);

-- staging ddl
CREATE UNLOGGED TABLE IF NOT EXISTS "stage"."account" (
    "account_id" bigint,
    "district_id" integer,
    "statement_frequency" text,
    "opened_date" date,
    "current_balance_czk" numeric(12,2),
    "_row_hash" char(64) NOT NULL,
    "_src_updated_at" timestamptz NOT NULL,
    "_run_id" bigint NOT NULL,
    "_source_ref" text NOT NULL
);

-- row hash
encode(sha256(convert_to(jsonb_build_array("s"."district_id", "s"."statement_frequency", "s"."opened_date", "s"."current_balance_czk")::text, 'UTF8')), 'hex');

-- merge
MERGE INTO "silver"."account" AS t
USING "stage"."account" AS s
   ON t."account_id" = s."account_id"
WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"
             AND s._row_hash <> t._row_hash THEN
  UPDATE SET "district_id" = s."district_id",
             "statement_frequency" = s."statement_frequency",
             "opened_date" = s."opened_date",
             "current_balance_czk" = s."current_balance_czk",
             "_row_hash" = s."_row_hash",
             "_src_updated_at" = s."_src_updated_at",
             "_run_id" = s."_run_id",
             is_deleted = false
WHEN NOT MATCHED THEN
  INSERT ("account_id", "district_id", "statement_frequency", "opened_date", "current_balance_czk", "_row_hash", "_src_updated_at", "_run_id", "_source_ref", "_ingested_at", "is_deleted")
  VALUES (s."account_id", s."district_id", s."statement_frequency", s."opened_date", s."current_balance_czk", s."_row_hash", s."_src_updated_at", s."_run_id", s."_source_ref", now(), false);

-- soft delete (keys in stage.account_keys)
UPDATE "silver"."account" AS t
   SET is_deleted = true, _run_id = %(run_id)s
 WHERE NOT t.is_deleted
   AND NOT EXISTS (SELECT 1 FROM "stage"."account_keys" AS k WHERE k."account_id" = t."account_id");

-- projection
SELECT "account_id", "district_id", "frequency", "opened_date", "current_balance" FROM "src"."account";

