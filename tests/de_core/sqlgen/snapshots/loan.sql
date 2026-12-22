-- silver ddl
CREATE TABLE IF NOT EXISTS "silver"."loan" (
    "loan_id" bigint NOT NULL,
    "account_id" bigint NOT NULL,
    "granted_date" date NOT NULL,
    "maturity_date" date NOT NULL,
    "amount_czk" numeric(12,2) NOT NULL,
    "duration_months" smallint NOT NULL,
    "payment_czk" numeric(12,2) NOT NULL,
    "status_code" char(1) NOT NULL,
    "status_en" text NOT NULL,
    "is_finished" boolean NOT NULL,
    "is_problem" boolean NOT NULL,
    _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(),
    _source_ref text NOT NULL,
    _row_hash char(64) NOT NULL,
    _src_updated_at timestamptz NOT NULL,
    is_deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY ("loan_id")
);

-- staging ddl
CREATE UNLOGGED TABLE IF NOT EXISTS "stage"."loan" (
    "loan_id" bigint,
    "account_id" bigint,
    "granted_date" date,
    "maturity_date" date,
    "amount_czk" numeric(12,2),
    "duration_months" smallint,
    "payment_czk" numeric(12,2),
    "status_code" char(1),
    "status_en" text,
    "is_finished" boolean,
    "is_problem" boolean,
    "_row_hash" char(64) NOT NULL,
    "_src_updated_at" timestamptz NOT NULL,
    "_run_id" bigint NOT NULL,
    "_source_ref" text NOT NULL
);

-- row hash
encode(sha256(convert_to(jsonb_build_array("s"."account_id", "s"."granted_date", "s"."maturity_date", "s"."amount_czk", "s"."duration_months", "s"."payment_czk", "s"."status_code", "s"."status_en", "s"."is_finished", "s"."is_problem")::text, 'UTF8')), 'hex');

-- merge
MERGE INTO "silver"."loan" AS t
USING "stage"."loan" AS s
   ON t."loan_id" = s."loan_id"
WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"
             AND s._row_hash <> t._row_hash THEN
  UPDATE SET "account_id" = s."account_id",
             "granted_date" = s."granted_date",
             "maturity_date" = s."maturity_date",
             "amount_czk" = s."amount_czk",
             "duration_months" = s."duration_months",
             "payment_czk" = s."payment_czk",
             "status_code" = s."status_code",
             "status_en" = s."status_en",
             "is_finished" = s."is_finished",
             "is_problem" = s."is_problem",
             "_row_hash" = s."_row_hash",
             "_src_updated_at" = s."_src_updated_at",
             "_run_id" = s."_run_id",
             is_deleted = false
WHEN NOT MATCHED THEN
  INSERT ("loan_id", "account_id", "granted_date", "maturity_date", "amount_czk", "duration_months", "payment_czk", "status_code", "status_en", "is_finished", "is_problem", "_row_hash", "_src_updated_at", "_run_id", "_source_ref", "_ingested_at", "is_deleted")
  VALUES (s."loan_id", s."account_id", s."granted_date", s."maturity_date", s."amount_czk", s."duration_months", s."payment_czk", s."status_code", s."status_en", s."is_finished", s."is_problem", s."_row_hash", s."_src_updated_at", s."_run_id", s."_source_ref", now(), false);

-- soft delete (keys in stage.loan_keys)
UPDATE "silver"."loan" AS t
   SET is_deleted = true, _run_id = %(run_id)s
 WHERE NOT t.is_deleted
   AND NOT EXISTS (SELECT 1 FROM "stage"."loan_keys" AS k WHERE k."loan_id" = t."loan_id");

-- projection
SELECT "loan_id", "account_id", "granted_date", "duration", "amount", "payments", "status" FROM "src"."loan";

