-- silver ddl
CREATE TABLE IF NOT EXISTS "silver"."disposition" (
    "disp_id" bigint NOT NULL,
    "client_id" bigint NOT NULL,
    "account_id" bigint NOT NULL,
    "role" text NOT NULL,
    _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(),
    _source_ref text NOT NULL,
    _row_hash char(64) NOT NULL,
    _src_updated_at timestamptz NOT NULL,
    is_deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY ("disp_id")
);

-- staging ddl
CREATE UNLOGGED TABLE IF NOT EXISTS "stage"."disposition" (
    "disp_id" bigint,
    "client_id" bigint,
    "account_id" bigint,
    "role" text,
    "_row_hash" char(64) NOT NULL,
    "_src_updated_at" timestamptz NOT NULL,
    "_run_id" bigint NOT NULL,
    "_source_ref" text NOT NULL
);

-- row hash
encode(sha256(convert_to(jsonb_build_array("s"."client_id", "s"."account_id", "s"."role")::text, 'UTF8')), 'hex');

-- merge
MERGE INTO "silver"."disposition" AS t
USING "stage"."disposition" AS s
   ON t."disp_id" = s."disp_id"
WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"
             AND s._row_hash <> t._row_hash THEN
  UPDATE SET "client_id" = s."client_id",
             "account_id" = s."account_id",
             "role" = s."role",
             "_row_hash" = s."_row_hash",
             "_src_updated_at" = s."_src_updated_at",
             "_run_id" = s."_run_id",
             is_deleted = false
WHEN NOT MATCHED THEN
  INSERT ("disp_id", "client_id", "account_id", "role", "_row_hash", "_src_updated_at", "_run_id", "_source_ref", "_ingested_at", "is_deleted")
  VALUES (s."disp_id", s."client_id", s."account_id", s."role", s."_row_hash", s."_src_updated_at", s."_run_id", s."_source_ref", now(), false);

-- soft delete (keys in stage.disposition_keys)
UPDATE "silver"."disposition" AS t
   SET is_deleted = true, _run_id = %(run_id)s
 WHERE NOT t.is_deleted
   AND NOT EXISTS (SELECT 1 FROM "stage"."disposition_keys" AS k WHERE k."disp_id" = t."disp_id");

-- projection
SELECT "disp_id", "client_id", "account_id", "type" FROM "src"."disposition";

