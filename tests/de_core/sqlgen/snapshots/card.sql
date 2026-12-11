-- silver ddl
CREATE TABLE IF NOT EXISTS "silver"."card" (
    "card_id" bigint NOT NULL,
    "disp_id" bigint NOT NULL,
    "card_type" text NOT NULL,
    "issued_date" date NOT NULL,
    _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(),
    _source_ref text NOT NULL,
    _row_hash char(64) NOT NULL,
    _src_updated_at timestamptz NOT NULL,
    is_deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY ("card_id")
);

-- staging ddl
CREATE UNLOGGED TABLE IF NOT EXISTS "stage"."card" (
    "card_id" bigint,
    "disp_id" bigint,
    "card_type" text,
    "issued_date" date,
    "_row_hash" char(64) NOT NULL,
    "_src_updated_at" timestamptz NOT NULL,
    "_run_id" bigint NOT NULL,
    "_source_ref" text NOT NULL
);

-- row hash
encode(sha256(convert_to(jsonb_build_array("s"."disp_id", "s"."card_type", "s"."issued_date")::text, 'UTF8')), 'hex');

-- merge
MERGE INTO "silver"."card" AS t
USING "stage"."card" AS s
   ON t."card_id" = s."card_id"
WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"
             AND s._row_hash <> t._row_hash THEN
  UPDATE SET "disp_id" = s."disp_id",
             "card_type" = s."card_type",
             "issued_date" = s."issued_date",
             "_row_hash" = s."_row_hash",
             "_src_updated_at" = s."_src_updated_at",
             "_run_id" = s."_run_id",
             is_deleted = false
WHEN NOT MATCHED THEN
  INSERT ("card_id", "disp_id", "card_type", "issued_date", "_row_hash", "_src_updated_at", "_run_id", "_source_ref", "_ingested_at", "is_deleted")
  VALUES (s."card_id", s."disp_id", s."card_type", s."issued_date", s."_row_hash", s."_src_updated_at", s."_run_id", s."_source_ref", now(), false);

-- soft delete (keys in stage.card_keys)
UPDATE "silver"."card" AS t
   SET is_deleted = true, _run_id = %(run_id)s
 WHERE NOT t.is_deleted
   AND NOT EXISTS (SELECT 1 FROM "stage"."card_keys" AS k WHERE k."card_id" = t."card_id");

-- projection
SELECT "card_id", "disp_id", "type", "issued_date" FROM "src"."card";

