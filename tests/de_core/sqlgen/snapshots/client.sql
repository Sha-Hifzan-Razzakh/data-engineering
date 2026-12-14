-- silver ddl
CREATE TABLE IF NOT EXISTS "silver"."client" (
    "client_id" bigint NOT NULL,
    "birth_date" date NOT NULL,
    "gender" char(1) NOT NULL,
    "district_id" integer NOT NULL,
    _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(),
    _source_ref text NOT NULL,
    _row_hash char(64) NOT NULL,
    _src_updated_at timestamptz NOT NULL,
    is_deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY ("client_id")
);

-- staging ddl
CREATE UNLOGGED TABLE IF NOT EXISTS "stage"."client" (
    "client_id" bigint,
    "birth_date" date,
    "gender" char(1),
    "district_id" integer,
    "_row_hash" char(64) NOT NULL,
    "_src_updated_at" timestamptz NOT NULL,
    "_run_id" bigint NOT NULL,
    "_source_ref" text NOT NULL
);

-- row hash
encode(sha256(convert_to(jsonb_build_array("s"."birth_date", "s"."gender", "s"."district_id")::text, 'UTF8')), 'hex');

-- merge
MERGE INTO "silver"."client" AS t
USING "stage"."client" AS s
   ON t."client_id" = s."client_id"
WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"
             AND s._row_hash <> t._row_hash THEN
  UPDATE SET "birth_date" = s."birth_date",
             "gender" = s."gender",
             "district_id" = s."district_id",
             "_row_hash" = s."_row_hash",
             "_src_updated_at" = s."_src_updated_at",
             "_run_id" = s."_run_id",
             is_deleted = false
WHEN NOT MATCHED THEN
  INSERT ("client_id", "birth_date", "gender", "district_id", "_row_hash", "_src_updated_at", "_run_id", "_source_ref", "_ingested_at", "is_deleted")
  VALUES (s."client_id", s."birth_date", s."gender", s."district_id", s."_row_hash", s."_src_updated_at", s."_run_id", s."_source_ref", now(), false);

-- soft delete (keys in stage.client_keys)
UPDATE "silver"."client" AS t
   SET is_deleted = true, _run_id = %(run_id)s
 WHERE NOT t.is_deleted
   AND NOT EXISTS (SELECT 1 FROM "stage"."client_keys" AS k WHERE k."client_id" = t."client_id");

-- projection
SELECT "client_id", "birth_number", "district_id" FROM "src"."client";

