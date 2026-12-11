-- silver ddl
CREATE TABLE IF NOT EXISTS "silver"."district" (
    "district_id" integer NOT NULL,
    "name" text NOT NULL,
    "region" text NOT NULL,
    "inhabitants" integer NOT NULL,
    "munis_lt_500" integer,
    "munis_500_1999" integer,
    "munis_2000_9999" integer,
    "munis_ge_10000" integer,
    "cities" integer,
    "urban_ratio_pct" numeric(5,1),
    "avg_salary_czk" integer,
    "unemployment_rate_95" numeric(5,2),
    "unemployment_rate_95_missing" boolean NOT NULL,
    "unemployment_rate_96" numeric(5,2),
    "entrepreneurs_per_1000" integer,
    "crimes_95" integer,
    "crimes_95_missing" boolean NOT NULL,
    "crimes_96" integer,
    _run_id bigint NOT NULL,
    _ingested_at timestamptz NOT NULL DEFAULT now(),
    _source_ref text NOT NULL,
    _row_hash char(64) NOT NULL,
    _src_updated_at timestamptz NOT NULL,
    is_deleted boolean NOT NULL DEFAULT false,
    PRIMARY KEY ("district_id")
);

-- staging ddl
CREATE UNLOGGED TABLE IF NOT EXISTS "stage"."district" (
    "district_id" integer,
    "name" text,
    "region" text,
    "inhabitants" integer,
    "munis_lt_500" integer,
    "munis_500_1999" integer,
    "munis_2000_9999" integer,
    "munis_ge_10000" integer,
    "cities" integer,
    "urban_ratio_pct" numeric(5,1),
    "avg_salary_czk" integer,
    "unemployment_rate_95" numeric(5,2),
    "unemployment_rate_95_missing" boolean,
    "unemployment_rate_96" numeric(5,2),
    "entrepreneurs_per_1000" integer,
    "crimes_95" integer,
    "crimes_95_missing" boolean,
    "crimes_96" integer,
    "_row_hash" char(64) NOT NULL,
    "_src_updated_at" timestamptz NOT NULL,
    "_run_id" bigint NOT NULL,
    "_source_ref" text NOT NULL
);

-- row hash
encode(sha256(convert_to(jsonb_build_array("s"."name", "s"."region", "s"."inhabitants", "s"."munis_lt_500", "s"."munis_500_1999", "s"."munis_2000_9999", "s"."munis_ge_10000", "s"."cities", "s"."urban_ratio_pct", "s"."avg_salary_czk", "s"."unemployment_rate_95", "s"."unemployment_rate_95_missing", "s"."unemployment_rate_96", "s"."entrepreneurs_per_1000", "s"."crimes_95", "s"."crimes_95_missing", "s"."crimes_96")::text, 'UTF8')), 'hex');

-- merge
MERGE INTO "silver"."district" AS t
USING "stage"."district" AS s
   ON t."district_id" = s."district_id"
WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"
             AND s._row_hash <> t._row_hash THEN
  UPDATE SET "name" = s."name",
             "region" = s."region",
             "inhabitants" = s."inhabitants",
             "munis_lt_500" = s."munis_lt_500",
             "munis_500_1999" = s."munis_500_1999",
             "munis_2000_9999" = s."munis_2000_9999",
             "munis_ge_10000" = s."munis_ge_10000",
             "cities" = s."cities",
             "urban_ratio_pct" = s."urban_ratio_pct",
             "avg_salary_czk" = s."avg_salary_czk",
             "unemployment_rate_95" = s."unemployment_rate_95",
             "unemployment_rate_95_missing" = s."unemployment_rate_95_missing",
             "unemployment_rate_96" = s."unemployment_rate_96",
             "entrepreneurs_per_1000" = s."entrepreneurs_per_1000",
             "crimes_95" = s."crimes_95",
             "crimes_95_missing" = s."crimes_95_missing",
             "crimes_96" = s."crimes_96",
             "_row_hash" = s."_row_hash",
             "_src_updated_at" = s."_src_updated_at",
             "_run_id" = s."_run_id",
             is_deleted = false
WHEN NOT MATCHED THEN
  INSERT ("district_id", "name", "region", "inhabitants", "munis_lt_500", "munis_500_1999", "munis_2000_9999", "munis_ge_10000", "cities", "urban_ratio_pct", "avg_salary_czk", "unemployment_rate_95", "unemployment_rate_95_missing", "unemployment_rate_96", "entrepreneurs_per_1000", "crimes_95", "crimes_95_missing", "crimes_96", "_row_hash", "_src_updated_at", "_run_id", "_source_ref", "_ingested_at", "is_deleted")
  VALUES (s."district_id", s."name", s."region", s."inhabitants", s."munis_lt_500", s."munis_500_1999", s."munis_2000_9999", s."munis_ge_10000", s."cities", s."urban_ratio_pct", s."avg_salary_czk", s."unemployment_rate_95", s."unemployment_rate_95_missing", s."unemployment_rate_96", s."entrepreneurs_per_1000", s."crimes_95", s."crimes_95_missing", s."crimes_96", s."_row_hash", s."_src_updated_at", s."_run_id", s."_source_ref", now(), false);

-- soft delete (keys in stage.district_keys)
UPDATE "silver"."district" AS t
   SET is_deleted = true, _run_id = %(run_id)s
 WHERE NOT t.is_deleted
   AND NOT EXISTS (SELECT 1 FROM "stage"."district_keys" AS k WHERE k."district_id" = t."district_id");

-- projection
SELECT "district_id", "name", "region", "inhabitants", "munis_lt_500", "munis_500_1999", "munis_2000_9999", "munis_ge_10000", "cities", "urban_ratio", "avg_salary", "unemp_rate_95", "unemp_rate_96", "entrepreneurs_per_1000", "crimes_95", "crimes_96" FROM "src"."district";

