-- P5 views over the DLD silver tables built by P2 (E1-PR-18): the names, keys and licence
-- status counterparty matching reads, without changing P2's tables. Contact fields (phone,
-- email) stay out: matching doesn't need them and they are personal data.
CREATE OR REPLACE VIEW silver.v_p5_dld_developer AS
SELECT
    d.developer_number::bigint             AS developer_id,
    d.developer_name                       AS name_en,
    upper(btrim(d.developer_name))         AS name_en_upper,
    NULL::text                             AS name_ar,          -- not in the P2 projects feed
    'unknown'::text                        AS licence_status,   -- no developer licence feed yet
    d.project_count,
    d.first_project_date
FROM silver.dld_developer AS d;

CREATE OR REPLACE VIEW silver.v_p5_dld_broker AS
SELECT
    b.broker_key,
    b.broker_number::bigint                AS broker_id,
    b.broker_name                          AS name_en,
    upper(btrim(b.broker_name))            AS name_en_upper,
    b.broker_name_ar                       AS name_ar,
    b.office_name,
    upper(btrim(b.office_name))            AS office_name_upper,
    b.licence_start,
    b.licence_end,
    CASE
        WHEN b.licence_end IS NULL THEN 'unknown'
        WHEN b.licence_end >= current_date THEN 'active'
        ELSE 'expired'
    END                                    AS licence_status
FROM silver.dld_broker AS b
WHERE NOT b.is_deleted;
