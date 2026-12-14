-- Rebuild silver.dld_developer rows for developers whose projects changed since the last
-- gold run. Parameters: since_run_id (exclusive), run_id (this gold run).
-- The name is the one on the developer's most recently adopted (else started) project.
CREATE TEMP TABLE _dld_changed_developers ON COMMIT DROP AS
SELECT DISTINCT developer_number
FROM silver.dld_project
WHERE _run_id > %(since_run_id)s;

DELETE FROM silver.dld_developer AS d
USING _dld_changed_developers AS c
WHERE d.developer_number = c.developer_number;

INSERT INTO silver.dld_developer (
    developer_number, developer_name, project_count, first_project_date, _run_id, _updated_at
)
SELECT
    p.developer_number,
    (array_agg(p.developer_name ORDER BY COALESCE(p.adoption_date, p.start_date) DESC NULLS LAST,
                                         p._run_id DESC)
         FILTER (WHERE p.developer_name IS NOT NULL))[1],
    count(*)::integer,
    min(COALESCE(p.start_date, p.adoption_date)),
    %(run_id)s,
    now()
FROM silver.dld_project AS p
JOIN _dld_changed_developers AS c ON c.developer_number = p.developer_number
WHERE NOT p.is_deleted
GROUP BY p.developer_number
HAVING bool_or(p.developer_name IS NOT NULL);
