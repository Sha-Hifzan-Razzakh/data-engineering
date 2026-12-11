-- silver.dld_developer: one row per DLD developer, derived from silver.dld_project.
-- Lives with the DLD gold SQL because it is built by the same gold run, after projects load.
CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.dld_developer (
    developer_number    integer PRIMARY KEY,
    developer_name      text NOT NULL,                   -- latest name seen on a project
    project_count       integer NOT NULL,
    first_project_date  date,
    _run_id             bigint NOT NULL,                 -- gold run that last wrote the row
    _updated_at         timestamptz NOT NULL DEFAULT now()
);
