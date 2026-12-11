-- silver.lei_hierarchy: direct and ultimate parent per LEI, walked from silver.lei_relationship
-- by sql/e1/p5/refresh/lei_hierarchy.sql. GLEIF's own reported ultimate parent sits beside the
-- walked one, so disagreements are visible.
CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.lei_hierarchy (
    lei                        char(20)    PRIMARY KEY,
    direct_parent_lei          char(20),             -- active IS_DIRECTLY_CONSOLIDATED_BY parent
    ultimate_parent_lei        char(20),             -- top of the walked chain; null on a cycle
    reported_ultimate_lei      char(20),             -- active IS_ULTIMATELY_CONSOLIDATED_BY parent
    depth                      smallint    NOT NULL, -- 0 = no parent
    has_cycle                  boolean     NOT NULL,
    hit_max_depth              boolean     NOT NULL,
    chain                      text[]      NOT NULL, -- the LEIs walked, starting with lei
    _run_id                    bigint      NOT NULL,
    _updated_at                timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS lei_hierarchy_ultimate ON silver.lei_hierarchy (ultimate_parent_lei);
