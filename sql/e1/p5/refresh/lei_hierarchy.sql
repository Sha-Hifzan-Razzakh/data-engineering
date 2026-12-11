-- Rebuild silver.lei_hierarchy from silver.lei_entity and silver.lei_relationship.
-- Parameters: run_id, max_depth. A full rebuild: the US/AE subset is small.
-- Each LEI walks up its active direct parents. A node already on the path stops the walk
-- (cycle guard), as does max_depth; the ultimate parent is the last node reached when the walk
-- ended cleanly.
CREATE TEMP TABLE _lei_direct ON COMMIT DROP AS
SELECT DISTINCT ON (child_lei) child_lei::text AS child_lei, parent_lei::text AS parent_lei
FROM silver.lei_relationship
WHERE relationship_type = 'direct_parent'
  AND relationship_status = 'ACTIVE'
  AND NOT is_deleted
ORDER BY child_lei, last_update_ts DESC, parent_lei;

CREATE TEMP TABLE _lei_walk ON COMMIT DROP AS
WITH RECURSIVE walk (lei, node, depth, path, is_cycle) AS (
    SELECT e.lei::text, e.lei::text, 0, ARRAY[e.lei::text], false
    FROM silver.lei_entity AS e
    WHERE NOT e.is_deleted
    UNION ALL
    SELECT w.lei, d.parent_lei, w.depth + 1, w.path || d.parent_lei, d.parent_lei = ANY (w.path)
    FROM walk AS w
    JOIN _lei_direct AS d ON d.child_lei = w.node
    WHERE NOT w.is_cycle
      AND w.depth < %(max_depth)s
)
SELECT * FROM walk;

TRUNCATE silver.lei_hierarchy;

INSERT INTO silver.lei_hierarchy (
    lei, direct_parent_lei, ultimate_parent_lei, reported_ultimate_lei, depth, has_cycle,
    hit_max_depth, chain, _run_id, _updated_at
)
SELECT
    last.lei,
    first_hop.node,
    CASE WHEN last.depth > 0 AND NOT flags.has_cycle AND NOT flags.hit_max_depth
         THEN last.node END,
    reported.parent_lei,
    last.depth,
    flags.has_cycle,
    flags.hit_max_depth,
    last.path,
    %(run_id)s,
    now()
FROM (
    SELECT DISTINCT ON (lei) lei, node, depth, path
    FROM _lei_walk
    ORDER BY lei, depth DESC
) AS last
JOIN (
    SELECT lei,
           bool_or(is_cycle) AS has_cycle,
           bool_or(depth >= %(max_depth)s AND NOT is_cycle) AS hit_max_depth
    FROM _lei_walk
    GROUP BY lei
) AS flags ON flags.lei = last.lei
LEFT JOIN _lei_walk AS first_hop ON first_hop.lei = last.lei AND first_hop.depth = 1
LEFT JOIN (
    SELECT DISTINCT ON (child_lei) child_lei::text AS child_lei, parent_lei::text AS parent_lei
    FROM silver.lei_relationship
    WHERE relationship_type = 'ultimate_parent'
      AND relationship_status = 'ACTIVE'
      AND NOT is_deleted
    ORDER BY child_lei, last_update_ts DESC, parent_lei
) AS reported ON reported.child_lei = last.lei
