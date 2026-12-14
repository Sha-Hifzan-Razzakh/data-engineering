"""Pipeline layer for API and file sources: payload transforms, table creation, the
bronze-to-silver runner and gold SQL files.

``tables.ensure_pipeline_tables`` creates each entity's bronze, silver, staging and
quarantine tables from config; ``api_pipeline.run_entity`` runs one entity from source to
silver as an audited ``ctl.run``; ``api_pipeline.build_gold`` refreshes gold tables from the
SQL files named in the config.
"""

from de_core.pipeline.api_pipeline import (
    RunResult,
    SilverCounts,
    build_gold,
    build_source,
    ensure_gold,
    load_silver,
    run_entity,
)
from de_core.pipeline.sqlfiles import apply_sql_dir, find_repo_root, resolve_path, run_sql_file
from de_core.pipeline.tables import (
    TableReport,
    build_quarantine_ddl,
    ensure_entity_tables,
    ensure_helpers,
    ensure_pipeline_tables,
)
from de_core.pipeline.transforms import TRANSFORMS, column_expression, normalise_type

__all__ = [
    "TRANSFORMS",
    "RunResult",
    "SilverCounts",
    "TableReport",
    "apply_sql_dir",
    "build_gold",
    "build_quarantine_ddl",
    "build_source",
    "column_expression",
    "ensure_entity_tables",
    "ensure_gold",
    "ensure_helpers",
    "ensure_pipeline_tables",
    "find_repo_root",
    "load_silver",
    "normalise_type",
    "resolve_path",
    "run_entity",
    "run_sql_file",
]
