"""Pipeline Inspector: a read-only view of every pipeline, run, entity and its data.

The read model (one module per area) reads the ``ctl`` schema and the layer tables the engine
already writes and returns plain JSON-ready dicts shaped as ``docs/inspector/SPEC.md``
section 2. Nothing here writes to the warehouse: every read runs in a read-only transaction
with a statement timeout (:mod:`de_core.inspect.db`).

Modules: ``settings`` (env), ``db`` (read-only transactions, small query helpers), ``pii``
(masking from ``ctl.column_map``), ``counts`` (exact or estimated row counts), ``schedules``
(DAG YAML), ``configs`` (pipeline.yaml lookup), ``overview``, ``pipelines``, ``runs``,
``rows``, ``entities``, ``quarantine``, ``backfills``; ``demo`` builds a demo database.
"""

from de_core.inspect.errors import BadRequest, InspectError, NotFound
from de_core.inspect.settings import Settings

__all__ = ["BadRequest", "InspectError", "NotFound", "Settings"]
