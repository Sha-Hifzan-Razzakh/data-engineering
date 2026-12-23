"""Model-written SQL (ASSIST-10, docs/assist/SPEC.md section 16): a fallback, off by default.

When no named query or recipe fits a question, the planner may ask a model for one read-only
query. Every guarantee of the named queries still holds:

* ``schema``: the schema context the model sees (allowed tables that exist, columns, types,
  descriptions, PII flags, keys, joins, row estimates);
* ``validate``: one ``SELECT`` / ``WITH`` over allowed, schema-qualified tables, no writes, no
  denied functions, no system catalogs (sqlglot, postgres dialect);
* ``executor``: the validated text runs through the named queries' read-only path and statement
  timeout, PII masked, values JSON-safe, stamped with an ``AsOf``;
* ``generate``: the ``sql.v1`` prompt, one repair after a rejection or a database error, and the
  offline scripted fake;
* ``golden``: the accuracy check over the demo database (``de-assist sql eval``).
"""

FREE_SQL = "free_sql"
"""``QueryResult.name`` of model-written SQL."""

__all__ = ["FREE_SQL"]
