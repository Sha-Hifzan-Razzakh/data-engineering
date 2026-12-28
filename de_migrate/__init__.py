"""Schema migration checks: prove a table change on copies of the demo database.

MIG-01 of the schema migration agent. ``de-migrate check`` runs eight gates over a change (the
working tree against a base revision) and says pass or fail for each. There is no model here:
the gates are plain code, so they judge a hand-written change and an agent's change alike.
"""
