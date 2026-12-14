"""Epic 1 recovery: nightly backup clones, retention purges and restore drills (P6, PR-39).

Every plan is generated from the single-source catalog in ``e1.catalog.columns`` and run
through a small ``SqlRunner`` protocol, so the logic is testable without a workspace.
"""
