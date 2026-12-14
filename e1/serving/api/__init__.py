"""Read-only FastAPI service over Epic 1 gold.

Layers: routers (HTTP) -> services (masking, paging rules) -> repositories (SQL) -> a small
connection pool. Run with ``uvicorn --factory e1.serving.api.app:create_app``.
"""
