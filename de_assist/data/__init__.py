"""Evidence D: named, read-only data queries over ``ctl``, ``gold`` and quarantine (SPEC 4).

``catalog()`` lists the queries; ``run_query`` runs one on a connection; ``CatalogQueryRunner``
is the ``QueryRunner`` the workflow and the recipes use.
"""

from de_assist.data.catalog import QUERIES, QueryParams, catalog, get_query
from de_assist.data.errors import DataQueryError, QueryParamsError, UnknownQuery
from de_assist.data.executor import CatalogQueryRunner, run_query

__all__ = [
    "QUERIES",
    "CatalogQueryRunner",
    "DataQueryError",
    "QueryParams",
    "QueryParamsError",
    "UnknownQuery",
    "catalog",
    "get_query",
    "run_query",
]
