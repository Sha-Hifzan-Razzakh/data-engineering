"""The analysis store over the ``assist`` schema (SPEC section 9) and the writer role's grants.

The store's names load on first use, so ``de_assist.db.grants`` (what ``de-assist db
grant-writer`` and the Airflow init step import) needs only the base dependencies: the store
pulls in the answer engine and LlamaIndex.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from de_assist.db.store import (
        AnalysisDraft,
        AnalysisFilters,
        AnalysisRecord,
        AnalysisStore,
        SourceRecord,
        compare_records,
    )

__all__ = [
    "AnalysisDraft",
    "AnalysisFilters",
    "AnalysisRecord",
    "AnalysisStore",
    "SourceRecord",
    "compare_records",
]


def __getattr__(name: str) -> Any:
    if name in __all__:
        from de_assist.db import store

        return getattr(store, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
