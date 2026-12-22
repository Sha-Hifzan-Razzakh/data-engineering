"""The built-in recipes (docs/assist/SPEC.md section 5.4); importing this package registers them.

Pipeline health (``ctl.*``): ``run_reliability_daily``, ``step_duration_profile``,
``quarantine_trend``, ``freshness_sla``, ``reconciliation_health``. Business data (``gold.*``):
``account_balance_trend``, ``complaint_trend``, ``bank_quarter_movers``. Every recipe runs daily
when scheduled, except ``bank_quarter_movers``, which runs weekly like the FDIC load it reads.
"""

from de_assist.analytics.recipes import (
    account_balance_trend,
    bank_quarter_movers,
    complaint_trend,
    freshness_sla,
    quarantine_trend,
    reconciliation_health,
    run_reliability_daily,
    step_duration_profile,
)

__all__ = [
    "account_balance_trend",
    "bank_quarter_movers",
    "complaint_trend",
    "freshness_sla",
    "quarantine_trend",
    "reconciliation_health",
    "run_reliability_daily",
    "step_duration_profile",
]
