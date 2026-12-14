"""Synthetic ECB csvdata files (tests and the inspector demo): real layout, made-up rates.

Rates follow a slow deterministic wave so neighbouring days differ; weekends are left out
(ECB publishes on working days only), so carry-forward is exercised too.
"""

from __future__ import annotations

import math
from datetime import date, timedelta
from pathlib import Path

HEADER = "KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE,OBS_STATUS"


def write_synthetic_ecb(path: Path, start: date, end: date) -> Path:
    lines = [HEADER]
    d = start
    while d <= end:
        if d.weekday() < 5:
            t = (d - date(2021, 1, 1)).days
            usd = 1.10 + 0.05 * math.sin(t / 90)
            czk = 25.50 + 0.80 * math.cos(t / 120)
            lines.append(f"EXR.D.USD.EUR.SP00.A,D,USD,EUR,SP00,A,{d.isoformat()},{usd:.4f},A")
            lines.append(f"EXR.D.CZK.EUR.SP00.A,D,CZK,EUR,SP00,A,{d.isoformat()},{czk:.3f},A")
        d += timedelta(days=1)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path
