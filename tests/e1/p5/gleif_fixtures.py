"""Tiny golden copy ZIPs built from the CSV fixtures, and LEIs by letter."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures" / "gleif"
LEI: dict[str, str] = json.loads((FIXTURES / "leis.json").read_text())


def golden_zip(tmp_path: Path, csv_name: str, zip_name: str | None = None) -> Path:
    """Wrap one fixture CSV in a ZIP named like a published golden copy file."""
    name = zip_name or f"20251103-0800-gleif-goldencopy-{csv_name.split('_')[0]}.csv.zip"
    target = tmp_path / name
    with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.write(FIXTURES / csv_name, arcname=csv_name)
    return target
