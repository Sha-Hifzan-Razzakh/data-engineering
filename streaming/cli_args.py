"""Argument parsing shared by the ``python -m streaming...`` check tools.

``--help`` prints the module docstring and exits 0 before anything connects. A usage error
exits 64 (EX_USAGE), not argparse's 2, which the repo reserves for "nothing to do".
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from typing import NoReturn

EX_USAGE = 64


class UsageParser(argparse.ArgumentParser):
    """An :class:`argparse.ArgumentParser` that exits 64 on a usage error."""

    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(EX_USAGE, f"{self.prog}: error: {message}\n")


def parser_for(module: str, doc: str | None) -> UsageParser:
    """A parser for ``python -m <module>`` whose help text is the module docstring."""
    return UsageParser(
        prog=f"python -m {module}",
        description=doc,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )


def parse_no_options(
    module: str, doc: str | None, argv: Sequence[str] | None = None
) -> argparse.Namespace:
    """Parse a command line for a tool that takes no options (only ``--help``)."""
    return parser_for(module, doc).parse_args(argv)
