"""Exit statuses shared by the ``engine`` and ``de-inspect`` command lines.

A command that produces a return code exits with it (0-4, :class:`de_core.errors.ReturnCode`).
:class:`ReturnCodeGroup` is the root command group and handles everything a command does not:

* a usage error (unknown option, missing DSN, ``typer.BadParameter``) exits **64**
  (``EX_USAGE``), never 2, so it can't be mistaken for "no new data";
* :class:`~de_core.errors.CommandUsageError` prints its message and exits 64;
* :class:`~de_core.errors.ConfigError` prints its message and exits 4, another de_core error
  exits with its own return code (2 for a held lock, 3 for a quality breach, else 4);
* any other uncaught exception prints one line and exits 4. ``DE_DEBUG=1`` adds the traceback;
* a reader that closes the pipe early (``de-assist queries list | head``) ends the command
  quietly with 0: the rest of the output had nowhere to go, which is what the reader asked for.

Commands that open a ``ctl.run`` close it as 4 themselves before the error gets here.
"""

from __future__ import annotations

import os
import sys
import traceback
from typing import Any

import typer
from typer.core import TyperGroup

from de_core.errors import (
    EX_USAGE,
    CommandUsageError,
    ConfigError,
    DeCoreError,
    ReturnCode,
    exit_code_for,
)

DEBUG_ENV = "DE_DEBUG"


def _base(name: str) -> type[Exception]:
    # Typer >= 0.20 vendors click (typer._click) and older releases use click itself: take the
    # exception classes from typer's own BadParameter so both work.
    return next(c for c in typer.BadParameter.__mro__ if c.__name__ == name)


_UsageError = _base("UsageError")
_ClickException = _base("ClickException")


def _debug() -> bool:
    return os.environ.get("DE_DEBUG", "") not in ("", "0")


def one_line(exc: BaseException) -> str:
    """The first line of an error's message (psycopg errors add DETAIL and HINT lines)."""
    text = str(exc).strip()
    return text.splitlines()[0] if text else type(exc).__name__


def fail(prefix: str, exc: BaseException) -> typer.Exit:
    """Print ``prefix: message`` to stderr and return the ``typer.Exit`` to raise.

    de_core errors print their whole message (a config error lists every problem); anything
    else prints its first line. ``DE_DEBUG=1`` prints the traceback first. The exit status is
    :func:`de_core.errors.exit_code_for` (64, the error's return code, or 4).
    """
    if _debug():
        traceback.print_exception(exc)
    text = str(exc) if isinstance(exc, DeCoreError) else f"{type(exc).__name__}: {one_line(exc)}"
    typer.echo(f"{prefix}: {text}", err=True)
    return typer.Exit(exit_code_for(exc))


def pipe_closed() -> typer.Exit:
    """The reader of stdout went away: point stdout at /dev/null, return the ``Exit(0)`` to raise.

    Without the redirect Python flushes the buffered output again at exit, fails the same way
    and prints "Exception ignored ... BrokenPipeError" to stderr.
    """
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, sys.stdout.fileno())
        os.close(devnull)
    except (OSError, ValueError):  # stdout already closed or not a real file
        pass
    return typer.Exit(int(ReturnCode.SUCCESS))


class ReturnCodeGroup(TyperGroup):
    """Root group: usage errors exit 64, ``ConfigError`` and uncaught exceptions exit 4."""

    def make_context(
        self, info_name: str | None, args: list[str], parent: Any = None, **extra: Any
    ) -> Any:
        try:
            return super().make_context(info_name, args, parent=parent, **extra)
        except _UsageError as exc:  # unknown option, no command given
            exc.exit_code = EX_USAGE  # type: ignore[attr-defined]
            raise
        except BrokenPipeError as exc:  # `--help | head`
            raise pipe_closed() from exc

    def invoke(self, ctx: Any) -> Any:
        try:
            return super().invoke(ctx)
        except _UsageError as exc:  # typer.BadParameter, missing options, unknown commands
            exc.exit_code = EX_USAGE  # type: ignore[attr-defined]
            raise
        except (typer.Exit, typer.Abort, _ClickException):
            raise
        except BrokenPipeError as exc:  # the reader closed the pipe (`| head`): not a failure
            raise pipe_closed() from exc
        except CommandUsageError as exc:
            raise fail("error", exc) from exc
        except ConfigError as exc:
            raise fail("configuration error", exc) from exc
        except DeCoreError as exc:  # its own return code: 2 for a held lock, 3 for a breach
            raise fail("error", exc) from exc
        except Exception as exc:
            if _debug():
                traceback.print_exception(exc)
            hint = "" if _debug() else f" (set {DEBUG_ENV}=1 for the traceback)"
            typer.echo(f"error: {type(exc).__name__}: {one_line(exc)}{hint}", err=True)
            raise typer.Exit(int(ReturnCode.FAILURE)) from exc
