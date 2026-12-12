"""Errors the read model raises; the API maps them to its error envelope."""

from __future__ import annotations


class InspectError(Exception):
    """Base class: ``code`` is the API error code."""

    code = "BAD_REQUEST"


class NotFound(InspectError):
    """The pipeline, run, entity or backfill does not exist (HTTP 404)."""

    code = "NOT_FOUND"


class BadRequest(InspectError):
    """A parameter is invalid (HTTP 400)."""

    code = "BAD_REQUEST"
