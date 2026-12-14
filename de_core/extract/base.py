"""Source interface and a factory that picks an adapter by ``source.type``."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator
from typing import Any, TypeVar

from de_core.errors import ConfigError

Record = dict[str, Any]
SourceBuilder = Callable[..., "BaseSource"]
B = TypeVar("B", bound=SourceBuilder)

_REGISTRY: dict[str, SourceBuilder] = {}


class BaseSource(ABC):
    """A source system that yields raw records one at a time."""

    @abstractmethod
    def read(self) -> Iterator[Record]:
        """Yield every record for this extraction, in source order."""


def register_source(kind: str) -> Callable[[B], B]:
    """Class or function decorator registering a builder for ``source.type == kind``."""

    def decorator(builder: B) -> B:
        if kind in _REGISTRY:
            raise ConfigError(f"source type {kind!r} is already registered")
        _REGISTRY[kind] = builder
        return builder

    return decorator


def create_source(kind: str, **options: Any) -> BaseSource:
    """Build the adapter registered for ``kind`` with its options."""
    try:
        builder = _REGISTRY[kind]
    except KeyError:
        known = ", ".join(sorted(_REGISTRY)) or "none"
        raise ConfigError(f"unknown source type {kind!r} (registered: {known})") from None
    return builder(**options)


def source_types() -> list[str]:
    """Registered source types, sorted."""
    return sorted(_REGISTRY)
