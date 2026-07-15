"""Per-request dry_run override (Plan vs Agent mode from the UI)."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Iterator

_dry_run_override: ContextVar[bool | None] = ContextVar("homelab_dry_run", default=None)


@contextmanager
def dry_run_override(value: bool | None) -> Iterator[None]:
    if value is None:
        yield
        return
    token = _dry_run_override.set(bool(value))
    try:
        yield
    finally:
        _dry_run_override.reset(token)


def resolve_dry_run(default: bool, context: dict | None = None) -> bool:
    if context and "dry_run" in context:
        return bool(context["dry_run"])
    override = _dry_run_override.get()
    if override is not None:
        return override
    return default
