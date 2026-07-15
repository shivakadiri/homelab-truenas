"""Vendored runtime for the TrueNAS agent (no shared package)."""

from homelab_truenas.runtime.events import EventBus, get_event_bus
from homelab_truenas.runtime.protocol import AgentResult, Health, MonitorJob, MonitorResult
from homelab_truenas.runtime.settings import Settings, get_settings

__all__ = [
    "AgentResult",
    "EventBus",
    "Health",
    "MonitorJob",
    "MonitorResult",
    "Settings",
    "get_event_bus",
    "get_settings",
]
