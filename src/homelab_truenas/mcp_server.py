from __future__ import annotations

from typing import Any

from mcp.server.fastmcp import FastMCP

from homelab_truenas.agent import TrueNASAgent
from homelab_truenas.runtime.settings import get_settings

settings = get_settings()

mcp = FastMCP(
    "homelab-truenas",
    instructions="TrueNAS homelab agent — pools, datasets, health, and QNAP copy workflows.",
    host=settings.agent_service_host,
    port=settings.agent_service_port,
    streamable_http_path=settings.mcp_path,
)

_agent: TrueNASAgent | None = None


def get_agent() -> TrueNASAgent:
    """Lazily build the singleton TrueNASAgent (keeps import-time side effects minimal)."""
    global _agent
    if _agent is None:
        _agent = TrueNASAgent()
    return _agent


def set_agent(agent: TrueNASAgent) -> None:
    """Test hook to inject a pre-built agent (e.g. with a temp data dir)."""
    global _agent
    _agent = agent


@mcp.tool()
async def run(message: str, context: dict[str, Any] | None = None) -> dict[str, Any]:
    """Send a natural-language message to the TrueNAS agent; returns an AgentResult-shaped dict."""
    result = await get_agent().run(message, context)
    return result.model_dump()


@mcp.tool()
async def chat(message: str, context: dict[str, Any] | None = None) -> dict[str, Any]:
    """Alias for `run` — chat with the TrueNAS agent."""
    return await run(message, context)


@mcp.tool()
async def health() -> dict[str, Any]:
    """Report TrueNAS agent health (pool names, dry_run flag)."""
    result = await get_agent().health()
    return result.model_dump()


@mcp.tool()
async def list_pools() -> list[dict[str, Any]]:
    """List TrueNAS storage pools."""
    return await get_agent().client.list_pools()


@mcp.tool()
async def list_datasets() -> list[dict[str, Any]]:
    """List TrueNAS datasets."""
    return await get_agent().client.list_datasets()


@mcp.tool()
async def start_copy(source_path: str, dest_path: str | None = None) -> dict[str, Any]:
    """Start (or dry-run) a QNAP -> TrueNAS copy workflow. Returns the workflow id."""
    workflow_id = await get_agent().start_copy(source_path, dest_path)
    return {"workflow_id": workflow_id}
