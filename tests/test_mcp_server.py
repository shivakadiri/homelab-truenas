from __future__ import annotations

import pytest

from homelab_truenas.agent import TrueNASAgent
from homelab_truenas.mcp_server import health, list_datasets, list_pools, run, set_agent, start_copy
from homelab_truenas.runtime.events import EventBus
from homelab_truenas.runtime.settings import Settings


@pytest.fixture(autouse=True)
def _agent_for_mcp(tmp_path):
    settings = Settings(
        dry_run=True,
        data_dir=tmp_path,
        sqlite_path=tmp_path / "memory.db",
        truenas_url=None,
        secrets_backend="memory",
        load_secrets=False,
    )
    set_agent(TrueNASAgent(settings=settings, events=EventBus()))
    yield
    set_agent(None)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_mcp_health_tool_dry_run():
    result = await health()
    assert result["agent"] == "truenas"
    assert result["healthy"] is True


@pytest.mark.asyncio
async def test_mcp_list_pools_tool_dry_run():
    pools = await list_pools()
    assert pools == [{"name": "tank", "status": "ONLINE", "dry_run": True}]


@pytest.mark.asyncio
async def test_mcp_list_datasets_tool_dry_run():
    datasets = await list_datasets()
    assert datasets == [{"id": "tank/imports", "dry_run": True}]


@pytest.mark.asyncio
async def test_mcp_run_tool_dry_run():
    result = await run("what pools do I have?")
    assert result["agent"] == "truenas"
    assert "pools" in result["data"]


@pytest.mark.asyncio
async def test_mcp_start_copy_tool_dry_run():
    result = await start_copy("/mnt/qnap/media")
    assert "workflow_id" in result
    assert result["workflow_id"]
