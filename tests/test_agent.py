from __future__ import annotations

import pytest

from homelab_truenas.agent import TrueNASAgent, TrueNASClient
from homelab_truenas.runtime.events import EventBus
from homelab_truenas.runtime.settings import Settings


@pytest.mark.asyncio
async def test_client_list_pools_dry_run(settings):
    events = EventBus()
    client = TrueNASClient(settings, events)
    pools = await client.list_pools()
    assert pools == [{"name": "tank", "status": "ONLINE", "dry_run": True}]


@pytest.mark.asyncio
async def test_client_list_datasets_dry_run(settings):
    events = EventBus()
    client = TrueNASClient(settings, events)
    datasets = await client.list_datasets()
    assert datasets == [{"id": "tank/imports", "dry_run": True}]


@pytest.mark.asyncio
async def test_agent_health_dry_run(tmp_path):
    settings = Settings(
        dry_run=True,
        data_dir=tmp_path,
        sqlite_path=tmp_path / "memory.db",
        truenas_url=None,
        secrets_backend="memory",
        load_secrets=False,
    )
    events = EventBus()
    agent = TrueNASAgent(settings=settings, events=events)
    health = await agent.health()
    assert health.agent == "truenas"
    assert health.healthy is True
    assert health.details["pools"] == ["tank"]
    assert health.details["dry_run"] is True


@pytest.mark.asyncio
async def test_agent_start_copy_dry_run_without_temporal(tmp_path):
    """No Temporal server is running in CI — start_copy must degrade gracefully
    to a synthesized local dry-run workflow id rather than raising."""
    settings = Settings(
        dry_run=True,
        data_dir=tmp_path,
        sqlite_path=tmp_path / "memory.db",
        truenas_url=None,
        secrets_backend="memory",
        load_secrets=False,
    )
    events = EventBus()
    agent = TrueNASAgent(settings=settings, events=events)
    workflow_id = await agent.start_copy("/mnt/qnap/media")
    assert workflow_id
    assert isinstance(workflow_id, str)

    mem = await agent._mem()
    rec = await mem.get(workflow_id, namespace="workflows")
    assert rec is not None
    assert rec.value["dry_run"] is True
    assert rec.value["status"] == "completed"


@pytest.mark.asyncio
async def test_agent_run_planner_executor_dry_run(tmp_path):
    settings = Settings(
        dry_run=True,
        data_dir=tmp_path,
        sqlite_path=tmp_path / "memory.db",
        truenas_url=None,
        secrets_backend="memory",
        load_secrets=False,
    )
    events = EventBus()
    agent = TrueNASAgent(settings=settings, events=events)
    result = await agent.run("show me my pools and datasets")
    assert result.agent == "truenas"
    assert result.data["pools"] == [{"name": "tank", "status": "ONLINE", "dry_run": True}]
    assert result.data["datasets"] == [{"id": "tank/imports", "dry_run": True}]


@pytest.mark.asyncio
async def test_agent_monitor_dry_run_ok(tmp_path):
    settings = Settings(
        dry_run=True,
        data_dir=tmp_path,
        sqlite_path=tmp_path / "memory.db",
        truenas_url=None,
        secrets_backend="memory",
        load_secrets=False,
    )
    events = EventBus()
    agent = TrueNASAgent(settings=settings, events=events)
    from homelab_truenas.runtime.protocol import MonitorJob

    result = await agent.monitor(MonitorJob(name="nightly"))
    assert result.ok is True
    assert result.findings == []
