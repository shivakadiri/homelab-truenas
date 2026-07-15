from __future__ import annotations

import time
from typing import Any

from homelab_truenas.runtime.events import EventBus, get_event_bus
from homelab_truenas.runtime.settings import Settings, get_settings


class TemporalHelper:
    """Thin Temporal client wrapper. All temporalio imports are lazy so the

    agent works fine (falling back to dry-run) when Temporal/temporalio is
    unavailable — see homelab_truenas.agent.TrueNASAgent.start_copy.
    """

    def __init__(
        self,
        settings: Settings | None = None,
        events: EventBus | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.events = events or get_event_bus()
        self._client: Any = None

    async def connect(self) -> Any:
        if self._client is not None:
            return self._client
        try:
            from temporalio.client import Client

            self._client = await Client.connect(
                self.settings.temporal_host,
                namespace=self.settings.temporal_namespace,
            )
            return self._client
        except Exception as exc:  # noqa: BLE001
            await self.events.emit_type(
                "workflow.failed",
                source="temporal",
                target="temporal",
                error=f"connect_failed: {exc}",
            )
            raise

    async def start_copy_qnap_truenas(
        self,
        *,
        source_path: str,
        dest_path: str,
        dry_run: bool | None = None,
        workflow_id: str | None = None,
    ) -> str:
        dry = self.settings.dry_run if dry_run is None else dry_run
        wf_id = workflow_id or f"copy-qnap-truenas-{int(time.time())}"

        await self.events.emit_type(
            "workflow.started",
            source="temporal",
            target="CopyQNAPToTrueNAS",
            payload={
                "workflow_id": wf_id,
                "source_path": source_path,
                "dest_path": dest_path,
                "dry_run": dry,
            },
        )

        client = await self.connect()
        handle = await client.start_workflow(
            "CopyQNAPToTrueNAS",
            args=[source_path, dest_path, dry],
            id=wf_id,
            task_queue=self.settings.temporal_task_queue,
        )
        return handle.id

    async def get_progress(self, workflow_id: str) -> dict[str, Any]:
        client = await self.connect()
        handle = client.get_workflow_handle(workflow_id)
        try:
            progress = await handle.query("progress")
            await self.events.emit_type(
                "workflow.progress",
                source="temporal",
                target=workflow_id,
                payload=progress if isinstance(progress, dict) else {"value": progress},
            )
            return progress if isinstance(progress, dict) else {"progress": progress}
        except Exception as exc:  # noqa: BLE001
            desc = await handle.describe()
            return {
                "workflow_id": workflow_id,
                "status": str(desc.status),
                "error": str(exc),
            }

    async def cancel(self, workflow_id: str) -> None:
        client = await self.connect()
        handle = client.get_workflow_handle(workflow_id)
        await handle.cancel()
        await self.events.emit_type(
            "workflow.failed",
            source="temporal",
            target=workflow_id,
            payload={"reason": "cancelled"},
        )

    async def signal_pause(self, workflow_id: str) -> None:
        client = await self.connect()
        handle = client.get_workflow_handle(workflow_id)
        await handle.signal("pause")


_helper: TemporalHelper | None = None


def get_temporal_helper() -> TemporalHelper:
    global _helper
    if _helper is None:
        _helper = TemporalHelper()
    return _helper
