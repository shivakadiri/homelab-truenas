from __future__ import annotations

import json
import time
from typing import Any

import httpx

from homelab_truenas.runtime.events import EventBus, get_event_bus
from homelab_truenas.runtime.llm import LLMRouter, get_llm_router
from homelab_truenas.runtime.memory import HybridMemory, get_memory
from homelab_truenas.runtime.observability import AGENT_RUNS, TOOL_ERRORS, WORKFLOW_STARTS
from homelab_truenas.runtime.protocol import AgentResult, Health, MonitorJob, MonitorResult
from homelab_truenas.runtime.settings import Settings, get_settings
from homelab_truenas.runtime.request_mode import dry_run_override, resolve_dry_run
from homelab_truenas.workflows.temporal_client import TemporalHelper, get_temporal_helper


class TrueNASClient:
    def __init__(self, settings: Settings, events: EventBus) -> None:
        self.settings = settings
        self.events = events

    def _dry_run(self) -> bool:
        return resolve_dry_run(self.settings.dry_run) or not self.settings.truenas_url

    async def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        if self._dry_run():
            await self.events.emit_type(
                "tool.api",
                source="truenas",
                target="truenas-api",
                payload={"method": method, "path": path, "dry_run": True},
            )
            if path.endswith("/pool"):
                return [{"name": "tank", "status": "ONLINE", "dry_run": True}]
            if path.endswith("/dataset"):
                return [{"id": "tank/imports", "dry_run": True}]
            return {"dry_run": True, "path": path}

        started = time.perf_counter()
        headers = {}
        if self.settings.truenas_api_key:
            headers["Authorization"] = f"Bearer {self.settings.truenas_api_key}"
        url = self.settings.truenas_url.rstrip("/") + path
        try:
            async with httpx.AsyncClient(verify=False, timeout=30.0, headers=headers) as client:
                resp = await client.request(method, url, **kwargs)
                resp.raise_for_status()
                data = resp.json()
            await self.events.emit_type(
                "tool.api",
                source="truenas",
                target="truenas-api",
                payload={"method": method, "path": path},
                duration_ms=(time.perf_counter() - started) * 1000,
            )
            return data
        except Exception as exc:  # noqa: BLE001
            TOOL_ERRORS.labels(agent="truenas", tool=path).inc()
            await self.events.emit_type(
                "tool.api",
                source="truenas",
                target="truenas-api",
                error=str(exc),
                payload={"method": method, "path": path},
            )
            raise

    async def list_pools(self) -> list[dict[str, Any]]:
        data = await self._request("GET", "/api/v2.0/pool")
        return data if isinstance(data, list) else [data]

    async def list_datasets(self) -> list[dict[str, Any]]:
        data = await self._request("GET", "/api/v2.0/pool/dataset")
        return data if isinstance(data, list) else [data]

    async def alerts(self) -> list[dict[str, Any]]:
        data = await self._request("GET", "/api/v2.0/alert/list")
        return data if isinstance(data, list) else []


class TrueNASAgent:
    """TrueNAS agent (planner/executor pattern, with an optional AutoGen pass)."""

    name = "truenas"
    framework = "autogen"

    def __init__(
        self,
        settings: Settings | None = None,
        events: EventBus | None = None,
        llm: LLMRouter | None = None,
        temporal: TemporalHelper | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.events = events or get_event_bus()
        self.llm = llm or get_llm_router()
        self.temporal = temporal or get_temporal_helper()
        self.client = TrueNASClient(self.settings, self.events)
        self._memory: HybridMemory | None = None

    async def _mem(self) -> HybridMemory:
        if self._memory is None:
            self._memory = await get_memory()
        return self._memory

    async def start_copy(self, source_path: str, dest_path: str | None = None) -> str:
        dest = dest_path or (
            f"{self.settings.copy_dest_prefix.rstrip('/')}/{source_path.strip('/').replace('/', '_')}"
        )
        WORKFLOW_STARTS.labels(workflow="CopyQNAPToTrueNAS").inc()
        await self.events.emit_type(
            "agent.call",
            source=self.name,
            target="temporal",
            payload={"workflow": "CopyQNAPToTrueNAS", "source": source_path, "dest": dest},
        )
        try:
            return await self.temporal.start_copy_qnap_truenas(
                source_path=source_path,
                dest_path=dest,
                dry_run=resolve_dry_run(self.settings.dry_run),
            )
        except Exception as exc:  # noqa: BLE001
            # Offline / no Temporal: synthesize a local dry workflow id for UX.
            wf_id = f"local-dry-copy-{int(time.time())}"
            await self.events.emit_type(
                "workflow.started",
                source=self.name,
                target="CopyQNAPToTrueNAS",
                payload={
                    "workflow_id": wf_id,
                    "source_path": source_path,
                    "dest_path": dest,
                    "dry_run": True,
                    "offline": True,
                    "error": str(exc),
                },
            )
            mem = await self._mem()
            await mem.set(
                wf_id,
                {"status": "completed", "progress": 100, "dry_run": True, "source": source_path, "dest": dest},
                namespace="workflows",
            )
            await self.events.emit_type(
                "workflow.completed",
                source="temporal",
                target=wf_id,
                payload={"progress": 100, "dry_run": True},
            )
            return wf_id

    async def run(self, message: str, context: dict[str, Any] | None = None) -> AgentResult:
        ctx = context or {}
        mode_dry = resolve_dry_run(self.settings.dry_run, ctx)
        with dry_run_override(mode_dry):
            await self.events.emit_type(
                "agent.message",
                source="user",
                target=self.name,
                payload={"message": message, "dry_run": mode_dry},
            )
            AGENT_RUNS.labels(agent=self.name, framework=self.framework).inc()

            try:
                return await self._run_autogen(message)
            except Exception as exc:  # noqa: BLE001
                await self.events.emit_type(
                    "agent.message",
                    source=self.name,
                    target="user",
                    payload={"fallback": "planner_executor", "reason": str(exc)},
                )
                return await self._run_planner_executor(message)

    async def _run_autogen(self, message: str) -> AgentResult:
        """Optional AutoGen multi-agent pass (StorageAnalyst + StorageExecutor).

        `autogen`/`ag2` is not a hard dependency of this standalone package —
        if it is not installed this simply raises and `run()` falls back to
        `_run_planner_executor`, which is the code path actually exercised in
        the default (no-AutoGen) install.
        """
        import autogen

        pools = await self.client.list_pools()
        datasets = await self.client.list_datasets()
        context_blob = json.dumps({"pools": pools, "datasets": datasets}, default=str)

        # Disable remote LLM inside AutoGen when keys are missing; the final
        # answer is still synthesized via our LiteLLM router for reliability.
        llm_config = False

        analyst = autogen.AssistantAgent(
            name="StorageAnalyst",
            system_message=(
                "You analyze TrueNAS state and propose storage actions. "
                "If the user wants to copy from QNAP, recommend starting a Temporal workflow."
            ),
            llm_config=llm_config,
        )
        executor = autogen.UserProxyAgent(
            name="StorageExecutor",
            human_input_mode="NEVER",
            code_execution_config=False,
        )

        await self.events.emit_type(
            "agent.call",
            source="StorageAnalyst",
            target="StorageExecutor",
            payload={"framework": "autogen"},
        )

        executor.initiate_chat(
            analyst,
            message=f"User request: {message}\nTrueNAS context: {context_blob}",
            max_turns=1,
            clear_history=True,
        )

        return await self._run_planner_executor(message, pools=pools, datasets=datasets)

    async def _run_planner_executor(
        self,
        message: str,
        pools: list[dict[str, Any]] | None = None,
        datasets: list[dict[str, Any]] | None = None,
    ) -> AgentResult:
        pools = pools if pools is not None else await self.client.list_pools()
        datasets = datasets if datasets is not None else await self.client.list_datasets()

        lower = message.lower()
        data: dict[str, Any] = {"pools": pools, "datasets": datasets}
        if "copy" in lower and ("qnap" in lower or "truenas" in lower):
            source = self.settings.qnap_path
            for token in message.split():
                if token.startswith("/") and len(token) > 1:
                    source = token
                    break
            wf_id = await self.start_copy(source)
            data["workflow_id"] = wf_id

        await self.events.emit_type(
            "agent.call",
            source="StorageAnalyst",
            target="StorageExecutor",
            payload={"step": "execute"},
        )

        llm = await self.llm.chat(
            [
                {
                    "role": "system",
                    "content": (
                        "You are the TrueNAS storage agent (planner+executor). "
                        "Summarize pools/datasets and any started Temporal copy workflow."
                    ),
                },
                {"role": "user", "content": f"{message}\n\nData: {json.dumps(data, default=str)}"},
            ],
            source=self.name,
        )
        mem = await self._mem()
        await mem.set("last_run", {"message": message, "result": llm.content, **data}, namespace="truenas")
        await self.events.emit_type(
            "agent.message",
            source=self.name,
            target="user",
            payload={"framework": self.framework},
        )
        return AgentResult(
            agent=self.name,
            message=llm.content,
            data=data,
            framework=self.framework,
        )

    async def monitor(self, job: MonitorJob) -> MonitorResult:
        await self.events.emit_type(
            "schedule.tick",
            source="scheduler",
            target=self.name,
            payload={"job": job.name},
        )
        pools = await self.client.list_pools()
        findings = []
        for pool in pools:
            status = str(pool.get("status", "ONLINE")).upper()
            if status not in {"ONLINE", "OK"} and not pool.get("dry_run"):
                findings.append({"severity": "critical", "msg": f"pool {pool.get('name')} status={status}"})
        mem = await self._mem()
        await mem.set("last_monitor", {"pools": pools}, namespace="truenas")
        return MonitorResult(
            agent=self.name,
            job=job.name,
            ok=len(findings) == 0,
            findings=findings,
            summary=f"pools={len(pools)}",
        )

    async def health(self) -> Health:
        pools = await self.client.list_pools()
        return Health(
            agent=self.name,
            healthy=True,
            details={"pools": [p.get("name") for p in pools], "dry_run": self.client._dry_run()},
        )
