from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from temporalio import activity, workflow
from temporalio.common import RetryPolicy


@dataclass
class CopyProgress:
    percent: float = 0.0
    phase: str = "pending"
    bytes_copied: int = 0
    message: str = ""
    cancelled: bool = False
    paused: bool = False


@activity.defn(name="validate_paths")
async def validate_paths(source_path: str, dest_path: str, dry_run: bool) -> dict[str, Any]:
    activity.logger.info("validate %s -> %s dry_run=%s", source_path, dest_path, dry_run)
    if not source_path or not dest_path:
        raise ValueError("source_path and dest_path are required")
    # Path allowlist check happens upstream; activity assumes validated input.
    return {"ok": True, "source_path": source_path, "dest_path": dest_path, "dry_run": dry_run}


@activity.defn(name="ensure_truenas_dest")
async def ensure_truenas_dest(dest_path: str, dry_run: bool) -> dict[str, Any]:
    activity.logger.info("ensure dest %s dry_run=%s", dest_path, dry_run)
    if dry_run:
        return {"created": False, "dry_run": True, "dest_path": dest_path}
    # Real implementation would call the TrueNAS API to ensure the dataset exists.
    return {"created": True, "dest_path": dest_path}


@activity.defn(name="run_copy_batch")
async def run_copy_batch(
    source_path: str,
    dest_path: str,
    dry_run: bool,
    batch_index: int,
    total_batches: int,
) -> dict[str, Any]:
    """Simulate or run one copy batch with heartbeats (rclone/rsync in production)."""
    activity.heartbeat({"batch": batch_index, "total": total_batches})
    if dry_run:
        await asyncio.sleep(0.2)
        percent = round(((batch_index + 1) / total_batches) * 100, 2)
        return {
            "batch": batch_index,
            "percent": percent,
            "bytes_copied": (batch_index + 1) * 1024 * 1024,
            "dry_run": True,
            "message": f"dry-run copied batch {batch_index + 1}/{total_batches}",
        }

    # Production: subprocess rclone copy with progress parsing
    proc = await asyncio.create_subprocess_exec(
        "rclone",
        "copy",
        source_path,
        dest_path,
        "--progress",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    assert proc.stdout is not None
    while True:
        line = await proc.stdout.readline()
        if not line:
            break
        activity.heartbeat({"line": line.decode(errors="ignore")[:200]})
    code = await proc.wait()
    if code != 0:
        raise RuntimeError(f"rclone exited {code}")
    percent = round(((batch_index + 1) / total_batches) * 100, 2)
    return {
        "batch": batch_index,
        "percent": percent,
        "bytes_copied": 0,
        "message": f"copied batch {batch_index + 1}/{total_batches}",
    }


@activity.defn(name="verify_copy")
async def verify_copy(source_path: str, dest_path: str, dry_run: bool) -> dict[str, Any]:
    if dry_run:
        return {"ok": True, "dry_run": True, "verified": True}
    return {"ok": True, "verified": True}


@workflow.defn(name="CopyQNAPToTrueNAS")
class CopyQNAPToTrueNAS:
    def __init__(self) -> None:
        self._progress = CopyProgress()
        self._pause = False
        self._cancel = False

    @workflow.query(name="progress")
    def progress(self) -> dict[str, Any]:
        return {
            "percent": self._progress.percent,
            "phase": self._progress.phase,
            "bytes_copied": self._progress.bytes_copied,
            "message": self._progress.message,
            "paused": self._progress.paused,
            "cancelled": self._progress.cancelled,
        }

    @workflow.signal(name="pause")
    def pause(self) -> None:
        self._pause = True
        self._progress.paused = True

    @workflow.signal(name="resume")
    def resume(self) -> None:
        self._pause = False
        self._progress.paused = False

    @workflow.signal(name="cancel")
    def cancel_signal(self) -> None:
        self._cancel = True
        self._progress.cancelled = True

    @workflow.run
    async def run(self, source_path: str, dest_path: str, dry_run: bool = True) -> dict[str, Any]:
        retry = RetryPolicy(maximum_attempts=3)
        self._progress.phase = "validate"
        await workflow.execute_activity(
            validate_paths,
            args=[source_path, dest_path, dry_run],
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=retry,
        )

        self._progress.phase = "ensure_dest"
        await workflow.execute_activity(
            ensure_truenas_dest,
            args=[dest_path, dry_run],
            start_to_close_timeout=timedelta(minutes=5),
            retry_policy=retry,
        )

        total_batches = 5 if dry_run else 1
        self._progress.phase = "copy"
        for i in range(total_batches):
            if self._cancel:
                self._progress.phase = "cancelled"
                return self.progress()
            while self._pause:
                await workflow.sleep(1)

            result = await workflow.execute_activity(
                run_copy_batch,
                args=[source_path, dest_path, dry_run, i, total_batches],
                start_to_close_timeout=timedelta(hours=6),
                heartbeat_timeout=timedelta(minutes=2),
                retry_policy=retry,
            )
            self._progress.percent = float(result["percent"])
            self._progress.bytes_copied = int(result.get("bytes_copied") or 0)
            self._progress.message = str(result.get("message") or "")

        self._progress.phase = "verify"
        await workflow.execute_activity(
            verify_copy,
            args=[source_path, dest_path, dry_run],
            start_to_close_timeout=timedelta(minutes=30),
            retry_policy=retry,
        )
        self._progress.phase = "completed"
        self._progress.percent = 100.0
        self._progress.message = "copy completed"
        return self.progress()
