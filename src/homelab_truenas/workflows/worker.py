from __future__ import annotations

import asyncio

from homelab_truenas.runtime.settings import get_settings
from homelab_truenas.workflows.copy_qnap_truenas import (
    CopyQNAPToTrueNAS,
    ensure_truenas_dest,
    run_copy_batch,
    validate_paths,
    verify_copy,
)


async def main() -> None:
    from temporalio.client import Client
    from temporalio.worker import Worker

    settings = get_settings()
    client = await Client.connect(settings.temporal_host, namespace=settings.temporal_namespace)
    worker = Worker(
        client,
        task_queue=settings.temporal_task_queue,
        workflows=[CopyQNAPToTrueNAS],
        activities=[validate_paths, ensure_truenas_dest, run_copy_batch, verify_copy],
    )
    print(f"Temporal worker listening on queue={settings.temporal_task_queue}")
    await worker.run()


def run() -> None:
    asyncio.run(main())


if __name__ == "__main__":
    run()
