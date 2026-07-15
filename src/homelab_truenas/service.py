from __future__ import annotations

from homelab_truenas.mcp_server import mcp
from homelab_truenas.runtime.observability import setup_observability
from homelab_truenas.runtime.settings import get_settings


def main() -> None:
    settings = get_settings()
    setup_observability("homelab-truenas")
    print(
        f"homelab-truenas MCP server listening on "
        f"http://{settings.agent_service_host}:{settings.agent_service_port}{settings.mcp_path}"
    )
    mcp.run(transport="streamable-http")


if __name__ == "__main__":
    main()
