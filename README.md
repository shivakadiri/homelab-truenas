# homelab-truenas

Standalone TrueNAS homelab agent, exposed as an **MCP server** over streamable HTTP.
No dependency on the `homelab-core` monorepo package — everything the agent needs
(settings, secrets, memory, event bus, LLM router, observability) is vendored under
`src/homelab_truenas/runtime/`.

## Run

```bash
uv sync --extra dev
uv run homelab-agent-truenas
# MCP endpoint: http://127.0.0.1:8083/mcp
```

Orchestrators / MCP clients should connect with the **streamable HTTP** transport at:

```
http://127.0.0.1:8083/mcp
```

Override host/port via `.env` (`AGENT_SERVICE_HOST`, `AGENT_SERVICE_PORT`) or by editing
`Settings.agent_service_host` / `agent_service_port` in
`src/homelab_truenas/runtime/settings.py`.

## MCP tools

| Tool | Description |
| --- | --- |
| `run(message, context?)` | Send a natural-language message; returns an `AgentResult`-shaped dict (`agent`, `message`, `data`, `framework`, ...). |
| `chat(message, context?)` | Alias for `run`. |
| `health()` | Agent health — pool names + `dry_run` flag. |
| `list_pools()` | List TrueNAS storage pools. |
| `list_datasets()` | List TrueNAS datasets. |
| `start_copy(source_path, dest_path?)` | Start (or dry-run) a QNAP → TrueNAS copy via Temporal; returns `{"workflow_id": ...}`. Falls back to a synthesized local dry-run id if Temporal is unreachable or `temporalio` isn't installed. |

## Temporal workflow (optional)

The `CopyQNAPToTrueNAS` workflow + activities are vendored under
`src/homelab_truenas/workflows/copy_qnap_truenas.py` (copied from the homelab monorepo's
`homelab_workflows` package, self-contained — no `homelab_core` imports).

- Install the optional extra to run a worker: `uv sync --extra temporal`
- Start a worker: `uv run python -m homelab_truenas.workflows.worker`
- `TrueNASAgent.start_copy()` tries to start the real workflow via
  `homelab_truenas.workflows.temporal_client.TemporalHelper`, and transparently falls back
  to a **dry-run workflow id** (persisted in local SQLite memory) whenever Temporal is
  unavailable — so `start_copy` always succeeds, even with no Temporal server running.

## Secrets

Same pattern as `homelab-unifi`: secrets never come from `.env`/env vars in production.

- `HOMELAB_SECRETS_BACKEND=memory` (default, used in tests) → in-memory `FakeSecretStore`,
  never touches Keychain/Passwords.
- `HOMELAB_SECRETS_BACKEND=passwords` → `keyring` (cross-platform Passwords/Credential Manager).
- `HOMELAB_SECRETS_BACKEND=macos-keychain` → macOS `security` CLI.

Unit tests force `HOMELAB_SECRETS_BACKEND=memory` via an autouse fixture in
`tests/conftest.py`, plus a `subprocess.run` guard that raises if any test tries to shell
out to `security`/`pass`.

## Config

`dry_run: bool = True` by default — all TrueNAS API calls and the copy workflow return
synthetic data/ids without touching a real TrueNAS box or Temporal server. Set
`TRUENAS_URL` / `TRUENAS_API_KEY` (via secrets store) and `DRY_RUN=false` for real calls.

## Dev / tests

```bash
uv sync --extra dev
HOMELAB_SECRETS_BACKEND=memory uv run pytest -q
```
