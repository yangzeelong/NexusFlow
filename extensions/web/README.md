# NexusFlow Web Editor & Backend (`extensions/web`)

Lightweight FastAPI + WebSocket backend and zero-build interactive DAG Web Editor
powered by NexusFlow's Python SDK (`extensions/python`).

## Quick Start (Windows PowerShell)

1. Build the Python SDK extension first (see `extensions/python/README.md`).
2. Install web dependencies:
   ```powershell
   python -m pip install -r extensions/web/requirements.txt
   ```
3. Start the server:
   ```powershell
   $env:PYTHONPATH = "build/extensions/python/python;extensions/web"
   python -m uvicorn backend.app:app --host 127.0.0.1 --port 8080
   ```
4. Open `http://127.0.0.1:8080` in your browser.

## Features & Security Defaults

- **Canvas**: Drag nodes, connect ports, mouse-wheel zoom & background-drag pan (`Reset View` button), live per-node `msg/s` rate and edge `size/capacity` watermarks.
- **Telemetry**: Bottom drawer switches between live **Events & C++ Logs** and **Metrics** (counters + `avg`/`p95`/`p99` sample summaries).
- **CORS**: Restricted by default to `http(s)://localhost:*` and `http(s)://127.0.0.1:*`. Override with `NEXUSFLOW_WEB_CORS_ORIGINS="http://host1:3000,http://host2:3000"`.
- **Push Size Limit**: `POST /api/pipelines/{id}/push` rejects payloads larger than `1 MiB` (`413 Payload Too Large`). Override with `NEXUSFLOW_WEB_MAX_PUSH_BYTES`.

## Run Backend Tests

```powershell
$env:PYTHONPATH = "build/extensions/python/python;extensions/web"
pytest extensions/web/tests -v
```
