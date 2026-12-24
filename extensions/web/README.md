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

## Run Backend Tests

```powershell
$env:PYTHONPATH = "build/extensions/python/python;extensions/web"
pytest extensions/web/tests -v
```
