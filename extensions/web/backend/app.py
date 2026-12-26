"""FastAPI + WebSocket backend for NexusFlow Web Editor (M3 MVP)."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import os
from pathlib import Path
from typing import Any, Dict, List

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ValidationError

import nexusflow as nf

from .builtin_modules import register_builtin_modules
from .manager import PipelineManager, validate_graph_document

FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"

manager = PipelineManager()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(register_builtin_modules)
    yield
    await asyncio.to_thread(manager.shutdown_all)


DEFAULT_CORS_ORIGIN_REGEX = r"^https?://(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$"
DEFAULT_MAX_PUSH_BYTES = 1024 * 1024  # 1 MiB


def _configured_cors_origins() -> List[str]:
    raw = os.environ.get("NEXUSFLOW_WEB_CORS_ORIGINS", "").strip()
    if not raw:
        return []
    return [o.strip().rstrip("/") for o in raw.split(",") if o.strip()]


def _get_max_push_bytes() -> int:
    raw = os.environ.get("NEXUSFLOW_WEB_MAX_PUSH_BYTES", "")
    if not raw:
        return DEFAULT_MAX_PUSH_BYTES
    try:
        parsed = int(raw)
        if parsed <= 0:
            return DEFAULT_MAX_PUSH_BYTES
        return max(1024, parsed)
    except ValueError:
        return DEFAULT_MAX_PUSH_BYTES


app = FastAPI(title="NexusFlow Web Backend", version=nf.__version__, lifespan=lifespan)

_cors_origins = _configured_cors_origins()
if _cors_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_cors_origins,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
        allow_headers=["*"],
    )
else:
    app.add_middleware(
        CORSMiddleware,
        allow_origin_regex=DEFAULT_CORS_ORIGIN_REGEX,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
        allow_headers=["*"],
    )


class PushRequest(BaseModel):
    sourceName: str
    payload: Any = 1.0


@app.get("/api/health")
def health() -> Dict[str, Any]:
    return {"status": "ok", "version": nf.__version__}


@app.get("/api/modules")
def list_modules() -> Dict[str, Any]:
    register_builtin_modules()
    return {"modules": nf.list_modules_schema()}


@app.post("/api/pipelines/validate")
def validate_pipeline(doc: Dict[str, Any]) -> Dict[str, Any]:
    register_builtin_modules()
    ok, err = validate_graph_document(doc)
    return {"valid": ok, "error": err}


@app.post("/api/pipelines")
def create_pipeline(doc: Dict[str, Any]) -> Dict[str, Any]:
    register_builtin_modules()
    ok, err = validate_graph_document(doc)
    if not ok:
        raise HTTPException(status_code=400, detail={"error": err})
    try:
        managed = manager.create(doc)
    except Exception as exc:
        raise HTTPException(status_code=400, detail={"error": {"code": "CREATE_FAILED", "message": str(exc)}})
    return {
        "pipelineId": managed.pipeline_id,
        "name": managed.name,
        "state": managed.state,
        "edgeCapacity": managed.pipeline.edge_capacity,
    }


@app.get("/api/pipelines")
def list_pipelines() -> Dict[str, Any]:
    return {"pipelines": manager.list_all()}


@app.post("/api/pipelines/{pipeline_id}/start")
def start_pipeline(pipeline_id: str) -> Dict[str, Any]:
    try:
        return manager.start(pipeline_id)
    except KeyError:
        raise HTTPException(status_code=404, detail={"error": {"code": "NOT_FOUND", "message": "Pipeline not found"}})
    except Exception as exc:
        raise HTTPException(status_code=400, detail={"error": {"code": "START_FAILED", "message": str(exc)}})


@app.post("/api/pipelines/{pipeline_id}/stop")
def stop_pipeline(pipeline_id: str) -> Dict[str, Any]:
    try:
        return manager.stop(pipeline_id)
    except KeyError:
        raise HTTPException(status_code=404, detail={"error": {"code": "NOT_FOUND", "message": "Pipeline not found"}})


@app.post("/api/pipelines/{pipeline_id}/push")
async def push_message(pipeline_id: str, request: Request) -> Dict[str, Any]:
    max_bytes = _get_max_push_bytes()
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > max_bytes:
                raise HTTPException(
                    status_code=413,
                    detail={"error": {"code": "PAYLOAD_TOO_LARGE", "message": f"Push body exceeds {max_bytes} bytes."}},
                )
        except ValueError:
            pass

    chunks: List[bytes] = []
    total_bytes = 0
    async for chunk in request.stream():
        total_bytes += len(chunk)
        if total_bytes > max_bytes:
            raise HTTPException(
                status_code=413,
                detail={"error": {"code": "PAYLOAD_TOO_LARGE", "message": f"Push body exceeds {max_bytes} bytes."}},
            )
        chunks.append(chunk)

    raw_body = b"".join(chunks)
    try:
        req = PushRequest.model_validate_json(raw_body)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=exc.errors(include_input=False))

    try:
        return await asyncio.to_thread(manager.push, pipeline_id, req.sourceName, req.payload)
    except KeyError:
        raise HTTPException(status_code=404, detail={"error": {"code": "NOT_FOUND", "message": "Pipeline not found"}})


@app.get("/api/pipelines/{pipeline_id}/snapshot")
def get_snapshot(pipeline_id: str) -> Dict[str, Any]:
    try:
        return manager.snapshot(pipeline_id)
    except KeyError:
        raise HTTPException(status_code=404, detail={"error": {"code": "NOT_FOUND", "message": "Pipeline not found"}})


@app.delete("/api/pipelines/{pipeline_id}")
def delete_pipeline(pipeline_id: str) -> Dict[str, Any]:
    try:
        manager.delete(pipeline_id)
        return {"deleted": True, "pipelineId": pipeline_id}
    except KeyError:
        raise HTTPException(status_code=404, detail={"error": {"code": "NOT_FOUND", "message": "Pipeline not found"}})


@app.websocket("/api/pipelines/{pipeline_id}/telemetry")
async def telemetry_ws(websocket: WebSocket, pipeline_id: str, intervalMs: int = Query(default=500, ge=200, le=5000)):
    await websocket.accept()
    if await asyncio.to_thread(manager.get, pipeline_id) is None:
        await websocket.send_json({"type": "error", "message": "Pipeline not found"})
        await websocket.close(code=1008)
        return
    try:
        while True:
            try:
                payload = await asyncio.to_thread(manager.snapshot, pipeline_id)
            except KeyError:
                await websocket.send_json({"type": "closed", "message": "Pipeline deleted"})
                break
            await websocket.send_json(payload)
            await asyncio.sleep(intervalMs / 1000.0)
    except WebSocketDisconnect:
        pass


if FRONTEND_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(FRONTEND_DIR)), name="static")

    @app.get("/")
    def index():
        return FileResponse(str(FRONTEND_DIR / "index.html"))
