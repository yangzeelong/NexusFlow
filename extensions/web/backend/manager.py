"""Pipeline lifecycle manager and JSON graph validator for the Web backend."""

from __future__ import annotations

import json
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import nexusflow as nf

VALID_QUEUE_POLICIES = {"block", "drop", "dropOldest"}


def validate_graph_document(doc: Dict[str, Any]) -> Tuple[bool, Optional[Dict[str, Any]]]:
    """Validate a Web JSON graph document before sending it to C++ Core."""
    if not isinstance(doc, dict) or not isinstance(doc.get("graph"), dict):
        return False, {"code": "INVALID_GRAPH", "message": "Missing top-level 'graph' object."}

    g = doc["graph"]
    name = g.get("name")
    if not isinstance(name, str) or not name.strip():
        return False, {"code": "INVALID_GRAPH", "message": "'graph.name' must be a non-empty string."}

    cap = g.get("messageQueueCapacity")
    if not isinstance(cap, int) or isinstance(cap, bool) or cap <= 0:
        return False, {
            "code": "INVALID_GRAPH",
            "message": "'graph.messageQueueCapacity' must be a positive integer.",
        }

    policy = g.get("queueFullPolicy", "block")
    if policy not in VALID_QUEUE_POLICIES:
        return False, {
            "code": "INVALID_GRAPH",
            "message": f"'graph.queueFullPolicy' must be one of {sorted(VALID_QUEUE_POLICIES)}.",
        }

    modules = g.get("modules")
    if not isinstance(modules, list) or len(modules) == 0:
        return False, {"code": "INVALID_GRAPH", "message": "'graph.modules' must be a non-empty list."}

    registered = set(nf.list_registered_modules())
    seen_names = set()
    for mod in modules:
        if not isinstance(mod, dict):
            return False, {"code": "INVALID_GRAPH", "message": "Each module entry must be an object."}
        m_name = mod.get("name")
        m_cls = mod.get("class")
        if not isinstance(m_name, str) or not m_name.strip():
            return False, {"code": "INVALID_GRAPH", "message": "Every module requires a non-empty 'name'."}
        if m_name in seen_names:
            return False, {
                "code": "DUPLICATE_NODE",
                "message": f"Duplicate module name '{m_name}'.",
                "nodeName": m_name,
            }
        seen_names.add(m_name)
        if not isinstance(m_cls, str) or m_cls not in registered:
            return False, {
                "code": "UNKNOWN_MODULE",
                "message": f"Unknown module class '{m_cls}' on node '{m_name}'.",
                "nodeName": m_name,
            }

    connections = g.get("connections")
    if not isinstance(connections, list) or len(connections) == 0:
        return False, {
            "code": "INVALID_GRAPH",
            "message": "'graph.connections' must contain at least one edge.",
        }

    adj: Dict[str, List[str]] = {n: [] for n in seen_names}
    degree: Dict[str, int] = {n: 0 for n in seen_names}
    for conn in connections:
        if not isinstance(conn, dict):
            return False, {"code": "INVALID_EDGE", "message": "Each connection must be an object."}
        src = conn.get("from")
        dst = conn.get("to")
        if src not in seen_names or dst not in seen_names:
            return False, {
                "code": "UNKNOWN_EDGE_ENDPOINT",
                "message": f"Connection '{src} -> {dst}' references an undefined module.",
            }
        if src == dst:
            return False, {
                "code": "CYCLE_DETECTED",
                "message": f"Self-loop detected on module '{src}'.",
                "nodeName": src,
            }
        adj[src].append(dst)
        degree[src] += 1
        degree[dst] += 1

    for n, deg in degree.items():
        if deg == 0:
            return False, {
                "code": "ISOLATED_NODE",
                "message": f"Module '{n}' has no connections.",
                "nodeName": n,
            }

    # Cycle detection (3-color DFS)
    color: Dict[str, int] = {n: 0 for n in seen_names}

    def has_cycle(u: str) -> bool:
        color[u] = 1
        for v in adj[u]:
            if color[v] == 1 or (color[v] == 0 and has_cycle(v)):
                return True
        color[u] = 2
        return False

    for n in seen_names:
        if color[n] == 0 and has_cycle(n):
            return False, {"code": "CYCLE_DETECTED", "message": "Graph contains a cycle (must be a DAG)."}

    return True, None


@dataclass
class ManagedPipeline:
    pipeline_id: str
    name: str
    graph_doc: Dict[str, Any]
    pipeline: nf.Pipeline
    state: str = "created"  # created | running | stopped | failed
    initialized: bool = False
    created_at_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    events: List[Dict[str, Any]] = field(default_factory=list)
    logs: List[Dict[str, Any]] = field(default_factory=list)
    _log_lock: threading.Lock = field(default_factory=threading.Lock)
    _log_seq: int = 0

    def add_event(self, level: str, message: str) -> None:
        self.events.append({"tsMs": int(time.time() * 1000), "level": level, "message": message})
        if len(self.events) > 200:
            self.events.pop(0)

    def append_cpp_log(self, record: Dict[str, Any]) -> None:
        level = record.get("level", "INFO")
        if level in ("TRACE", "DEBUG"):
            return
        with self._log_lock:
            self._log_seq += 1
            self.logs.append(
                {
                    "seq": self._log_seq,
                    "ts": record.get("timestamp", ""),
                    "level": level,
                    "message": record.get("message", ""),
                }
            )
            if len(self.logs) > 200:
                self.logs.pop(0)

    def recent_logs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._log_lock:
            return list(self.logs[-limit:])


class PipelineManager:
    """Thread-safe registry of live Pipeline instances managed by the Web backend."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pipelines: Dict[str, ManagedPipeline] = {}

    def create(self, graph_doc: Dict[str, Any]) -> ManagedPipeline:
        ok, err = validate_graph_document(graph_doc)
        if not ok:
            raise ValueError(err["message"] if err else "Invalid graph")

        json_text = json.dumps(graph_doc)
        name = graph_doc["graph"]["name"]
        pipe = nf.Pipeline.create_from_string(json_text, source_label=f"<web:{name}>")
        if graph_doc["graph"].get("enableMessageMetrics"):
            pipe.context.enable_message_metrics(True)

        pid = uuid.uuid4().hex[:10]
        managed = ManagedPipeline(pipeline_id=pid, name=name, graph_doc=graph_doc, pipeline=pipe)
        if pipe.context is not None:
            pipe.context.set_log_callback(managed.append_cpp_log)
        managed.add_event("INFO", f"Pipeline '{name}' created (id={pid}).")
        with self._lock:
            self._pipelines[pid] = managed
        return managed

    def list_all(self) -> List[Dict[str, Any]]:
        with self._lock:
            items = list(self._pipelines.values())
        return [
            {
                "pipelineId": m.pipeline_id,
                "name": m.name,
                "state": m.state,
                "createdAtMs": m.created_at_ms,
                "edgeCapacity": m.pipeline.edge_capacity,
            }
            for m in items
        ]

    def get(self, pipeline_id: str) -> Optional[ManagedPipeline]:
        with self._lock:
            return self._pipelines.get(pipeline_id)

    def start(self, pipeline_id: str) -> Dict[str, Any]:
        managed = self.get(pipeline_id)
        if managed is None:
            raise KeyError(pipeline_id)
        if not managed.initialized:
            code = managed.pipeline.init()
            if code != nf.ErrorCode.SUCCESS:
                managed.state = "failed"
                managed.add_event("ERROR", f"Init failed: {code}")
                raise RuntimeError(f"Pipeline.init() failed: {code}")
            managed.initialized = True
        code = managed.pipeline.start()
        if code != nf.ErrorCode.SUCCESS:
            managed.state = "failed"
            managed.add_event("ERROR", f"Start failed: {code}")
            raise RuntimeError(f"Pipeline.start() failed: {code}")
        managed.state = "running"
        managed.add_event("INFO", "Pipeline started.")
        return {"pipelineId": pipeline_id, "state": managed.state}

    def stop(self, pipeline_id: str) -> Dict[str, Any]:
        managed = self.get(pipeline_id)
        if managed is None:
            raise KeyError(pipeline_id)
        code = managed.pipeline.stop()
        managed.state = "stopped" if code == nf.ErrorCode.SUCCESS else "failed"
        snap = managed.pipeline.get_snapshot().to_dict()
        managed.add_event("INFO", f"Pipeline stopped in {snap['stopPipelineMs']} ms (result={snap['code']}).")
        return {"pipelineId": pipeline_id, "state": managed.state, "snapshot": snap}

    def push(self, pipeline_id: str, source_name: str, payload: Any) -> Dict[str, Any]:
        managed = self.get(pipeline_id)
        if managed is None:
            raise KeyError(pipeline_id)
        res = managed.pipeline.push(source_name, nf.Message(payload, source="web_push"))
        managed.add_event("INFO", f"Pushed to '{source_name}' -> {res.name}")
        return {"pipelineId": pipeline_id, "sourceName": source_name, "result": res.name}

    def snapshot(self, pipeline_id: str) -> Dict[str, Any]:
        managed = self.get(pipeline_id)
        if managed is None:
            raise KeyError(pipeline_id)
        snap = managed.pipeline.get_snapshot().to_dict()
        ctx = managed.pipeline.context
        metrics = ctx.metrics.to_dict() if ctx is not None else {"counters": {}, "summaries": {}}
        if managed.state == "running" and snap["code"] != "SUCCESS":
            managed.add_event("ERROR", f"Run error: {snap['msg']}")
        return {
            "type": "snapshot",
            "tsMs": int(time.time() * 1000),
            "pipelineId": pipeline_id,
            "state": managed.state,
            "snapshot": snap,
            "metrics": metrics,
            "logs": managed.recent_logs(50),
            "events": list(managed.events[-20:]),
        }

    def delete(self, pipeline_id: str) -> None:
        with self._lock:
            managed = self._pipelines.pop(pipeline_id, None)
        if managed is None:
            raise KeyError(pipeline_id)
        managed.pipeline.stop()
        if managed.pipeline.context is not None:
            managed.pipeline.context.set_log_callback(None)
        managed.pipeline.deinit()

    def shutdown_all(self) -> None:
        with self._lock:
            items = list(self._pipelines.values())
            self._pipelines.clear()
        for managed in items:
            try:
                managed.pipeline.stop()
                managed.pipeline.deinit()
            except Exception:
                pass
