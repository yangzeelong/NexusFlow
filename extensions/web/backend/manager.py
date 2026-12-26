"""Pipeline lifecycle manager and JSON graph validator for the Web backend."""

from __future__ import annotations

import json
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional, Tuple

import nexusflow as nf

VALID_QUEUE_POLICIES = {"block", "drop", "dropOldest"}
MAX_EDGE_QUEUE_CAPACITY = 1_000_000


def validate_graph_document(doc: Dict[str, Any]) -> Tuple[bool, Optional[Dict[str, Any]]]:
    """Validate a Web JSON graph document before sending it to C++ Core."""
    if not isinstance(doc, dict) or not isinstance(doc.get("graph"), dict):
        return False, {"code": "INVALID_GRAPH", "message": "Missing top-level 'graph' object."}

    g = doc["graph"]
    name = g.get("name")
    if not isinstance(name, str) or not name.strip():
        return False, {"code": "INVALID_GRAPH", "message": "'graph.name' must be a non-empty string."}

    cap = g.get("messageQueueCapacity")
    if not isinstance(cap, int) or isinstance(cap, bool) or cap <= 0 or cap > MAX_EDGE_QUEUE_CAPACITY:
        return False, {
            "code": "INVALID_GRAPH",
            "message": f"'graph.messageQueueCapacity' must be an integer in [1, {MAX_EDGE_QUEUE_CAPACITY}].",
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
        cfg = mod.get("config")
        if cfg is not None and not isinstance(cfg, dict):
            return False, {
                "code": "INVALID_CONFIG",
                "message": f"Module '{m_name}' config must be an object.",
                "nodeName": m_name,
            }

    connections = g.get("connections")
    if not isinstance(connections, list) or len(connections) == 0:
        return False, {
            "code": "INVALID_GRAPH",
            "message": "'graph.connections' must contain at least one edge.",
        }

    adj: Dict[str, List[str]] = {n: [] for n in seen_names}
    in_deg: Dict[str, int] = {n: 0 for n in seen_names}
    degree: Dict[str, int] = {n: 0 for n in seen_names}
    seen_edges = set()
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
        edge_key = (src, dst)
        if edge_key in seen_edges:
            return False, {
                "code": "DUPLICATE_EDGE",
                "message": f"Duplicate connection '{src} -> {dst}'.",
            }
        seen_edges.add(edge_key)
        adj[src].append(dst)
        in_deg[dst] += 1
        degree[src] += 1
        degree[dst] += 1

    for n, deg in degree.items():
        if deg == 0:
            return False, {
                "code": "ISOLATED_NODE",
                "message": f"Module '{n}' has no connections.",
                "nodeName": n,
            }

    # Iterative cycle detection (Kahn's algorithm) avoids recursion depth limits.
    queue: Deque[str] = deque(n for n, d in in_deg.items() if d == 0)
    visited = 0
    while queue:
        u = queue.popleft()
        visited += 1
        for v in adj[u]:
            in_deg[v] -= 1
            if in_deg[v] == 0:
                queue.append(v)

    if visited != len(seen_names):
        return False, {"code": "CYCLE_DETECTED", "message": "Graph contains a cycle (must be a DAG)."}

    # Authoritative C++ validation: ensures Python HTTP guardrails and C++
    # YAML/JSON loader + module Configure() rules never drift apart.
    if hasattr(nf.Pipeline, "validate_config_string"):
        ok_cpp, cpp_err = nf.Pipeline.validate_config_string(
            json.dumps(doc), source_label=f"<web:{name}>"
        )
        if not ok_cpp:
            return False, {
                "code": "CPP_VALIDATION_FAILED",
                "message": cpp_err or "C++ graph validation failed.",
            }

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
    events: Deque[Dict[str, Any]] = field(default_factory=lambda: deque(maxlen=200))
    logs: Deque[Dict[str, Any]] = field(default_factory=lambda: deque(maxlen=200))
    lock: threading.Lock = field(default_factory=threading.Lock)
    _state_lock: threading.Lock = field(default_factory=threading.Lock)
    _log_lock: threading.Lock = field(default_factory=threading.Lock)
    _log_seq: int = 0
    _last_recorded_error: str = ""

    def add_event(self, level: str, message: str) -> None:
        with self._state_lock:
            self.events.append({"tsMs": int(time.time() * 1000), "level": level, "message": message})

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

    def recent_logs(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._log_lock:
            items = list(self.logs)
        return items[-limit:]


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
        if graph_doc["graph"].get("enableMessageMetrics") and pipe.context is not None:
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
        result = []
        for m in items:
            with m._state_lock:
                state = m.state
            result.append(
                {
                    "pipelineId": m.pipeline_id,
                    "name": m.name,
                    "state": state,
                    "createdAtMs": m.created_at_ms,
                    "edgeCapacity": m.pipeline.edge_capacity,
                }
            )
        return result

    def get(self, pipeline_id: str) -> Optional[ManagedPipeline]:
        with self._lock:
            return self._pipelines.get(pipeline_id)

    def start(self, pipeline_id: str) -> Dict[str, Any]:
        managed = self.get(pipeline_id)
        if managed is None:
            raise KeyError(pipeline_id)
        with managed.lock:
            if not managed.initialized:
                code = managed.pipeline.init()
                if code != nf.ErrorCode.SUCCESS:
                    with managed._state_lock:
                        managed.state = "failed"
                        managed.events.append(
                            {"tsMs": int(time.time() * 1000), "level": "ERROR", "message": f"Init failed: {code}"}
                        )
                    raise RuntimeError(f"Pipeline.init() failed: {code}")
                managed.initialized = True
            code = managed.pipeline.start()
            if code != nf.ErrorCode.SUCCESS:
                with managed._state_lock:
                    managed.state = "failed"
                    managed.events.append(
                        {"tsMs": int(time.time() * 1000), "level": "ERROR", "message": f"Start failed: {code}"}
                    )
                raise RuntimeError(f"Pipeline.start() failed: {code}")
            with managed._state_lock:
                managed.state = "running"
                managed._last_recorded_error = ""
                managed.events.append(
                    {"tsMs": int(time.time() * 1000), "level": "INFO", "message": "Pipeline started."}
                )
            return {"pipelineId": pipeline_id, "state": "running"}

    def stop(self, pipeline_id: str) -> Dict[str, Any]:
        managed = self.get(pipeline_id)
        if managed is None:
            raise KeyError(pipeline_id)
        with managed.lock:
            code = managed.pipeline.stop()
            new_state = "stopped" if code == nf.ErrorCode.SUCCESS else "failed"
            snap = managed.pipeline.get_snapshot().to_dict()
            with managed._state_lock:
                managed.state = new_state
                managed.events.append(
                    {
                        "tsMs": int(time.time() * 1000),
                        "level": "INFO",
                        "message": f"Pipeline stopped in {snap['stopPipelineMs']} ms (result={snap['code']}).",
                    }
                )
            return {"pipelineId": pipeline_id, "state": new_state, "snapshot": snap}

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
        # Pipeline.get_snapshot() and Metrics.to_dict() are thread-safe in C++
        # (wait-free snapshot view + atomic counters), so snapshot() only holds
        # the short _state_lock and never blocks behind slow start()/stop() calls.
        snap = managed.pipeline.get_snapshot().to_dict()
        ctx = managed.pipeline.context
        metrics = ctx.metrics.to_dict() if ctx is not None else {"counters": {}, "summaries": {}}
        with managed._state_lock:
            state = managed.state
            if state == "running" and snap["code"] != "SUCCESS":
                err_msg = snap.get("msg") or snap["code"]
                if err_msg != managed._last_recorded_error:
                    managed._last_recorded_error = err_msg
                    managed.events.append(
                        {"tsMs": int(time.time() * 1000), "level": "ERROR", "message": f"Run error: {err_msg}"}
                    )
            events = list(managed.events)[-20:]
        return {
            "type": "snapshot",
            "tsMs": int(time.time() * 1000),
            "pipelineId": pipeline_id,
            "state": state,
            "snapshot": snap,
            "metrics": metrics,
            "logs": managed.recent_logs(50),
            "events": events,
        }

    def delete(self, pipeline_id: str) -> None:
        with self._lock:
            managed = self._pipelines.pop(pipeline_id, None)
        if managed is None:
            raise KeyError(pipeline_id)
        with managed.lock:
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
                with managed.lock:
                    managed.pipeline.stop()
                    if managed.pipeline.context is not None:
                        managed.pipeline.context.set_log_callback(None)
                    managed.pipeline.deinit()
            except Exception:
                pass
