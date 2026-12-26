from fastapi.testclient import TestClient

from backend.app import app


DEMO_GRAPH = {
    "schemaVersion": "1.0",
    "graph": {
        "name": "web_test_demo",
        "messageQueueCapacity": 8,
        "queueFullPolicy": "block",
        "modules": [
            {"name": "src", "class": "PassiveSource", "config": {}, "ui": {"x": 10, "y": 20}},
            {"name": "scale", "class": "ScaleNode", "config": {"factor": 3.0}, "ui": {"x": 200, "y": 20}},
            {"name": "sink", "class": "SinkNode", "config": {"maxHistory": 10}, "ui": {"x": 400, "y": 20}},
        ],
        "connections": [
            {"from": "src", "to": "scale"},
            {"from": "scale", "to": "sink"},
        ],
    },
}


def test_modules_schema_and_validation():
    with TestClient(app) as client:
        res = client.get("/api/modules")
        assert res.status_code == 200
        types = {m["type"] for m in res.json()["modules"]}
        assert {"PassiveSource", "ScaleNode", "OffsetNode", "FaultInjectorNode", "SinkNode"}.issubset(types)

        val = client.post("/api/pipelines/validate", json=DEMO_GRAPH)
        assert val.status_code == 200
        assert val.json()["valid"] is True

        # Reject cyclic graph
        bad = {
            "graph": {
                "name": "cyclic",
                "messageQueueCapacity": 4,
                "modules": [
                    {"name": "a", "class": "ScaleNode", "config": {}},
                    {"name": "b", "class": "OffsetNode", "config": {}},
                ],
                "connections": [
                    {"from": "a", "to": "b"},
                    {"from": "b", "to": "a"},
                ],
            }
        }
        res_bad = client.post("/api/pipelines/validate", json=bad)
        assert res_bad.status_code == 200
        assert res_bad.json()["valid"] is False
        assert res_bad.json()["error"]["code"] == "CYCLE_DETECTED"

        # Reject duplicate edge
        dup_edge = {
            "graph": {
                "name": "dup",
                "messageQueueCapacity": 4,
                "modules": [
                    {"name": "a", "class": "PassiveSource", "config": {}},
                    {"name": "b", "class": "SinkNode", "config": {}},
                ],
                "connections": [
                    {"from": "a", "to": "b"},
                    {"from": "a", "to": "b"},
                ],
            }
        }
        res_dup = client.post("/api/pipelines/validate", json=dup_edge)
        assert res_dup.status_code == 200
        assert res_dup.json()["valid"] is False
        assert res_dup.json()["error"]["code"] == "DUPLICATE_EDGE"

        # Unknown pipeline returns 404
        assert client.get("/api/pipelines/nonexistent/snapshot").status_code == 404
        assert client.delete("/api/pipelines/nonexistent").status_code == 404


def test_pipeline_lifecycle_push_and_websocket_telemetry():
    with TestClient(app) as client:
        created = client.post("/api/pipelines", json=DEMO_GRAPH)
        assert created.status_code == 200
        pid = created.json()["pipelineId"]

        started = client.post(f"/api/pipelines/{pid}/start")
        assert started.status_code == 200
        assert started.json()["state"] == "running"

        pushed = client.post(f"/api/pipelines/{pid}/push", json={"sourceName": "src", "payload": [1, 2, 3]})
        assert pushed.status_code == 200
        assert pushed.json()["result"] == "OK"

        with client.websocket_connect(f"/api/pipelines/{pid}/telemetry?intervalMs=200") as ws:
            msg = None
            for _ in range(15):
                frame = ws.receive_json()
                if frame["metrics"]["counters"].get("sink.received", 0) >= 1:
                    msg = frame
                    break
            assert msg is not None
            assert msg["type"] == "snapshot"
            assert msg["pipelineId"] == pid
            assert msg["snapshot"]["code"] == "SUCCESS"
            assert msg["metrics"]["counters"]["scale.processed"] >= 1
            assert "scale.process_ms" in msg["metrics"]["summaries"]
            assert "logs" in msg
            assert len(msg["snapshot"]["modules"]) == 3
            assert len(msg["snapshot"]["edges"]) == 2

        stopped = client.post(f"/api/pipelines/{pid}/stop")
        assert stopped.status_code == 200
        assert stopped.json()["state"] == "stopped"

        deleted = client.delete(f"/api/pipelines/{pid}")
        assert deleted.status_code == 200


def test_fault_injector_reports_error_in_snapshot():
    fault_graph = {
        "graph": {
            "name": "fault_demo",
            "messageQueueCapacity": 4,
            "modules": [
                {"name": "src", "class": "PassiveSource", "config": {}},
                {
                    "name": "fault",
                    "class": "FaultInjectorNode",
                    "config": {"failOnEveryN": 1, "errorMessage": "web boom"},
                },
            ],
            "connections": [{"from": "src", "to": "fault"}],
        }
    }
    with TestClient(app) as client:
        pid = client.post("/api/pipelines", json=fault_graph).json()["pipelineId"]
        assert client.post(f"/api/pipelines/{pid}/start").status_code == 200
        assert client.post(f"/api/pipelines/{pid}/push", json={"sourceName": "src", "payload": 42}).status_code == 200

        with client.websocket_connect(f"/api/pipelines/{pid}/telemetry?intervalMs=200") as ws:
            snap = None
            for _ in range(15):
                msg = ws.receive_json()
                if msg["snapshot"]["code"] != "SUCCESS":
                    snap = msg["snapshot"]
                    break
            assert snap is not None
            assert snap["code"] == "FAILURE"
            assert "fault" in snap["msg"]

        assert client.delete(f"/api/pipelines/{pid}").status_code == 200


def test_cors_default_allows_localhost_and_blocks_external_origin():
    with TestClient(app) as client:
        for origin in ("http://localhost:3000", "http://127.0.0.1:8080"):
            ok_res = client.options(
                "/api/health",
                headers={"Origin": origin, "Access-Control-Request-Method": "GET"},
            )
            assert ok_res.headers.get("access-control-allow-origin") == origin

        for blocked in ("https://evil.example.com", "http://localhost.evil.com"):
            blocked_res = client.options(
                "/api/health",
                headers={"Origin": blocked, "Access-Control-Request-Method": "GET"},
            )
            assert blocked_res.headers.get("access-control-allow-origin") is None


def test_push_payload_size_limit_returns_413(monkeypatch):
    monkeypatch.setenv("NEXUSFLOW_WEB_MAX_PUSH_BYTES", "1024")
    with TestClient(app) as client:
        pid = client.post("/api/pipelines", json=DEMO_GRAPH).json()["pipelineId"]
        try:
            assert client.post(f"/api/pipelines/{pid}/start").status_code == 200
            oversized = "x" * 2048
            res = client.post(f"/api/pipelines/{pid}/push", json={"sourceName": "src", "payload": oversized})
            assert res.status_code == 413
            assert res.json()["detail"]["error"]["code"] == "PAYLOAD_TOO_LARGE"

            # Oversized non-JSON body must still return 413 before JSON parsing (not 422).
            raw_res = client.post(
                f"/api/pipelines/{pid}/push",
                content=b"not-json-" + b"y" * 2048,
                headers={"Content-Type": "application/json"},
            )
            assert raw_res.status_code == 413
            assert raw_res.json()["detail"]["error"]["code"] == "PAYLOAD_TOO_LARGE"

            # Chunked streaming body without Content-Length must also return 413.
            def _chunked_oversized():
                for _ in range(4):
                    yield b"z" * 400

            chunked_res = client.post(
                f"/api/pipelines/{pid}/push",
                content=_chunked_oversized(),
                headers={"Content-Type": "application/json"},
            )
            assert chunked_res.status_code == 413
            assert chunked_res.json()["detail"]["error"]["code"] == "PAYLOAD_TOO_LARGE"

            # Malformed JSON and invalid UTF-8 under the size limit must return 422 (not 500).
            for bad_body in (b"{invalid", b"", b"\xff\xfe"):
                bad_res = client.post(
                    f"/api/pipelines/{pid}/push",
                    content=bad_body,
                    headers={"Content-Type": "application/json"},
                )
                assert bad_res.status_code == 422

            # Non-positive env value falls back to default (1 MiB), accepting small push.
            monkeypatch.setenv("NEXUSFLOW_WEB_MAX_PUSH_BYTES", "-5")
            ok_res = client.post(f"/api/pipelines/{pid}/push", json={"sourceName": "src", "payload": 1})
            assert ok_res.status_code == 200
            assert ok_res.json()["result"] == "OK"
        finally:
            client.delete(f"/api/pipelines/{pid}")


def test_frontend_index_and_static_assets_served():
    with TestClient(app) as client:
        idx = client.get("/")
        assert idx.status_code == 200
        assert "NexusFlow Web Editor" in idx.text
        js = client.get("/static/app.js")
        assert js.status_code == 200
        assert "renderMetrics" in js.text


def test_cpp_authoritative_validation_catches_configure_failure():
    import nexusflow as nf

    @nf.module(name="WebTestRefusingCfgModule", category="source")
    class _RefusingCfgSource(nf.Module):
        def is_passive_source(self) -> bool:
            return True

        def configure(self, cfg):
            return nf.ErrorCode.FAILURE

        def process(self, msg):
            pass

    try:
        # Auto-inferred isPassiveSource without passing is_passive_source=True.
        schemas = {m["type"]: m for m in nf.list_modules_schema()}
        assert schemas["WebTestRefusingCfgModule"]["isPassiveSource"] is True

        doc = {
            "graph": {
                "name": "cpp-val-check",
                "messageQueueCapacity": 8,
                "modules": [
                    {"name": "src", "class": "WebTestRefusingCfgModule"},
                    {"name": "sink", "class": "SinkNode"},
                ],
                "connections": [{"from": "src", "to": "sink"}],
            }
        }
        with TestClient(app) as client:
            res = client.post("/api/pipelines/validate", json=doc)
            assert res.status_code == 200
            body = res.json()
            assert body["valid"] is False
            assert body["error"]["code"] == "CPP_VALIDATION_FAILED"
    finally:
        nf.unregister_module("WebTestRefusingCfgModule")


def test_cpp_module_schema_registry_exposed_via_api_modules():
    import nexusflow as nf
    from nexusflow import _nexusflow as _nf

    _nf._register_cpp_module_schema_for_test(
        "CppGpuMockStage", "gpu", "Mock C++ GPU stage from ModuleSchemaRegistry", False
    )
    try:
        with TestClient(app) as client:
            res = client.get("/api/modules")
            assert res.status_code == 200
            by_type = {m["type"]: m for m in res.json()["modules"]}
            assert "CppGpuMockStage" in by_type
            assert by_type["CppGpuMockStage"]["category"] == "gpu"
            assert "ModuleSchemaRegistry" in by_type["CppGpuMockStage"]["description"]
    finally:
        _nf._unregister_cpp_module_schema_for_test("CppGpuMockStage")


def test_snapshot_does_not_block_behind_lifecycle_lock():
    from backend.app import manager

    doc = {
        "graph": {
            "name": "nonblocking-snap",
            "messageQueueCapacity": 8,
            "modules": [
                {"name": "src", "class": "PassiveSource"},
                {"name": "sink", "class": "SinkNode"},
            ],
            "connections": [{"from": "src", "to": "sink"}],
        }
    }
    with TestClient(app) as client:
        created = client.post("/api/pipelines", json=doc)
        assert created.status_code == 200
        pid = created.json()["pipelineId"]
        try:
            managed = manager.get(pid)
            assert managed is not None
            # Holding managed.lock (lifecycle lock) must not block snapshot().
            with managed.lock:
                snap = manager.snapshot(pid)
                assert snap["pipelineId"] == pid
                assert snap["type"] == "snapshot"
        finally:
            client.delete(f"/api/pipelines/{pid}")


def test_infer_is_passive_source_strict_const_bool_and_warns_on_branch():
    import warnings
    import nexusflow as nf
    from nexusflow.decorators import _infer_is_passive_source

    class _PassiveNotFalse(nf.Module):
        def is_passive_source(self):
            return not False

    class _ActiveExplicitFalse(nf.Module):
        def is_passive_source(self):
            return False

    class _DynamicBranch(nf.Module):
        def is_passive_source(self):
            if True:
                return True
            return False

    assert _infer_is_passive_source(_PassiveNotFalse) is True
    assert _infer_is_passive_source(_ActiveExplicitFalse) is False
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert _infer_is_passive_source(_DynamicBranch) is False
        assert any(issubclass(w.category, UserWarning) for w in caught)


