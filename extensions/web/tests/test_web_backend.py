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
            msg = ws.receive_json()
            assert msg["type"] == "snapshot"
            assert msg["pipelineId"] == pid
            assert msg["snapshot"]["code"] == "SUCCESS"
            assert "metrics" in msg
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
