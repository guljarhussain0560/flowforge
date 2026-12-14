"""Smoke tests for CLI demo and localhost HTTP status server."""

import json
import threading
import urllib.request

from flowforge.cli import build_demo_engine, main
from flowforge.server import create_server


def test_cli_demo_prints_valid_json(capsys) -> None:
    code = main(["demo"])
    assert code == 0
    captured = capsys.readouterr()
    data = json.loads(captured.out)
    assert len(data["workflows"]) == 1
    wf = data["workflows"][0]
    assert wf["workflow_id"] == "demo-diamond"
    assert wf["status"] == "SUCCEEDED"
    tasks_by_id = {t["task_id"]: t for t in wf["tasks"]}
    assert tasks_by_id["double"]["result"] == 50


def test_http_server_serves_html_and_json() -> None:
    engine = build_demo_engine()
    server = create_server(engine, host="127.0.0.1", port=0)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/workflows", timeout=3) as resp:
            assert resp.status == 200
            payload = json.loads(resp.read().decode("utf-8"))
            assert payload["workflows"][0]["workflow_id"] == "demo-diamond"

        with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=3) as resp:
            assert resp.status == 200
            html_body = resp.read().decode("utf-8")
            assert "FlowForge" in html_body
            assert "demo-diamond" in html_body
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
