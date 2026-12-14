"""Minimal localhost HTTP status server for inspecting FlowForge workflows."""

from __future__ import annotations

import html
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .engine import InMemoryWorkflowEngine
from .models import WorkflowRun


def serialize_workflow(run: WorkflowRun) -> dict[str, Any]:
    """Convert a WorkflowRun into a JSON-serializable dictionary."""
    return {
        "workflow_id": run.dag.workflow_id,
        "status": run.status.value,
        "execution_order": list(run.execution_order),
        "tasks": [
            {
                "task_id": tid,
                "handler": tr.spec.handler,
                "depends_on": list(tr.spec.depends_on),
                "status": tr.status.value,
                "result": tr.result,
                "error": tr.error,
                "duration_ms": (
                    round((tr.finished_at - tr.started_at) * 1000, 3)
                    if tr.started_at is not None and tr.finished_at is not None
                    else None
                ),
            }
            for tid, tr in run.tasks.items()
        ],
    }


def render_dashboard_html(workflows: list[WorkflowRun]) -> str:
    """Render a simple HTML status page for Chrome."""
    cards: list[str] = []
    for run in workflows:
        rows = []
        for tid, tr in run.tasks.items():
            deps = ", ".join(tr.spec.depends_on) if tr.spec.depends_on else "-"
            err = html.escape(tr.error) if tr.error else "-"
            rows.append(
                "<tr>"
                f"<td><code>{html.escape(tid)}</code></td>"
                f"<td>{html.escape(tr.spec.handler)}</td>"
                f"<td>{html.escape(deps)}</td>"
                f"<td><strong>{html.escape(tr.status.value)}</strong></td>"
                f"<td>{err}</td>"
                "</tr>"
            )
        cards.append(
            "<section style='border:1px solid #d0d7de;border-radius:8px;padding:16px;margin-bottom:16px;'>"
            f"<h2>{html.escape(run.dag.workflow_id)} — {html.escape(run.status.value)}</h2>"
            "<table style='width:100%;border-collapse:collapse;text-align:left;'>"
            "<thead><tr><th>Task</th><th>Handler</th><th>Depends On</th><th>Status</th><th>Error</th></tr></thead>"
            f"<tbody>{''.join(rows)}</tbody></table></section>"
        )

    body = "".join(cards) if cards else "<p>No workflows submitted yet.</p>"
    return (
        "<!doctype html><html><head><meta charset='utf-8'>"
        "<title>FlowForge Status</title>"
        "<style>body{font-family:system-ui,sans-serif;max-width:960px;margin:24px auto;padding:0 16px;}"
        "th,td{border-bottom:1px solid #eee;padding:8px;}</style></head>"
        f"<body><h1>FlowForge — Baseline Runner</h1>{body}</body></html>"
    )


def create_server(engine: InMemoryWorkflowEngine, host: str = "127.0.0.1", port: int = 8080) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given engine."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/api/workflows":
                payload = json.dumps(
                    {"workflows": [serialize_workflow(w) for w in engine.list_workflows()]}
                ).encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            if self.path in ("/", "/index.html"):
                page = render_dashboard_html(engine.list_workflows()).encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(page)))
                self.end_headers()
                self.wfile.write(page)
                return

            self.send_error(HTTPStatus.NOT_FOUND, "Not Found")

        def log_message(self, format: str, *args: Any) -> None:
            return

    return ThreadingHTTPServer((host, port), Handler)
