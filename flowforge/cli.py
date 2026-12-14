"""CLI entrypoint for the baseline FlowForge workflow runner."""

from __future__ import annotations

import argparse
import json
from typing import Any

from .engine import InMemoryWorkflowEngine
from .models import DAGSpec, TaskSpec
from .server import create_server, serialize_workflow


def build_demo_engine() -> InMemoryWorkflowEngine:
    """Create an engine pre-loaded with a sample diamond DAG workflow."""
    engine = InMemoryWorkflowEngine()
    engine.register_handler("const", lambda payload, _deps: payload.get("value", 0))
    engine.register_handler("add", lambda _payload, deps: sum(deps.values()))
    engine.register_handler(
        "scale",
        lambda payload, deps: sum(deps.values()) * payload.get("factor", 1),
    )

    dag = DAGSpec(
        workflow_id="demo-diamond",
        tasks=(
            TaskSpec(task_id="fetch_a", handler="const", payload={"value": 10}),
            TaskSpec(task_id="fetch_b", handler="const", payload={"value": 15}),
            TaskSpec(task_id="combine", handler="add", depends_on=("fetch_a", "fetch_b")),
            TaskSpec(
                task_id="double",
                handler="scale",
                depends_on=("combine",),
                payload={"factor": 2},
            ),
        ),
    )
    engine.submit(dag)
    engine.run_to_completion("demo-diamond")
    return engine


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="flowforge", description="FlowForge baseline DAG runner")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run the built-in sample diamond workflow and print JSON results")

    serve_parser = sub.add_parser("serve", help="Start the localhost status web page")
    serve_parser.add_argument("--host", default="127.0.0.1")
    serve_parser.add_argument("--port", type=int, default=8080)

    args = parser.parse_args(argv)
    engine = build_demo_engine()

    if args.command == "demo":
        workflows = [serialize_workflow(w) for w in engine.list_workflows()]
        print(json.dumps({"workflows": workflows}, indent=2))
        return 0

    if args.command == "serve":
        server = create_server(engine, host=args.host, port=args.port)
        actual_port = server.server_address[1]
        print(f"FlowForge status page listening on http://{args.host}:{actual_port}")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
        return 0

    return 1
