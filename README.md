# FlowForge (Baseline Starter)

A minimal, functional **in-memory static DAG workflow runner** built with the Python 3.12 standard library.

## What Currently Exists

- **DAG Definition & Validation (`flowforge/dag.py`)**: Validates task IDs, missing dependencies, self-loops, empty DAGs, and cycles via topological sorting.
- **In-Memory Execution Engine (`flowforge/engine.py`)**: Submits static DAGs, dispatches ready tasks to registered Python handlers, propagates upstream failures to downstream tasks (`SKIPPED`), and supports workflow cancellation.
- **CLI & Localhost Status Page (`flowforge/cli.py`, `flowforge/server.py`)**: Runs sample workflows from the terminal and serves a read-only localhost web page inspecting workflow and task states.
- **Test Suite (`tests/`)**: `pytest` suite covering happy paths and DAG/execution edge cases.

## Quickstart

```bash
# Run tests
pytest

# Run the built-in sample workflow in the terminal
python -m flowforge demo

# Start the localhost status page (opens on http://127.0.0.1:8080)
python -m flowforge serve --port 8080
```
