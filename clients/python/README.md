# BullMQ Proxy Client for Python

Async Python client for [BullMQ Proxy](https://github.com/taskforcesh/bullmq-proxy). Mirrors the API surface of the Bun reference client (`clients/bun`) so the same wire protocol works across both runtimes.

## Install

```bash
pip install -e .
```

Requires Python 3.10+ and a running BullMQ Proxy server.

## Quick start

### Add jobs to a queue

```python
import asyncio
from bullmq_proxy_client import QueueClient

async def main():
    async with QueueClient("ws://localhost:8080", "my-queue", "my-token") as q:
        await q.add("greet", {"to": "world"}, {"attempts": 3})
        counts = await q.get_job_counts("waiting", "active", "completed")
        print(counts)

asyncio.run(main())
```

### Process jobs

```python
import asyncio
from bullmq_proxy_client import QueueWorker

async def processor(job):
    return job["data"]["to"].upper()

async def main():
    worker = QueueWorker(
        "ws://localhost:8080",
        "my-queue",
        "my-token",
        processor,
        concurrency=4,
    )
    await worker.open()
    try:
        await asyncio.Event().wait()  # run forever
    finally:
        await worker.close()

asyncio.run(main())
```

### Listen for queue events

```python
import asyncio
from bullmq_proxy_client import QueueEvents

async def main():
    events = QueueEvents("ws://localhost:8080", "my-queue", "my-token")

    def on_completed(job_id, result):
        print("completed", job_id, result)

    events.on("completed", on_completed)
    await events.open(["completed", "failed"])
    try:
        await asyncio.Event().wait()
    finally:
        await events.close()

asyncio.run(main())
```

## API

- `QueueClient(host, queue_name, token)` — `add`, `pause`, `resume`, `get_workers`, `get_jobs`, `get_job_counts`, `get_job_logs`, `update_job_progress`, `add_job_log`.
- `QueueWorker(host, queue_name, token, processor, concurrency=1)` — invokes `processor({"data": payload})` for each delivered job and replies with the return value (or the exception).
- `QueueEvents(host, queue_name, token)` — register handlers via `on(event, handler)`, then `open([events])`.
- `ProxyError` — raised when the server returns an `err` envelope. Original server stack is available as `err.server_stack`.
- `WebSocketAuthError` — raised when the proxy closes the WebSocket with code `4000` (auth failure).

## Wire protocol

Every frame is a JSON envelope: `{"id": <int>, "data": <payload>}`. Commands sent by the client look like `{"fn": "<name>", "args": [...]}`; the server replies with `{"ok": <result>}` or `{"err": {"message", "stack"}}`. The worker channel additionally pushes `{"type": "process", "payload": <jobData>}` frames and expects `{"result": <value>}` (or `{"err": {...}}`) in response. The events channel pushes `{"event": "<name>", "args": [...]}` frames (no reply).

## Tests

The test suite uses an in-process mock WebSocket server, so no proxy instance is required:

```bash
pip install -e ".[dev]"
pytest
```
