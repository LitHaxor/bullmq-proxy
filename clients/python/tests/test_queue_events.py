"""QueueEvents subscription tests."""

from __future__ import annotations

import asyncio
import json

import pytest

from bullmq_proxy_client import QueueEvents


async def test_events_query_parameter(mock_proxy):
    async def handler(ws, query, path):
        async for _ in ws:
            pass

    mock_proxy.on("/ws/queues/", handler)
    events = QueueEvents(mock_proxy.url, "myqueue", "tok")
    await events.open(["completed", "failed"])
    for _ in range(20):
        if mock_proxy.connections:
            break
        await asyncio.sleep(0.01)
    await events.close()

    path, query = mock_proxy.connections[0]
    assert path == "/ws/queues/myqueue/events"
    assert query.get("events") == ["completed,failed"]


async def test_event_dispatch(mock_proxy):
    seen: list[tuple[str, list]] = []

    async def handler(ws, query, path):
        await ws.send(
            json.dumps(
                {"id": 1, "data": {"event": "completed", "args": ["job-1", {"x": 2}]}}
            )
        )
        await ws.send(
            json.dumps({"id": 2, "data": {"event": "failed", "args": ["job-2", "oops"]}})
        )
        async for _ in ws:
            pass

    mock_proxy.on("/ws/queues/", handler)

    events = QueueEvents(mock_proxy.url, "myqueue", "tok")

    async def on_completed(job_id, result):
        seen.append(("completed", [job_id, result]))

    def on_failed(job_id, reason):
        seen.append(("failed", [job_id, reason]))

    events.on("completed", on_completed)
    events.on("failed", on_failed)
    await events.open(["completed", "failed"])
    for _ in range(100):
        if len(seen) >= 2:
            break
        await asyncio.sleep(0.01)
    await events.close()

    assert ("completed", ["job-1", {"x": 2}]) in seen
    assert ("failed", ["job-2", "oops"]) in seen


async def test_unsubscribed_events_are_ignored(mock_proxy):
    seen: list[str] = []

    async def handler(ws, query, path):
        await ws.send(
            json.dumps({"id": 1, "data": {"event": "progress", "args": ["job-1", 50]}})
        )
        async for _ in ws:
            pass

    mock_proxy.on("/ws/queues/", handler)

    events = QueueEvents(mock_proxy.url, "myqueue", "tok")
    events.on("completed", lambda *_: seen.append("completed"))
    await events.open(["completed"])
    await asyncio.sleep(0.05)
    await events.close()
    assert seen == []
