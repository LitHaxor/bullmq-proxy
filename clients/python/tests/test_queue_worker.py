"""QueueWorker process-loop tests."""

from __future__ import annotations

import asyncio
import json

import pytest

from bullmq_proxy_client import QueueWorker


async def test_processor_result_is_echoed(mock_proxy):
    responses: list[dict] = []

    async def handler(ws, query, path):
        await ws.send(json.dumps({"id": 7, "data": {"type": "process", "payload": {"n": 4}}}))
        async for raw in ws:
            responses.append(json.loads(raw))
            if len(responses) >= 1:
                break

    mock_proxy.on("/ws/queues/", handler)

    async def processor(job):
        return job["data"]["n"] * 2

    worker = QueueWorker(
        mock_proxy.url, "myqueue", "tok", processor, concurrency=3
    )
    await worker.open()
    for _ in range(100):
        if responses:
            break
        await asyncio.sleep(0.01)
    await worker.close()

    assert responses == [{"id": 7, "data": {"result": 8}}]


async def test_processor_exception_is_forwarded(mock_proxy):
    responses: list[dict] = []

    async def handler(ws, query, path):
        await ws.send(json.dumps({"id": 9, "data": {"type": "process", "payload": None}}))
        async for raw in ws:
            responses.append(json.loads(raw))
            break

    mock_proxy.on("/ws/queues/", handler)

    async def processor(job):
        raise ValueError("nope")

    worker = QueueWorker(mock_proxy.url, "myqueue", "tok", processor)
    await worker.open()
    for _ in range(100):
        if responses:
            break
        await asyncio.sleep(0.01)
    await worker.close()

    assert len(responses) == 1
    payload = responses[0]
    assert payload["id"] == 9
    err = payload["data"]["err"]
    assert err["message"] == "nope"
    assert "ValueError" in err["stack"]


async def test_worker_url_includes_concurrency(mock_proxy):
    async def handler(ws, query, path):
        async for _ in ws:
            pass

    mock_proxy.on("/ws/queues/", handler)

    async def processor(job):
        return None

    worker = QueueWorker(mock_proxy.url, "myqueue", "tok", processor, concurrency=5)
    await worker.open()
    # Let server log the connection.
    for _ in range(20):
        if mock_proxy.connections:
            break
        await asyncio.sleep(0.01)
    await worker.close()

    path, _ = mock_proxy.connections[0]
    assert path == "/ws/queues/myqueue/process/5"
