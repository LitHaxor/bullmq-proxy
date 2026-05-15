"""QueueClient command tests."""

from __future__ import annotations

import json

import pytest

from bullmq_proxy_client import QueueClient

from tests.conftest import echo_command_handler


async def test_add_command_envelope(mock_proxy):
    mock_proxy.on("/ws/queues/", echo_command_handler)
    async with QueueClient(mock_proxy.url, "myqueue", "tok") as q:
        result = await q.add("greet", {"to": "world"}, {"attempts": 3})
        assert result == {
            "fn": "add",
            "args": ["greet", {"to": "world"}, {"attempts": 3}],
        }


async def test_pause_resume(mock_proxy):
    mock_proxy.on("/ws/queues/", echo_command_handler)
    async with QueueClient(mock_proxy.url, "myqueue", "tok") as q:
        await q.pause()
        await q.resume()


async def test_get_job_counts(mock_proxy):
    async def handler(ws, query, path):
        async for raw in ws:
            frame = json.loads(raw)
            await ws.send(
                json.dumps(
                    {
                        "id": frame["id"],
                        "data": {"ok": {"completed": 5, "failed": 1}},
                    }
                )
            )

    mock_proxy.on("/ws/queues/", handler)
    async with QueueClient(mock_proxy.url, "myqueue", "tok") as q:
        counts = await q.get_job_counts("completed", "failed")
        assert counts == {"completed": 5, "failed": 1}


async def test_get_jobs(mock_proxy):
    mock_proxy.on("/ws/queues/", echo_command_handler)
    async with QueueClient(mock_proxy.url, "myqueue", "tok") as q:
        echoed = await q.get_jobs("completed", 0, 10, True)
        assert echoed == {"fn": "getJobs", "args": ["completed", 0, 10, True]}


async def test_url_routes_to_queue_path(mock_proxy):
    mock_proxy.on("/ws/queues/", echo_command_handler)
    async with QueueClient(mock_proxy.url, "myqueue", "tok") as q:
        await q.pause()
    assert mock_proxy.connections, "server saw no connection"
    path, _query = mock_proxy.connections[0]
    assert path == "/ws/queues/myqueue"
