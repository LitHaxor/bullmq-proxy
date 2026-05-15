"""Transport-level tests."""

from __future__ import annotations

import asyncio
import json

import pytest

from bullmq_proxy_client.errors import ProxyError, WebSocketAuthError
from bullmq_proxy_client.transport import Transport

from tests.conftest import echo_command_handler


async def test_request_returns_ok_payload(mock_proxy):
    mock_proxy.on("/ws/queues/", echo_command_handler)
    transport = Transport(
        f"{mock_proxy.url}/ws/queues/test", token="tok", reconnect_interval=None
    )
    try:
        result = await transport.request({"fn": "ping", "args": [1, 2]})
        assert result == {"fn": "ping", "args": [1, 2]}
    finally:
        await transport.close()


async def test_request_raises_proxy_error(mock_proxy):
    mock_proxy.on("/ws/queues/", echo_command_handler)
    transport = Transport(
        f"{mock_proxy.url}/ws/queues/test", token="tok", reconnect_interval=None
    )
    try:
        with pytest.raises(ProxyError) as ei:
            await transport.request({"fn": "boom", "args": []})
        assert str(ei.value) == "boom!"
        assert ei.value.server_stack == "stack-trace"
    finally:
        await transport.close()


async def test_token_is_sent_as_query_param(mock_proxy):
    seen: list[dict[str, list[str]]] = []

    async def handler(ws, query, path):
        seen.append(query)
        async for _ in ws:
            pass

    mock_proxy.on("/ws/queues/", handler)
    transport = Transport(
        f"{mock_proxy.url}/ws/queues/q", token="abc123", reconnect_interval=None
    )
    await transport.open()
    # Wait for the server to record the connection.
    for _ in range(20):
        if seen:
            break
        await asyncio.sleep(0.01)
    await transport.close()
    assert seen and seen[0].get("token") == ["abc123"]


async def test_auth_failure_close_code_4000(mock_proxy):
    async def handler(ws, query, path):
        await ws.close(code=4000, reason="bad token")

    mock_proxy.on("/ws/queues/", handler)
    transport = Transport(
        f"{mock_proxy.url}/ws/queues/q", token="tok", reconnect_interval=None
    )
    with pytest.raises(WebSocketAuthError):
        await transport.open()
        # Give the read loop a moment to observe the close.
        for _ in range(50):
            await asyncio.sleep(0.01)
            if transport._reader and transport._reader.done():
                exc = transport._reader.exception()
                if exc is not None:
                    raise exc
                break
    await transport.close()


async def test_on_message_callback_for_server_initiated_frames(mock_proxy):
    received: list[tuple[int, dict]] = []

    async def handler(ws, query, path):
        # Server pushes a process frame without waiting for a request.
        await ws.send(json.dumps({"id": 1, "data": {"type": "process", "payload": {"x": 1}}}))
        async for _ in ws:
            pass

    mock_proxy.on("/ws/queues/", handler)

    async def on_msg(msg_id, data):
        received.append((msg_id, data))

    transport = Transport(
        f"{mock_proxy.url}/ws/queues/q",
        token="tok",
        on_message=on_msg,
        reconnect_interval=None,
    )
    await transport.open()
    for _ in range(50):
        if received:
            break
        await asyncio.sleep(0.01)
    await transport.close()
    assert received == [(1, {"type": "process", "payload": {"x": 1}})]
