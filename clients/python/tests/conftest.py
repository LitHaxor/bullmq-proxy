"""Test fixtures: an in-process mock proxy WebSocket server.

The fixtures spin up a real ``websockets`` server on an ephemeral port so we
can exercise :class:`Transport`, :class:`QueueClient`, :class:`QueueWorker`,
and :class:`QueueEvents` end-to-end without needing the proxy itself.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, Awaitable, Callable
from urllib.parse import parse_qs, urlsplit

import pytest
import pytest_asyncio
import websockets

Handler = Callable[[Any, dict[str, list[str]], str], Awaitable[None]]


class MockProxy:
    """A trivially small mock of the proxy's WebSocket surface.

    Each connection accepted by ``serve`` is dispatched to a user-supplied
    ``handler(ws, query, path)`` coroutine.
    """

    def __init__(self) -> None:
        self.server: websockets.WebSocketServer | None = None
        self.port: int = 0
        self._handlers: dict[str, Handler] = {}
        # Paths the server has seen, in order.
        self.connections: list[tuple[str, dict[str, list[str]]]] = []

    def on(self, path_prefix: str, handler: Handler) -> None:
        """Register a handler for any path starting with ``path_prefix``."""
        self._handlers[path_prefix] = handler

    async def _route(self, ws: Any) -> None:
        # websockets >=13 exposes the requested path via ``ws.request.path``;
        # earlier versions used ``ws.path``. Support both.
        request = getattr(ws, "request", None)
        path = request.path if request is not None else getattr(ws, "path", "/")
        parsed = urlsplit(path)
        query = parse_qs(parsed.query)
        self.connections.append((parsed.path, query))
        for prefix, handler in self._handlers.items():
            if parsed.path.startswith(prefix):
                await handler(ws, query, parsed.path)
                return
        await ws.close(code=4004, reason="no handler")

    async def start(self) -> None:
        self.server = await websockets.serve(self._route, "127.0.0.1", 0)
        # ``sockets`` is on ``server.sockets`` in older websockets, but the
        # public attribute is ``server.sockets`` on asyncio.Server too.
        sock = next(iter(self.server.sockets))
        self.port = sock.getsockname()[1]

    async def stop(self) -> None:
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    @property
    def url(self) -> str:
        return f"ws://127.0.0.1:{self.port}"


@pytest_asyncio.fixture
async def mock_proxy() -> MockProxy:
    proxy = MockProxy()
    await proxy.start()
    try:
        yield proxy
    finally:
        await proxy.stop()


async def echo_command_handler(ws: Any, query: dict[str, list[str]], path: str) -> None:
    """Default queue handler: echo each command back as ``{"ok": <args>}``."""
    async for raw in ws:
        frame = json.loads(raw)
        msg_id = frame["id"]
        cmd = frame["data"]
        fn = cmd.get("fn")
        args = cmd.get("args", [])
        if fn == "boom":
            response = {"err": {"message": "boom!", "stack": "stack-trace"}}
        else:
            response = {"ok": {"fn": fn, "args": args}}
        await ws.send(json.dumps({"id": msg_id, "data": response}))
