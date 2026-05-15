"""WebSocket transport with auto-reconnect and an RPC-style message broker.

Mirrors ``clients/bun/src/ws-autoreconnect.ts`` and
``src/controllers/websocket/message-broker.ts``.

Wire protocol
-------------

Every frame is a JSON envelope::

    {"id": <int>, "data": <payload>}

Where ``payload`` is one of:

- A command request: ``{"fn": "<name>", "args": [...]}`` (client → server).
- An ok response: ``{"ok": <result>}`` or an error response:
  ``{"err": {"message": str, "stack": str}}`` (server → client).
- For the worker channel, a process request:
  ``{"type": "process", "payload": <jobData>}`` (server → client) and the
  client replies with ``{"result": <value>}`` or ``{"err": {...}}``.
- For the events channel, an event notification:
  ``{"event": "<name>", "args": [...]}`` (server → client, no reply).

The transport handles correlation of request/response by message id, auto
reconnect on abnormal closures, and surfacing the proxy's 4000 auth-failure
close code as :class:`WebSocketAuthError`.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Awaitable, Callable, Iterable
from urllib.parse import urlencode

import websockets
from websockets.exceptions import ConnectionClosed

from bullmq_proxy_client.errors import ProxyError, WebSocketAuthError

log = logging.getLogger(__name__)

# Matches clients/bun/src/ws-errors.enum.ts and the 4000 custom code emitted
# by the proxy on auth failure.
_AUTH_FAILURE_CODE = 4000
_NORMAL_CLOSURE = 1000

MessageHandler = Callable[[int, Any], Awaitable[None] | None]


class Transport:
    """Async WebSocket transport.

    Parameters
    ----------
    url:
        Full WebSocket URL **without** the ``token`` query parameter; the
        transport will append it.
    token:
        Bearer token. Sent as a ``token`` query string parameter, matching how
        the proxy authenticates WebSocket upgrades.
    query:
        Extra query string parameters merged into the URL.
    on_message:
        Callback invoked for every frame that is **not** a response to a
        pending request (e.g. server-initiated ``process`` or ``event``
        frames). Receives ``(id, data)``.
    reconnect_interval:
        Seconds to wait before reconnecting after an abnormal close. Set to
        ``None`` to disable auto-reconnect.
    request_timeout:
        Seconds to wait for a response before failing a ``request`` call.
    """

    def __init__(
        self,
        url: str,
        token: str,
        *,
        query: dict[str, str] | None = None,
        on_message: MessageHandler | None = None,
        reconnect_interval: float | None = 5.0,
        request_timeout: float = 15.0,
    ) -> None:
        self._url = url
        self._token = token
        self._query = dict(query or {})
        self._on_message = on_message
        self._reconnect_interval = reconnect_interval
        self._request_timeout = request_timeout

        self._next_id = 0
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._ws: websockets.WebSocketClientProtocol | None = None
        self._reader: asyncio.Task[None] | None = None
        self._closed = False
        self._open_event = asyncio.Event()
        self._connect_lock = asyncio.Lock()

    # ------------------------------------------------------------------ open/close

    async def open(self) -> None:
        """Establish the WebSocket connection. Idempotent."""
        async with self._connect_lock:
            if self._ws is not None and not self._closed:
                return
            await self._connect_once()

    async def close(self) -> None:
        """Close the connection and cancel any pending requests."""
        self._closed = True
        self._open_event.clear()
        # Fail every pending request so callers unblock immediately.
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(ConnectionClosed(None, None))
        self._pending.clear()
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:  # pragma: no cover - close best-effort
                pass
        if self._reader is not None:
            self._reader.cancel()
            try:
                await self._reader
            except (asyncio.CancelledError, Exception):
                pass

    # ----------------------------------------------------------------- requests

    async def request(self, data: Any) -> Any:
        """Send ``data`` and await the correlated response.

        Returns the ``ok`` payload from the server. Raises :class:`ProxyError`
        when the server returns an ``err`` envelope.
        """
        await self._ensure_open()
        msg_id = self._next_id
        self._next_id += 1
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._pending[msg_id] = fut

        await self._send_raw({"id": msg_id, "data": data})

        try:
            response = await asyncio.wait_for(fut, timeout=self._request_timeout)
        except asyncio.TimeoutError:
            self._pending.pop(msg_id, None)
            raise TimeoutError(
                f"Timed out after {self._request_timeout}s waiting for response to id={msg_id}"
            )

        if isinstance(response, dict) and "err" in response and response["err"]:
            err = response["err"] or {}
            raise ProxyError(
                err.get("message", "unknown proxy error"),
                server_stack=err.get("stack"),
            )
        if isinstance(response, dict) and "ok" in response:
            return response["ok"]
        return response

    async def respond(self, msg_id: int, data: Any) -> None:
        """Send a response frame correlated with ``msg_id``."""
        await self._ensure_open()
        await self._send_raw({"id": msg_id, "data": data})

    # ------------------------------------------------------------------ internal

    async def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("Transport is closed")
        if self._ws is None:
            await self.open()
        else:
            # If we are currently reconnecting, wait until the new socket is up
            # before sending. The reader task signals this via _open_event.
            await self._open_event.wait()

    async def _connect_once(self) -> None:
        params = dict(self._query)
        params["token"] = self._token
        full_url = f"{self._url}?{urlencode(params)}"
        log.debug("Opening WebSocket to %s", self._url)
        try:
            self._ws = await websockets.connect(full_url)
        except Exception:
            self._open_event.clear()
            raise
        self._open_event.set()
        self._reader = asyncio.create_task(self._read_loop())

    async def _send_raw(self, frame: dict[str, Any]) -> None:
        assert self._ws is not None
        await self._ws.send(json.dumps(frame))

    async def _read_loop(self) -> None:
        assert self._ws is not None
        ws = self._ws
        try:
            async for raw in ws:
                try:
                    frame = json.loads(raw)
                except json.JSONDecodeError:
                    log.warning("Discarding non-JSON frame: %r", raw)
                    continue
                await self._dispatch(frame)
        except ConnectionClosed as exc:
            # websockets >=13 exposes the received close frame via ``rcvd``;
            # fall back to the deprecated attributes for older releases.
            rcvd = getattr(exc, "rcvd", None)
            code = getattr(rcvd, "code", None) if rcvd is not None else getattr(exc, "code", None)
            reason = (
                getattr(rcvd, "reason", None) if rcvd is not None else getattr(exc, "reason", None)
            )
            await self._handle_close(code, reason)
        except Exception:
            log.exception("Read loop crashed; reconnecting if enabled")
            await self._handle_close(None, "read loop crashed")

    async def _dispatch(self, frame: dict[str, Any]) -> None:
        msg_id = frame.get("id")
        data = frame.get("data")
        # If a request with this id is waiting, resolve it. Otherwise treat the
        # frame as a server-initiated message (process / event / etc).
        fut = self._pending.pop(msg_id, None) if isinstance(msg_id, int) else None
        if fut is not None:
            if not fut.done():
                fut.set_result(data)
            return
        if self._on_message is not None and isinstance(msg_id, int):
            result = self._on_message(msg_id, data)
            if asyncio.iscoroutine(result):
                await result

    async def _handle_close(self, code: int | None, reason: str | None) -> None:
        log.debug("WebSocket closed code=%s reason=%s", code, reason)
        self._ws = None
        self._open_event.clear()

        # Fail any in-flight requests so callers see the disconnect promptly.
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(ConnectionClosed(None, None))
        self._pending.clear()

        if code == _AUTH_FAILURE_CODE:
            raise WebSocketAuthError(f"Proxy rejected connection: {reason or 'auth'}")
        if code == _NORMAL_CLOSURE or self._closed:
            return
        if self._reconnect_interval is None:
            return

        await asyncio.sleep(self._reconnect_interval)
        if self._closed:
            return
        try:
            await self._connect_once()
        except Exception:  # pragma: no cover - logged + retried on next close
            log.exception("Reconnect failed; will retry on next close")

    # --------------------------------------------------------------- helpers

    @staticmethod
    def build_url(host: str, path: str) -> str:
        """Join ``host`` and ``path`` allowing either to provide the prefix."""
        host = host.rstrip("/")
        if not path.startswith("/"):
            path = "/" + path
        return f"{host}{path}"

    @staticmethod
    def join_events(events: Iterable[str]) -> str:
        return ",".join(events)
