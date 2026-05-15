"""Async listener for the proxy's per-queue events stream.

Mirrors ``clients/bun/src/queue-events.ts``. Subscribes to a comma-separated
list of event names via the ``events`` query parameter and dispatches each
``{"event": <name>, "args": [...]}`` frame to registered handlers.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from typing import Any, Awaitable, Callable, Iterable

from bullmq_proxy_client.transport import Transport

log = logging.getLogger(__name__)

EventHandler = Callable[..., Awaitable[None] | None]


class QueueEvents:
    """Lightweight event emitter backed by a :class:`Transport`.

    Usage::

        events = QueueEvents("ws://localhost:8080", "myqueue", token)
        events.on("completed", on_completed)
        await events.open(["completed", "failed"])
        ...
        await events.close()
    """

    def __init__(
        self,
        host: str,
        queue_name: str,
        token: str,
        *,
        transport: Transport | None = None,
    ) -> None:
        self._host = host.rstrip("/")
        self._queue_name = queue_name
        self._token = token
        self._handlers: dict[str, list[EventHandler]] = defaultdict(list)
        self._owns_transport = transport is None
        self._transport = transport
        self._opened = False

    # ------------------------------------------------------------------ handlers

    def on(self, event: str, handler: EventHandler) -> None:
        self._handlers[event].append(handler)

    def off(self, event: str, handler: EventHandler) -> None:
        if event in self._handlers:
            try:
                self._handlers[event].remove(handler)
            except ValueError:
                pass

    # ------------------------------------------------------------------ lifecycle

    async def open(self, events: Iterable[str]) -> None:
        if self._opened:
            return
        event_list = list(events)
        if self._transport is None:
            url = Transport.build_url(
                self._host, f"/ws/queues/{self._queue_name}/events"
            )
            self._transport = Transport(
                url,
                self._token,
                query={"events": Transport.join_events(event_list)},
                on_message=self._on_message,
            )
        else:
            self._transport._on_message = self._on_message  # type: ignore[attr-defined]
        await self._transport.open()
        self._opened = True

    async def close(self) -> None:
        if self._transport is not None and self._owns_transport:
            await self._transport.close()
        self._opened = False

    async def __aenter__(self) -> "QueueEvents":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    # ------------------------------------------------------------------ internal

    def _on_message(self, msg_id: int, data: Any) -> Awaitable[None] | None:
        if not isinstance(data, dict):
            return None
        event = data.get("event")
        args = data.get("args") or []
        if not isinstance(event, str):
            return None
        handlers = list(self._handlers.get(event, ()))
        if not handlers:
            return None
        return self._dispatch(handlers, args)

    async def _dispatch(self, handlers: list[EventHandler], args: list[Any]) -> None:
        for handler in handlers:
            try:
                result = handler(*args)
                if asyncio.iscoroutine(result):
                    await result
            except Exception:
                log.exception("Event handler raised")
