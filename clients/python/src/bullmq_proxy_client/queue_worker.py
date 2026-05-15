"""Async worker that processes jobs delivered by the proxy.

Mirrors ``clients/bun/src/queue-worker.ts``. Connects to
``/ws/queues/<queueName>/process/<concurrency>`` and replies to each
``{"type": "process", "payload": <jobData>}`` frame with either
``{"result": <value>}`` or ``{"err": {"message", "stack"}}``.
"""

from __future__ import annotations

import asyncio
import logging
import traceback
from typing import Any, Awaitable, Callable

from bullmq_proxy_client.transport import Transport

log = logging.getLogger(__name__)

Processor = Callable[[dict[str, Any]], Awaitable[Any]]


class QueueWorker:
    """Process jobs for a single queue.

    Parameters
    ----------
    host:
        Base WebSocket URL of the proxy, e.g. ``"ws://localhost:8080"``.
    queue_name:
        Name of the BullMQ queue.
    token:
        Bearer token for the proxy.
    processor:
        Async callable invoked for every incoming job. Receives a dict shaped
        like ``{"data": <jobPayload>}`` (matching the bun client's
        ``processor({data})`` contract). Its return value becomes the
        ``result`` echoed back to the proxy; ``None`` is sent if it returns
        nothing.
    concurrency:
        How many jobs the proxy may push in parallel.
    """

    def __init__(
        self,
        host: str,
        queue_name: str,
        token: str,
        processor: Processor,
        *,
        concurrency: int = 1,
        transport: Transport | None = None,
    ) -> None:
        self._host = host.rstrip("/")
        self._queue_name = queue_name
        self._token = token
        self._processor = processor
        self._concurrency = concurrency
        self._owns_transport = transport is None
        self._transport: Transport = transport or Transport(
            Transport.build_url(
                self._host, f"/ws/queues/{queue_name}/process/{concurrency}"
            ),
            self._token,
            on_message=self._on_message,
        )
        # Replace the on_message hook if a transport was injected so the
        # caller doesn't have to wire it up manually.
        if not self._owns_transport:
            self._transport._on_message = self._on_message  # type: ignore[attr-defined]
        self._inflight: set[asyncio.Task[None]] = set()

    # ------------------------------------------------------------------ lifecycle

    async def open(self) -> None:
        await self._transport.open()

    async def close(self) -> None:
        # Wait briefly for in-flight processors to finish responding so the
        # proxy doesn't see jobs as lost. Cancellation falls through to
        # transport.close() regardless.
        if self._inflight:
            await asyncio.gather(*self._inflight, return_exceptions=True)
        if self._owns_transport:
            await self._transport.close()

    async def __aenter__(self) -> "QueueWorker":
        await self.open()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    # ------------------------------------------------------------------ internal

    def _on_message(self, msg_id: int, data: Any) -> Awaitable[None] | None:
        if not isinstance(data, dict):
            log.warning("Worker received non-dict frame id=%s data=%r", msg_id, data)
            return None
        msg_type = data.get("type")
        if msg_type == "process":
            task = asyncio.create_task(self._run_processor(msg_id, data.get("payload")))
            self._inflight.add(task)
            task.add_done_callback(self._inflight.discard)
            return None
        log.error("Unknown worker message type: %r", msg_type)
        return None

    async def _run_processor(self, msg_id: int, payload: Any) -> None:
        try:
            result = await self._processor({"data": payload})
            await self._transport.respond(msg_id, {"result": result})
        except Exception as exc:  # noqa: BLE001 - we forward to the proxy
            await self._transport.respond(
                msg_id,
                {
                    "err": {
                        "message": str(exc),
                        "stack": traceback.format_exc(),
                    }
                },
            )
