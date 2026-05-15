"""Async client for the proxy's per-queue command channel.

Mirrors ``clients/bun/src/queue-client.ts``. Connects to
``/ws/queues/<queueName>`` and sends ``{"fn": <command>, "args": [...]}``
frames over the shared :class:`Transport`.

The command names match the strings used by the bun client (and by the
proxy server) so payloads are wire-compatible.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

from bullmq_proxy_client.transport import Transport


# Command names as accepted by the proxy. Kept as plain strings so callers can
# refer to them via ``QueueClient.Commands.ADD`` without importing an Enum.
class Commands:
    ADD = "add"
    PAUSE = "pause"
    RESUME = "resume"
    GET_WORKERS = "getWorkers"
    GET_JOBS = "getJobs"
    GET_JOB_COUNTS = "getJobCounts"
    GET_JOB_LOGS = "getJobLogs"
    UPDATE_JOB_PROGRESS = "updateJobProgress"
    ADD_JOB_LOG = "addJobLog"


JobStatus = str  # "completed" | "failed" | "delayed" | "active" |
#                 "prioritized" | "waiting" | "waiting-children"


class QueueClient:
    """High-level client for a single queue.

    Parameters
    ----------
    host:
        Base WebSocket URL of the proxy, e.g. ``"ws://localhost:8080"``.
    queue_name:
        Name of the BullMQ queue.
    token:
        Bearer token for the proxy.
    transport:
        Optional pre-built :class:`Transport`. When omitted, a transport is
        created lazily on the first call.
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
        self._transport = transport
        self._owns_transport = transport is None

    # ------------------------------------------------------------------ lifecycle

    @property
    def transport(self) -> Transport:
        if self._transport is None:
            url = Transport.build_url(self._host, f"/ws/queues/{self._queue_name}")
            self._transport = Transport(url, self._token)
        return self._transport

    async def open(self) -> None:
        await self.transport.open()

    async def close(self) -> None:
        if self._transport is not None and self._owns_transport:
            await self._transport.close()

    async def __aenter__(self) -> "QueueClient":
        await self.open()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    # ------------------------------------------------------------------ helpers

    async def _send(self, fn: str, args: list[Any]) -> Any:
        return await self.transport.request({"fn": fn, "args": args})

    # ------------------------------------------------------------------ commands

    async def add(
        self,
        name: str,
        data: Any,
        opts: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Add a job to the queue. Returns the raw job JSON."""
        return await self._send(Commands.ADD, [name, data, dict(opts or {})])

    async def pause(self) -> None:
        await self._send(Commands.PAUSE, [])

    async def resume(self) -> None:
        await self._send(Commands.RESUME, [])

    async def get_workers(self) -> list[str]:
        return await self._send(Commands.GET_WORKERS, [])

    async def get_job_counts(self, *types: str) -> dict[str, int]:
        return await self._send(Commands.GET_JOB_COUNTS, list(types))

    async def get_job_logs(
        self,
        job_id: str,
        start: int | None = None,
        end: int | None = None,
    ) -> dict[str, Any]:
        """Returns ``{"logs": [...], "count": <int>}``."""
        return await self._send(Commands.GET_JOB_LOGS, [job_id, start, end])

    async def get_jobs(
        self,
        status: JobStatus,
        start: int,
        end: int,
        asc: bool,
    ) -> list[dict[str, Any]]:
        return await self._send(Commands.GET_JOBS, [status, start, end, asc])

    async def update_job_progress(
        self,
        job_id: str,
        progress: int | float | Mapping[str, Any],
    ) -> None:
        if isinstance(progress, Mapping):
            progress = dict(progress)
        await self._send(Commands.UPDATE_JOB_PROGRESS, [job_id, progress])

    async def add_job_log(
        self,
        job_id: str,
        log_row: str,
        keep_logs: int | None = None,
    ) -> int:
        return await self._send(Commands.ADD_JOB_LOG, [job_id, log_row, keep_logs])
