"""Async Python client for BullMQ Proxy.

Mirrors the ``clients/bun`` package surface so users get a familiar API:

- :class:`QueueClient` for submitting and inspecting jobs.
- :class:`QueueWorker` for processing jobs remotely over WebSocket.
- :class:`QueueEvents` for subscribing to queue lifecycle events.
"""

from bullmq_proxy_client.errors import ProxyError, WebSocketAuthError
from bullmq_proxy_client.queue_client import QueueClient
from bullmq_proxy_client.queue_events import QueueEvents
from bullmq_proxy_client.queue_worker import QueueWorker

__all__ = [
    "QueueClient",
    "QueueWorker",
    "QueueEvents",
    "ProxyError",
    "WebSocketAuthError",
]
__version__ = "0.1.0"
