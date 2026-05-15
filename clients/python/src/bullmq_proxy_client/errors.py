"""Exceptions raised by the BullMQ Proxy client."""


class ProxyError(Exception):
    """Raised when the proxy returns an ``{"err": ...}`` envelope.

    The original server-side stack trace, when provided, is preserved on
    :attr:`server_stack` so callers can surface it without it being treated as
    the Python stack.
    """

    def __init__(self, message: str, server_stack: str | None = None) -> None:
        super().__init__(message)
        self.server_stack = server_stack


class WebSocketAuthError(Exception):
    """Raised when the proxy rejects the connection with code 4000."""
