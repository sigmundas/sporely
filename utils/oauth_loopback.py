"""Generic loopback OAuth callback transport.

Provides a single-use localhost HTTP server that receives an OAuth
authorization code callback. Usable by any OAuth client that uses a
loopback redirect URI.

Provider-specific concerns (URLs, client IDs, token exchange, scopes,
state validation, PKCE semantics) remain in the provider client module.
"""
from __future__ import annotations

import errno
import socket
import sys
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse


_LOOPBACK_HOSTNAMES = frozenset({"localhost", "127.0.0.1", "::1"})

_HTML_SUCCESS = (
    "<html><body><h3>Login complete.</h3>You may close this tab.</body></html>"
)
_HTML_ERROR = (
    "<html><body><h3>Login failed.</h3>You may close this tab.</body></html>"
)
_HTML_NOT_FOUND = "<html><body><h3>Not Found</h3></body></html>"


@dataclass
class OAuthCallbackPayload:
    """Parsed query parameters from a loopback OAuth callback request."""

    code: str | None = None
    state: str | None = None
    error: str | None = None
    error_description: str | None = None


def _bind_host_for(hostname: str) -> str:
    """Return the explicit bind address for a validated loopback hostname.

    Always binds to an explicit IP rather than a name so there is no
    DNS resolution and the bind is provably loopback-only.
    """
    if hostname == "::1":
        return "::1"
    return "127.0.0.1"


class CallbackPortInUseError(RuntimeError):
    """The port the sign-in answer must arrive on cannot be taken.

    ``held_by_program`` is False when the system only denied access: on Windows
    another program can hold the port, or Windows itself can have reserved it.
    """

    def __init__(self, message: str, port: int, *, held_by_program: bool = True) -> None:
        super().__init__(message)
        self.port = port
        self.held_by_program = held_by_program


class _LoopbackListener(HTTPServer):
    """Refuses a port that another program is listening on, on every platform.

    ``HTTPServer`` sets ``SO_REUSEADDR``. On macOS and Linux that only skips the
    wait after a closed connection; on Windows it would let two programs share
    the port, and the sign-in answer could go to the other one.
    """

    allow_reuse_address = sys.platform != "win32"
    # Never share the port with another Sporely window, whatever this Python
    # version's default is.
    allow_reuse_port = False

    def server_bind(self) -> None:
        if sys.platform == "win32":
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


class LoopbackCallbackServer:
    """Single-use loopback HTTP server for OAuth redirect callbacks.

    Binds exclusively to a loopback IP address. Rejects requests that do
    not match the registered callback path with a 404. Closes after the
    first matching callback or after the timeout elapses.

    Use it as a context manager and open the browser inside: entering takes
    the port (or raises), and leaving always gives it back.

    State/PKCE validation is the caller's responsibility — this transport
    surfaces the raw payload so that provider-specific semantics remain in
    the provider layer.
    """

    def __init__(self, redirect_uri: str) -> None:
        parsed = urlparse(redirect_uri)
        if parsed.scheme != "http":
            raise ValueError(
                "Loopback callback server requires an http:// redirect URI."
            )
        host = parsed.hostname or ""
        if host not in _LOOPBACK_HOSTNAMES:
            raise ValueError(
                f"Redirect URI host {host!r} is not a loopback address. "
                "Only localhost, 127.0.0.1, and ::1 are permitted."
            )
        if not parsed.port:
            raise ValueError(
                "Redirect URI must specify an explicit port, "
                "e.g. http://127.0.0.1:8765/auth/callback."
            )
        self.redirect_uri = redirect_uri
        self.port = int(parsed.port)
        self.callback_path = parsed.path or "/callback"
        self._bind_host = _bind_host_for(host)
        self._listener: _LoopbackListener | None = None

    def __enter__(self) -> "LoopbackCallbackServer":
        self.open()
        return self

    def __exit__(self, *_exc_info) -> None:
        self.close()

    def open(self) -> None:
        """Take the port; a callback arriving from now on waits to be read.

        Raises CallbackPortInUseError if the port is held or denied, and
        RuntimeError if it cannot be bound for another reason.
        """
        if self._listener is not None:
            return
        try:
            self._listener = _LoopbackListener((self._bind_host, self.port), BaseHTTPRequestHandler)
        except OSError as exc:
            message = f"Could not bind callback server to {self._bind_host}:{self.port}: {exc}"
            if exc.errno in (errno.EADDRINUSE, errno.EACCES):
                raise CallbackPortInUseError(
                    message, self.port, held_by_program=exc.errno == errno.EADDRINUSE
                ) from exc
            raise RuntimeError(message) from exc

    def close(self) -> None:
        """Give the port back. Safe to call twice."""
        listener, self._listener = self._listener, None
        if listener is not None:
            listener.server_close()

    def wait_for_callback(
        self, timeout: int = 180, tick_callback=None, expected_state: str | None = None
    ) -> OAuthCallbackPayload:
        """Block until an OAuth callback arrives or *timeout* seconds elapse.

        Takes the port first if :meth:`open` has not. The server is always
        closed before this method returns, whether or not a callback was
        received.

        *tick_callback* is called after each server poll cycle when provided.
        An InterruptedError raised by tick_callback propagates immediately.

        When *expected_state* is given, callbacks that do not carry exactly
        that ``state`` are answered with a 400 and ignored; the wait goes on
        until a matching callback arrives or the timeout elapses. Without it,
        the first request on the callback path ends the wait (the caller then
        validates the state itself).

        Raises RuntimeError if the port cannot be bound (see :meth:`open`).
        Raises TimeoutError on timeout.
        """
        payload = OAuthCallbackPayload()
        callback_event = threading.Event()
        callback_path = self.callback_path
        deadline = time.time() + max(1, int(timeout))

        class _Handler(BaseHTTPRequestHandler):
            def setup(self):
                # Bound every read by the remaining wait so an idle or slow
                # connection cannot stall the single-threaded listener.
                self.timeout = max(0.1, min(5.0, deadline - time.time()))
                super().setup()

            def log_message(self, format, *args):  # noqa: A003
                return  # suppress all HTTP logging (includes auth codes in query strings)

            def _send(self, status: int, body: str) -> None:
                data = body.encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):  # noqa: N802
                parsed = urlparse(self.path)
                if parsed.path != callback_path:
                    self._send(404, _HTML_NOT_FOUND)
                    return
                query = parse_qs(parsed.query)
                if expected_state is not None and (query.get("state") or [None])[0] != expected_state:
                    self._send(400, _HTML_ERROR)
                    return
                payload.code = (query.get("code") or [None])[0]
                payload.state = (query.get("state") or [None])[0]
                payload.error = (query.get("error") or [None])[0]
                payload.error_description = (
                    query.get("error_description") or [None]
                )[0]
                callback_event.set()
                if payload.error:
                    self._send(200, _HTML_ERROR)
                else:
                    self._send(200, _HTML_SUCCESS)

        self.open()
        server = self._listener
        server.RequestHandlerClass = _Handler
        try:
            server.timeout = 0.05
            while time.time() < deadline and not callback_event.is_set():
                server.handle_request()
                if tick_callback is not None:
                    try:
                        tick_callback()
                    except Exception as exc:
                        if isinstance(exc, InterruptedError):
                            raise
        finally:
            self.close()

        if not callback_event.is_set():
            raise TimeoutError("Timed out waiting for OAuth callback.")
        return payload
