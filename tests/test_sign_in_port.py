"""The port a browser sign-in answers on: taken before the browser opens, always given back.

Uses real sockets, because what is tested is the operating system's answer. CI
also runs this file on Windows, where address reuse means something else.
"""
from __future__ import annotations

import errno
import socket
import threading
import urllib.parse
import urllib.request

import pytest

from utils import inat_oauth, sporely_cloud_auth
from utils.oauth_loopback import CallbackPortInUseError, LoopbackCallbackServer


@pytest.fixture
def port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(params=["sporely", "inat"])
def sign_in(request, port, monkeypatch, tmp_path):
    """Call ``sign_in(open_browser, **kwargs)`` to run one provider's sign-in on *port*."""
    if request.param == "sporely":
        module = sporely_cloud_auth
        monkeypatch.setattr(module, "REDIRECT_URI", f"http://127.0.0.1:{port}/auth/callback")
        client = module.SporelyDesktopOAuthClient()
        monkeypatch.setattr(client, "exchange_code", lambda code, _verifier: code)
    else:
        module = inat_oauth
        client = module.INatOAuthClient(
            client_id="dummy-client-id",
            redirect_uri=f"http://localhost:{port}/callback",
            token_file=tmp_path / "tokens.json",
        )
        monkeypatch.setattr(client, "exchange_code_for_tokens", lambda code, _verifier: code)

    def run(open_browser, **kwargs):
        monkeypatch.setattr(module.webbrowser, "open", open_browser)
        return client.authorize(**{"timeout": 5, **kwargs})

    return run


def _assert_port_is_free(port: int) -> None:
    with LoopbackCallbackServer(f"http://127.0.0.1:{port}/callback"):
        pass


def _browser_that_signs_in(threads: list):
    """A browser that answers at once, before Sporely has begun to wait."""

    def open_browser(url, new=0):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
        callback = query["redirect_uri"][0].replace("localhost", "127.0.0.1")
        answer = urllib.parse.urlencode({"code": "the-code", "state": query["state"][0]})

        def get():
            urllib.request.urlopen(f"{callback}?{answer}", timeout=5).read()

        threads.append(threading.Thread(target=get, daemon=True))
        threads[-1].start()
        return True

    return open_browser


@pytest.mark.parametrize("reuse", [False, True], ids=["plain", "with address reuse"])
def test_a_port_held_by_another_program_stops_the_sign_in_before_the_browser(sign_in, port, reuse):
    opened = []
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as other_program:
        if reuse:
            other_program.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        other_program.bind(("127.0.0.1", port))
        other_program.listen(1)
        with pytest.raises(CallbackPortInUseError) as caught:
            sign_in(lambda *args, **_kwargs: opened.append(args) or True)
    assert caught.value.port == port
    assert caught.value.held_by_program
    assert opened == []


def test_a_port_the_system_denies_is_not_blamed_on_a_program(sign_in, port, monkeypatch):
    """Windows answers like this for a port it has reserved."""
    opened = []

    def denied(_listener):
        raise OSError(errno.EACCES, "access denied")

    monkeypatch.setattr("utils.oauth_loopback._LoopbackListener.server_bind", denied)
    with pytest.raises(CallbackPortInUseError) as caught:
        sign_in(lambda *args, **_kwargs: opened.append(args) or True)
    assert not caught.value.held_by_program
    assert opened == []


def test_a_second_sign_in_is_refused_while_the_first_waits(sign_in, port):
    opened = []
    with LoopbackCallbackServer(f"http://127.0.0.1:{port}/callback"):
        with pytest.raises(CallbackPortInUseError):
            sign_in(lambda *args, **_kwargs: opened.append(args) or True)
    assert opened == []


def test_the_port_is_held_while_the_browser_opens(sign_in, port):
    def open_browser(_url, new=0):
        with pytest.raises(CallbackPortInUseError):
            _assert_port_is_free(port)
        return False

    with pytest.raises(RuntimeError, match="browser"):
        sign_in(open_browser)


def test_the_port_is_free_after_a_sign_in_and_the_next_one_works(sign_in, port):
    for _ in range(2):  # the second must not trip over the first's closed connection
        threads: list[threading.Thread] = []
        assert sign_in(_browser_that_signs_in(threads)) == "the-code"
        threads[0].join(timeout=5)
        _assert_port_is_free(port)


def test_the_port_is_free_while_the_browser_still_holds_its_connection(port):
    server = LoopbackCallbackServer(f"http://127.0.0.1:{port}/callback")
    server.open()
    with socket.create_connection(("127.0.0.1", port), timeout=5) as browser:
        browser.sendall(b"GET /callback?code=c&state=s HTTP/1.1\r\nHost: localhost\r\n\r\n")
        assert server.wait_for_callback(timeout=5).code == "c"
        _assert_port_is_free(port)


def test_the_port_is_free_after_cancel(sign_in, port):
    def cancel():
        raise InterruptedError("cancelled")

    with pytest.raises(InterruptedError):
        sign_in(lambda *_args, **_kwargs: True, tick_callback=cancel)
    _assert_port_is_free(port)


def test_the_port_is_free_after_a_timeout(sign_in, port):
    with pytest.raises((TimeoutError, sporely_cloud_auth.OAuthError), match="[Tt]imed out"):
        sign_in(lambda *_args, **_kwargs: True, timeout=1)
    _assert_port_is_free(port)


@pytest.mark.parametrize("raises", [False, True], ids=["no browser", "browser error"])
def test_the_port_is_free_when_the_browser_does_not_open(sign_in, port, raises):
    def open_browser(*_args, **_kwargs):
        if raises:
            raise OSError("no browser")
        return False

    with pytest.raises((RuntimeError, OSError), match="browser"):
        sign_in(open_browser)
    _assert_port_is_free(port)
