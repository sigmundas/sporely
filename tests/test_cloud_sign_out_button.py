"""The Sporely Cloud Sign out button ends the session at Supabase (audit F09).

``_logout_cloud`` used to call ``SporelyCloudClient.clear_credentials()``,
which only clears local state. It now clears local credentials at once
(``begin_cloud_sign_out``), forgets the account everywhere, then ends the
session at Supabase on a background thread and tells the user when that
could not be done.

The real Preferanser and publishing dialog and the real background thread
and relay; only the network call ``revoke_cloud_sign_out_session`` (tested
in ``tests/test_cloud_sign_out_revocation.py``) and stored settings are
replaced.
"""
from __future__ import annotations

import os
import threading

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest

import ui.main_window as main_window
from tests.test_preferences_cloud_sync_controls import _build_settings_hub_dialog, qapp  # noqa: F401
from utils import cloud_sync


@pytest.fixture
def signed_in(monkeypatch, qapp):  # noqa: F811
    parent, hub = _build_settings_hub_dialog(monkeypatch, qapp)
    parent._update_corner_ui = lambda: None
    store = {
        "cloud_access_token": "access-A",
        "cloud_refresh_token": "refresh-A",
        "cloud_auth_method": "",
    }
    monkeypatch.setattr(cloud_sync, "get_app_settings", lambda: dict(store))
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "clear_credentials", staticmethod(store.clear))
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "from_stored_credentials", lambda: None)
    notices: list[tuple[str, str, str | None]] = []
    publishing = hub._artsobs_dialog
    publishing._show_cloud_notice = lambda text, tone="error", *, details=None: notices.append(
        (text, tone, details)
    )
    yield parent, hub, publishing, notices, store
    hub.deleteLater()
    parent.deleteLater()


def _revocation_returning(monkeypatch, outcome, *, gate: threading.Event | None = None):
    calls: list[tuple[str, object]] = []

    def fake_revoke(session):
        calls.append((threading.current_thread().name, session))
        if gate is not None:
            gate.wait(5)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    monkeypatch.setattr(cloud_sync, "revoke_cloud_sign_out_session", fake_revoke)
    return calls


def _wait_for_revocation(qtbot):
    qtbot.waitUntil(lambda: not main_window._PENDING_CLOUD_SIGN_OUTS, timeout=5000)


def _forgotten_everywhere(parent, hub, publishing, store):
    assert store == {}  # credentials (and cloud_user_email) cleared
    assert parent._cloud_client is None and hub._cloud_client is None
    assert publishing._cached_cloud_client() is None
    assert publishing.cloud_status_label.text() == "Not logged in"


def test_local_sign_out_is_immediate_and_revocation_runs_in_the_background(signed_in, monkeypatch, qtbot):
    parent, hub, publishing, notices, store = signed_in
    gate = threading.Event()
    calls = _revocation_returning(monkeypatch, cloud_sync.CloudSignOutResult(status="revoked"), gate=gate)

    publishing._logout_cloud()

    # The request is still held, yet this device is already signed out.
    _forgotten_everywhere(parent, hub, publishing, store)
    gate.set()
    _wait_for_revocation(qtbot)
    assert len(calls) == 1
    thread_name, session = calls[0]
    assert thread_name != threading.main_thread().name
    assert (session.access_token, session.refresh_token) == ("access-A", "refresh-A")
    assert "access-A" not in repr(session)
    assert notices == []


def test_a_failed_revocation_warns_after_signing_out(signed_in, monkeypatch, qtbot):
    parent, hub, publishing, notices, store = signed_in
    _revocation_returning(
        monkeypatch,
        cloud_sync.CloudSignOutResult(status="failed", message="Could not reach Sporely Cloud (ConnectionError)."),
    )

    publishing._logout_cloud()
    _wait_for_revocation(qtbot)

    _forgotten_everywhere(parent, hub, publishing, store)
    assert len(notices) == 1
    text, tone, details = notices[0]
    assert tone == "warning"
    assert "did not confirm" in text
    assert details == "Could not reach Sporely Cloud (ConnectionError)."


def test_an_error_in_the_background_is_reported_as_failed(signed_in, monkeypatch, qtbot):
    _parent, _hub, publishing, notices, _store = signed_in
    _revocation_returning(monkeypatch, RuntimeError("boom with secret-ish text"))

    publishing._logout_cloud()
    _wait_for_revocation(qtbot)

    assert [(tone, details) for _text, tone, details in notices] == [
        ("warning", "Could not end the session (RuntimeError).")
    ]


def test_a_browser_sign_in_says_it_was_not_ended_remotely(signed_in, monkeypatch, qtbot):
    parent, hub, publishing, notices, store = signed_in
    _revocation_returning(monkeypatch, cloud_sync.CloudSignOutResult(status="not_supported", message="x"))

    publishing._logout_cloud()
    _wait_for_revocation(qtbot)

    _forgotten_everywhere(parent, hub, publishing, store)
    assert [(tone, "cannot be ended from the desktop app" in text) for text, tone, _ in notices] == [("info", True)]


def test_nothing_stored_signs_out_quietly(signed_in, monkeypatch, qtbot):
    parent, hub, publishing, notices, store = signed_in
    _revocation_returning(monkeypatch, cloud_sync.CloudSignOutResult(status="no_session"))

    publishing._logout_cloud()
    _wait_for_revocation(qtbot)

    _forgotten_everywhere(parent, hub, publishing, store)
    assert notices == []


def test_a_result_for_a_closed_dialog_is_dropped(signed_in, monkeypatch, qtbot):
    _parent, hub, publishing, notices, _store = signed_in
    gate = threading.Event()
    _revocation_returning(monkeypatch, cloud_sync.CloudSignOutResult(status="failed", message="x"), gate=gate)

    publishing._logout_cloud()
    hub.close()
    publishing.deleteLater()
    qtbot.waitUntil(lambda: _is_deleted(publishing), timeout=2000)
    gate.set()
    _wait_for_revocation(qtbot)

    assert notices == []


def _is_deleted(obj) -> bool:
    import shiboken6

    return not shiboken6.isValid(obj)


def test_begin_clears_local_credentials_before_any_request(monkeypatch):
    store = {"cloud_access_token": "a", "cloud_refresh_token": "r", "cloud_auth_method": "oauth"}
    monkeypatch.setattr(cloud_sync, "get_app_settings", lambda: dict(store))
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "clear_credentials", staticmethod(store.clear))
    monkeypatch.setattr(cloud_sync.requests, "request", lambda *a, **k: pytest.fail("no request expected"))

    session = cloud_sync.begin_cloud_sign_out()

    assert store == {}
    assert (session.access_token, session.refresh_token, session.auth_method) == ("a", "r", "oauth")


def test_a_ui_refresh_error_still_ends_the_session(signed_in, monkeypatch, qtbot):
    _parent, _hub, publishing, _notices, store = signed_in
    calls = _revocation_returning(monkeypatch, cloud_sync.CloudSignOutResult(status="revoked"))

    def broken_refresh():
        raise RuntimeError("database is locked")

    publishing._finish_cloud_logout = broken_refresh
    with pytest.raises(RuntimeError):
        publishing._logout_cloud()
    _wait_for_revocation(qtbot)

    assert store == {}
    assert len(calls) == 1


def test_quitting_waits_briefly_for_a_running_revocation(signed_in, monkeypatch, qtbot):
    _parent, _hub, publishing, _notices, _store = signed_in
    gate = threading.Event()
    _revocation_returning(monkeypatch, cloud_sync.CloudSignOutResult(status="revoked"), gate=gate)

    publishing._logout_cloud()
    threading.Timer(0.2, gate.set).start()
    main_window._wait_for_pending_cloud_sign_outs(3.0)

    relays = list(main_window._PENDING_CLOUD_SIGN_OUTS)
    assert all(not relay.thread_ref.is_alive() for relay in relays)
    _wait_for_revocation(qtbot)
