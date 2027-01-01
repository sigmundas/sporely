"""Desktop client activity reporting (utils/client_activity).

Payload, the per-account daily suppression, account switches, local-only
use, best-effort failure handling, and the sync-worker and pull-only wiring.
"""
from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest

from utils import client_activity, cloud_sync
from utils.cloud_sync_impl.pull_only import _PULL_ONLY_BLOCKED_CLIENT_METHODS


class _Client:
    """A cloud client that records ``record_client_activity`` calls."""

    def __init__(self, user_id: str = "user-a", fail: Exception | None = None):
        self.user_id = user_id
        self.fail = fail
        self.calls: list[tuple[str, str | None]] = []

    def record_client_activity(self, client: str, app_version: str | None):
        self.calls.append((client, app_version))
        if self.fail is not None:
            raise self.fail
        return None


@pytest.fixture(autouse=True)
def stored(monkeypatch):
    """The profile's stored session: which account is signed in (None: none)."""
    client_activity._reset_for_tests()
    monkeypatch.setattr(cloud_sync, "_CLOUD_SYNC_SOURCE_APP_VERSION", "1.1.0")
    monkeypatch.setattr(client_activity, "_utc_today", lambda: "2026-12-18")
    session = {"user_id": "user-a"}
    monkeypatch.setattr(
        cloud_sync,
        "_read_current_cloud_session_settings",
        lambda: ("access", session["user_id"], "refresh") if session["user_id"] else (None, None, None),
    )
    yield session
    client_activity._reset_for_tests()


# ── Payload ────────────────────────────────────────────────────────────────


def test_report_sends_desktop_app_and_the_running_version():
    client = _Client()
    assert client_activity.report_client_activity(client, "startup") is True
    assert client.calls == [("desktop_app", "1.1.0")]


def test_client_method_posts_the_rpc_payload(monkeypatch):
    sent: list[tuple[str, dict]] = []
    client = cloud_sync.SporelyCloudClient(access_token="t", user_id="user-a", refresh_token=None)
    monkeypatch.setattr(client, "_rpc", lambda name, body=None, *, write: sent.append((name, body, write)))
    client.record_client_activity("desktop_app", "1.1.0")
    assert sent == [("record_client_activity", {"p_client": "desktop_app", "p_app_version": "1.1.0"},
                     "account.client_activity")]


def test_rpc_goes_through_the_write_path_and_respects_an_upload_refusal(monkeypatch):
    """The write path checks the client's upload-refusal latch first."""
    client = cloud_sync.SporelyCloudClient(access_token="t", user_id="user-a", refresh_token=None)
    requests_sent: list = []
    monkeypatch.setattr(client, "_request_with_refresh", lambda *a, **k: requests_sent.append(a))
    class _Refusal:
        hint = "upgrade_required"

        def __str__(self):
            return "refused"

    client._upload_refusal = _Refusal()
    assert client_activity.report_client_activity(client, "sync") is False
    assert requests_sent == []


def test_long_version_is_cut_to_the_server_limit(monkeypatch):
    monkeypatch.setattr(cloud_sync, "_CLOUD_SYNC_SOURCE_APP_VERSION", "1.1.0-" + "x" * 40)
    client = _Client()
    client_activity.report_client_activity(client, "startup")
    assert len(client.calls[0][1]) == 32


def test_unknown_version_is_sent_as_null(monkeypatch):
    monkeypatch.setattr(cloud_sync, "_CLOUD_SYNC_SOURCE_APP_VERSION", None)
    client = _Client()
    client_activity.report_client_activity(client, "startup")
    assert client.calls == [("desktop_app", None)]


# ── Duplicate suppression ──────────────────────────────────────────────────


def test_sync_reports_at_most_once_per_account_and_utc_day(monkeypatch):
    client = _Client()
    assert client_activity.report_client_activity(client, "sync") is True
    assert client_activity.report_client_activity(client, "sync") is False
    assert len(client.calls) == 1
    monkeypatch.setattr(client_activity, "_utc_today", lambda: "2026-12-19")
    assert client_activity.report_client_activity(client, "sync") is True
    assert len(client.calls) == 2


def test_a_startup_report_covers_the_first_sync_of_the_day():
    client = _Client()
    client_activity.report_client_activity(client, "startup")
    client_activity.report_client_activity(client, "sync")
    assert len(client.calls) == 1


def test_sign_in_always_reports():
    client = _Client()
    client_activity.report_client_activity(client, "sync")
    client_activity.report_client_activity(client, "sign_in")
    assert len(client.calls) == 2


def test_a_new_app_version_reports_again_the_same_day(monkeypatch):
    client = _Client()
    client_activity.report_client_activity(client, "sync")
    monkeypatch.setattr(cloud_sync, "_CLOUD_SYNC_SOURCE_APP_VERSION", "1.1.1")
    client_activity.report_client_activity(client, "sync")
    assert client.calls == [("desktop_app", "1.1.0"), ("desktop_app", "1.1.1")]


def _slow_client():
    entered = threading.Event()
    release = threading.Event()

    class _Slow(_Client):
        def record_client_activity(self, client, app_version):
            if not entered.is_set():
                entered.set()
                release.wait(5)
            return super().record_client_activity(client, app_version)

    return _Slow(), entered, release


def test_a_report_in_flight_suppresses_a_concurrent_sync_report():
    client, entered, release = _slow_client()
    thread = client_activity.report_client_activity_in_background(client, "startup")
    assert entered.wait(5)
    assert client_activity.report_client_activity(client, "sync") is False
    release.set()
    thread.join(5)
    assert len(client.calls) == 1


def test_a_sign_in_is_sent_even_while_an_earlier_report_is_in_flight():
    """Codex: a failing startup report must not swallow the sign-in report."""
    client, entered, release = _slow_client()
    thread = client_activity.report_client_activity_in_background(client, "startup")
    assert entered.wait(5)
    assert client_activity.report_client_activity(client, "sign_in") is True
    release.set()
    thread.join(5)
    assert len(client.calls) == 2


def test_a_report_crossing_utc_midnight_counts_for_the_new_day(monkeypatch):
    clock = {"day": "2026-12-18"}
    monkeypatch.setattr(client_activity, "_utc_today", lambda: clock["day"])

    class _AcrossMidnight(_Client):
        def record_client_activity(self, client, app_version):
            clock["day"] = "2026-12-19"  # sent before midnight, run after it
            return super().record_client_activity(client, app_version)

    client = _AcrossMidnight()
    client_activity.report_client_activity(client, "startup")
    assert client_activity.report_client_activity(client, "sync") is False
    assert len(client.calls) == 1


# ── Account switching ──────────────────────────────────────────────────────


def test_each_account_is_reported_and_suppressed_on_its_own(stored):
    first, second = _Client("user-a"), _Client("user-b")
    client_activity.report_client_activity(first, "sync")
    # Sign out of A, sign in to B: B's sign-in and its first sync report once.
    stored["user_id"] = "user-b"
    client_activity.report_client_activity(second, "sign_in")
    client_activity.report_client_activity(second, "sync")
    # Back to A the same day: the sign-in reports, a sync after it does not.
    stored["user_id"] = "user-a"
    client_activity.report_client_activity(first, "sign_in")
    client_activity.report_client_activity(first, "sync")
    assert len(first.calls) == 2
    assert len(second.calls) == 1


@pytest.mark.parametrize("now_signed_in", [None, "user-b"])
def test_a_report_queued_before_sign_out_or_a_switch_is_dropped(stored, now_signed_in):
    """Codex: a queued report must not use the old account's token."""
    client = _Client("user-a")
    stored["user_id"] = now_signed_in
    assert client_activity.report_client_activity(client, "sync") is False
    assert client.calls == []


# ── Local-only use ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("client", [None, SimpleNamespace(), _Client(user_id="")])
def test_no_account_sends_nothing(client):
    assert client_activity.report_client_activity(client, "sync") is False
    assert client_activity.report_client_activity_in_background(client, "sign_in") is None
    if isinstance(client, _Client):
        assert client.calls == []


def test_startup_without_a_stored_session_sends_nothing():
    thread = client_activity.report_stored_session_in_background("startup", client_factory=lambda: None)
    thread.join(5)
    assert not thread.is_alive()


def test_startup_with_a_stored_session_reports_off_the_calling_thread():
    client = _Client()
    seen: list[str] = []

    def factory():
        seen.append(threading.current_thread().name)
        return client

    thread = client_activity.report_stored_session_in_background("startup", client_factory=factory)
    thread.join(5)
    assert seen == ["client-activity-startup"]
    assert client.calls == [("desktop_app", "1.1.0")]


# ── Failures are best effort ───────────────────────────────────────────────


def test_rpc_failure_never_raises_and_is_retried_at_the_next_sync():
    client = _Client(fail=cloud_sync.CloudSyncError("RPC record_client_activity: 500"))
    assert client_activity.report_client_activity(client, "sync") is False
    client.fail = None
    assert client_activity.report_client_activity(client, "sync") is True
    assert len(client.calls) == 2


def test_failure_loading_the_stored_session_never_raises():
    def factory():
        raise cloud_sync.CloudSyncError("refresh failed")

    thread = client_activity.report_stored_session_in_background("startup", client_factory=factory)
    thread.join(5)
    assert not thread.is_alive()


def test_unknown_trigger_is_refused_without_a_request():
    client = _Client()
    assert client_activity.report_client_activity(client, "visibility") is False
    assert client.calls == []


# ── Download from Cloud and the sync worker ────────────────────────────────


def test_pull_only_mode_blocks_the_activity_write():
    assert "record_client_activity" in _PULL_ONLY_BLOCKED_CLIENT_METHODS


@pytest.mark.parametrize("pull_only,expected", [(False, ["sync"]), (True, [])])
def test_sync_worker_reports_after_sync_but_not_for_download_only(monkeypatch, qapp, pull_only, expected):
    from ui import observations_tab

    fake_client = SimpleNamespace(user_id="user-123")
    triggers: list[str] = []
    monkeypatch.setattr(observations_tab.SporelyCloudClient, "from_stored_credentials", lambda: fake_client)
    monkeypatch.setattr(observations_tab, "sync_all", lambda *a, **k: {"pushed": 0, "pulled": 0, "errors": []})
    monkeypatch.setattr(
        observations_tab,
        "report_client_activity_in_background",
        lambda client, trigger: triggers.append(trigger) if client is fake_client else None,
    )
    results: list[dict] = []
    worker = observations_tab._CloudAutoSyncWorker(pull_only=pull_only, sync_images=False)
    worker.sync_finished.connect(results.append)
    worker.run()
    assert triggers == expected
    assert results and results[0]["errors"] == []


def test_sync_worker_finishes_when_the_report_cannot_start(monkeypatch, qapp):
    from ui import observations_tab

    monkeypatch.setattr(
        observations_tab.SporelyCloudClient, "from_stored_credentials", lambda: SimpleNamespace(user_id="u")
    )
    monkeypatch.setattr(observations_tab, "sync_all", lambda *a, **k: {"pushed": 0, "pulled": 0, "errors": []})

    def boom(client, trigger):
        raise RuntimeError("no threads")

    monkeypatch.setattr(observations_tab, "report_client_activity_in_background", boom)
    results: list[dict] = []
    errors: list[str] = []
    worker = observations_tab._CloudAutoSyncWorker(sync_images=False)
    worker.sync_finished.connect(results.append)
    worker.error.connect(errors.append)
    worker.run()
    assert errors == [] and len(results) == 1


def test_sync_worker_without_a_session_sends_nothing(monkeypatch, qapp):
    from ui import observations_tab

    monkeypatch.setattr(observations_tab.SporelyCloudClient, "from_stored_credentials", lambda: None)
    monkeypatch.setattr(observations_tab, "get_app_settings", lambda: {})
    triggers: list[str] = []
    monkeypatch.setattr(
        observations_tab, "report_client_activity_in_background", lambda c, t: triggers.append(t)
    )
    observations_tab._CloudAutoSyncWorker().run()
    assert triggers == []


# ── Sign-in (and account switch) in the real publishing dialog ─────────────

from tests.test_preferences_cloud_hooks import signed_in  # noqa: E402,F401
from tests.test_preferences_cloud_sync_controls import qapp  # noqa: E402,F401,F811


def _new_account(hub, user_id: str):
    client = SimpleNamespace(**dict(hub._cloud_client.__dict__))
    client.user_id = user_id
    client.save_credentials = lambda **_kwargs: None
    client.fetch_current_user_info = lambda: {"email": "new@example.com"}
    return client


def test_signing_in_to_another_account_reports_for_that_account(signed_in, monkeypatch):  # noqa: F811
    _parent, hub, _corner = signed_in
    monkeypatch.setattr(cloud_sync, "ensure_database_linked_to_cloud_user", lambda _client: None)
    reported: list[tuple[str, str]] = []
    monkeypatch.setattr(
        client_activity,
        "report_client_activity_in_background",
        lambda client, trigger: reported.append((client.user_id, trigger)),
    )
    hub._artsobs_dialog._on_cloud_login_success(_new_account(hub, "user-456"), "new@example.com")
    assert reported == [("user-456", "sign_in")]


def test_a_refused_sign_in_reports_nothing(signed_in, monkeypatch):  # noqa: F811
    _parent, hub, _corner = signed_in

    def mismatch(_client):
        raise cloud_sync.AccountMismatchError(cloud_sync.ACCOUNT_MISMATCH_MESSAGE)

    monkeypatch.setattr(cloud_sync, "ensure_database_linked_to_cloud_user", mismatch)
    monkeypatch.setattr(hub._artsobs_dialog, "_show_cloud_notice", lambda *a, **k: None)
    reported: list = []
    monkeypatch.setattr(
        client_activity, "report_client_activity_in_background", lambda c, t: reported.append(t)
    )
    hub._artsobs_dialog._on_cloud_login_success(_new_account(hub, "user-456"), "new@example.com")
    assert reported == []
