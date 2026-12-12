from __future__ import annotations

import json
import os
from types import MethodType, SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PySide6.QtWidgets import QApplication, QWidget, QCheckBox, QLineEdit
from PySide6.QtWidgets import QPlainTextEdit
from PySide6.QtCore import QObject, QPoint, Signal

import ui.main_window as main_window
import utils.cloud_sync as cloud_sync


@pytest.fixture(scope="module")
def qapp():
    app = QApplication.instance()
    if app is None:
        app = QApplication([])
    return app


class _StubDatabaseSettingsDialog(QWidget):
    microscopeTagsChanged = Signal()

    def __init__(self, parent=None):
        super().__init__(parent)


class _FakeMainWindow(QWidget):
    def __init__(self, *, running: bool = False):
        super().__init__()
        self.observations_tab = SimpleNamespace(_cloud_sync_worker=None)
        self._running = bool(running)
        self.start_calls: list[dict] = []

    def start_cloud_sync(
        self,
        *,
        show_status: bool,
        run_refresh_flow: bool,
        sync_images: bool = True,
        materialize_remote_images: bool,
        full_pull: bool,
        pull_only: bool = False,
    ) -> bool:
        self.start_calls.append(
            {
                "show_status": bool(show_status),
                "run_refresh_flow": bool(run_refresh_flow),
                "sync_images": bool(sync_images),
                "materialize_remote_images": bool(materialize_remote_images),
                "full_pull": bool(full_pull),
                "pull_only": bool(pull_only),
            }
        )
        self._running = True
        return True

    def is_cloud_sync_running(self) -> bool:
        return self._running

    def _update_corner_ui(self) -> None:
        return None


def _build_settings_hub_dialog(
    monkeypatch,
    qapp,
    *,
    app_settings: dict | None = None,
    client=None,
    running: bool = False,
    set_setting_sink: list[tuple[str, object]] | None = None,
    uploaders: list | None = None,
    patch_controls: bool = True,
):
    default_client = {
        "user_id": "user-123",
        "fetch_current_user_info": lambda: {"email": "sigmund.as@gmail.com"},
        "fetch_profile": lambda: {
            "username": "sigmundas",
            "display_name": "Sigmundas",
            "bio": "",
            "avatar_url": "",
        },
        "fetch_cloud_plan_profile": lambda: {"cloud_plan": "free", "is_pro": False},
        "count_remote_privacy_slots": lambda: 1,
        "list_remote_observations": lambda: [
            {"visibility": "private", "location_precision": "exact"},
            {"visibility": "public", "location_precision": "exact"},
        ],
    }
    fake_client = SimpleNamespace(**default_client)
    if client is not None:
        fake_client.__dict__.update(getattr(client, "__dict__", {}))
    fake_parent = _FakeMainWindow(running=running)

    monkeypatch.setattr(main_window, "DatabaseSettingsDialog", _StubDatabaseSettingsDialog)
    monkeypatch.setattr(main_window.SettingsDB, "get_profile", lambda: {
        "username": "",
        "name": "",
        "email": "",
        "bio": "",
        "avatar_url": "",
    })
    monkeypatch.setattr(main_window.SettingsDB, "get_setting", lambda key, default=None: default)
    if set_setting_sink is None:
        monkeypatch.setattr(main_window.SettingsDB, "set_setting", lambda *args, **kwargs: None)
    else:
        monkeypatch.setattr(
            main_window.SettingsDB,
            "set_setting",
            lambda key, value: set_setting_sink.append((str(key), value)),
        )
    monkeypatch.setattr(main_window.SettingsDB, "set_profile", lambda *args, **kwargs: None)
    monkeypatch.setattr(main_window, "get_app_settings", lambda: dict(app_settings or {}))
    monkeypatch.setattr(main_window.ArtsobservasjonerSettingsDialog, "_update_status", lambda self: None)
    if patch_controls:
        monkeypatch.setattr(main_window.ArtsobservasjonerSettingsDialog, "_update_controls", lambda self: None)
    monkeypatch.setattr("utils.artsobs_uploaders.list_uploaders", lambda: list(uploaders or []))
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "from_stored_credentials", lambda: fake_client)

    dialog = main_window.SettingsHubDialog(fake_parent)
    fake_parent._cloud_client = fake_client
    dialog._cloud_client = fake_client
    if hasattr(dialog, "_artsobs_dialog") and dialog._artsobs_dialog is not None:
        dialog._artsobs_dialog._cloud_client = fake_client
    dialog.show()
    qapp.processEvents()
    dialog.refresh_cloud_sync_status()
    qapp.processEvents()
    return fake_parent, dialog


def _auth_refresh_failure():
    try:
        raise cloud_sync.CloudSyncError("GET https://example.test/rest/v1/profiles status=401: auth refresh failed")
    except cloud_sync.CloudSyncError as cause:
        try:
            raise cloud_sync.CloudTemporarilyUnavailableError(
                "Supabase/cloud sync is temporarily unavailable; local data was not overwritten."
            ) from cause
        except cloud_sync.CloudTemporarilyUnavailableError as error:
            return error


def test_online_settings_artportalen_status_uses_cached_session_without_keyring(
    monkeypatch,
    tmp_path,
):
    from utils import artportalen_auth

    monkeypatch.setattr(
        artportalen_auth,
        "has_saved_login",
        lambda: pytest.fail("opening settings must not read a saved password"),
    )
    monkeypatch.setattr(
        artportalen_auth.ArtportalenAuth,
        "load_cookies",
        lambda self: {"session": "cached"},
    )
    dialog = SimpleNamespace(
        _uploaders=[SimpleNamespace(key="artportalen")],
        cookies_file=tmp_path / "artsobservasjoner_cookies.json",
        _target_status={},
    )

    main_window.ArtsobservasjonerSettingsDialog._refresh_target_status(dialog)

    assert dialog._target_status == {"artportalen": True}


def test_remove_saved_passwords_clears_all_keyring_services_but_keeps_sessions(monkeypatch):
    from utils import artportalen_auth, artsobservasjoner_auto_login

    calls: list[str] = []
    monkeypatch.setattr(
        main_window.QMessageBox,
        "question",
        lambda *args, **kwargs: main_window.QMessageBox.Yes,
    )
    monkeypatch.setattr(
        main_window.QMessageBox,
        "information",
        lambda *args, **kwargs: calls.append("information"),
    )
    monkeypatch.setattr(
        main_window.QMessageBox,
        "warning",
        lambda *args, **kwargs: calls.append("warning"),
    )
    monkeypatch.setattr(
        artsobservasjoner_auto_login,
        "clear_saved_web_credentials",
        lambda: calls.append("artsobservasjoner") or [],
    )
    monkeypatch.setattr(
        artportalen_auth,
        "clear_saved_credentials",
        lambda: calls.append("artportalen") or [],
    )
    monkeypatch.setattr(
        cloud_sync,
        "clear_saved_cloud_password",
        lambda: calls.append("cloud") or [],
    )
    dialog = SimpleNamespace(
        tr=lambda text: text,
        _update_status=lambda: calls.append("status"),
        _update_controls=lambda: calls.append("controls"),
        _show_notice=lambda text, tone="error", details=None: calls.append(f"notice:{tone}"),
    )

    main_window.ArtsobservasjonerSettingsDialog._remove_saved_passwords(dialog)

    assert calls == [
        "artsobservasjoner",
        "artportalen",
        "cloud",
        "status",
        "controls",
        "notice:success",
    ]


def test_profile_cloud_controls_expose_sync_actions(monkeypatch, qapp):
    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp)

    assert dialog.cloud_sync_now_button.text() == "Sync now"
    assert dialog.cloud_sync_log_button.text() == "Sync log"
    assert dialog._hub_cancel_button.text() == "Cancel"
    assert dialog._hub_save_button.text() == "Save"
    assert dialog.cloud_sync_now_button.isEnabled() is True
    assert dialog.cloud_sync_log_button.isEnabled() is True
    assert not hasattr(dialog, "cloud_sync_summary_label")
    assert not hasattr(dialog, "cloud_offline_media_button")
    assert not hasattr(dialog, "cloud_repair_calibration_conflicts_button")
    assert dialog._artsobs_dialog._cloud_section.objectName() == "sectionCard"
    assert dialog.cloud_sync_group.objectName() == "sectionCard"
    cloud_card = dialog._artsobs_dialog
    assert cloud_card.cloud_status_label.text() == "Signed in as: sigmund.as@gmail.com"
    assert cloud_card.cloud_plan_label.text() == "Plan: Free"
    assert cloud_card.cloud_privacy_slots_label.text() == "Private/fuzzed slots: 1 used of 20 (19 available)"
    assert cloud_card.cloud_upgrade_label.isVisible() is True
    assert "sporely.no" in cloud_card.cloud_upgrade_label.text()
    login_x = cloud_card.cloud_login_button.mapTo(cloud_card, QPoint(0, 0)).x()
    status_x = cloud_card.cloud_status_label.mapTo(cloud_card, QPoint(0, 0)).x()
    selector_x = cloud_card.cloud_sharing_selector.mapTo(cloud_card, QPoint(0, 0)).x()
    assert abs(login_x - selector_x) <= 1
    assert abs(status_x - selector_x) <= 1

    label_texts = {label.text() for label in dialog.findChildren(main_window.QLabel)}
    assert "Default sharing" in label_texts
    assert "Default sharing:" not in label_texts
    assert "Cloud sign-in" in label_texts

    checkbox_texts = {checkbox.text() for checkbox in dialog.findChildren(QCheckBox)}
    assert "Upload desktop images to cloud" not in checkbox_texts
    assert "Download cloud images to this device" not in checkbox_texts

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_sign_in_buttons_follow_cached_login_state(monkeypatch, qapp):
    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, patch_controls=False)
    cloud_card = dialog._artsobs_dialog

    cloud_card._update_cloud_controls()

    assert cloud_card.cloud_status_label.text() == "Signed in as: sigmund.as@gmail.com"
    assert cloud_card.cloud_login_button.isEnabled() is False
    assert cloud_card.cloud_logout_button.isEnabled() is True

    dialog.deleteLater()
    parent.deleteLater()


def _sign_out_settings_hub(monkeypatch, parent, dialog) -> None:
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "from_stored_credentials", lambda: None)
    parent._cloud_client = None
    dialog._cloud_client = None
    dialog._artsobs_dialog._cloud_client = None


def test_profile_cloud_signed_out_offers_browser_sign_in_only(monkeypatch, qapp):
    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, patch_controls=False)
    cloud_card = dialog._artsobs_dialog
    _sign_out_settings_hub(monkeypatch, parent, dialog)

    cloud_card._update_cloud_controls()

    assert cloud_card.cloud_status_label.text() == "Not logged in"
    assert cloud_card.cloud_login_button.text() == "Log in"
    assert cloud_card.cloud_login_button.isEnabled() is True
    assert cloud_card.cloud_logout_button.isEnabled() is False
    # Sign-in happens in the browser: the cloud section asks for no password.
    password_fields = [
        field
        for field in cloud_card._cloud_section.findChildren(QLineEdit)
        if field.echoMode() != QLineEdit.EchoMode.Normal
    ]
    assert password_fields == []

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_log_in_starts_browser_sign_in_and_closing_the_wait_cancels_it(monkeypatch, qapp):
    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, patch_controls=False)
    cloud_card = dialog._artsobs_dialog
    _sign_out_settings_hub(monkeypatch, parent, dialog)
    cloud_card._update_cloud_controls()

    workers: list = []

    class _FakeLoginWorker(QObject):
        ok = Signal(object)
        fail = Signal(str)
        finished = Signal()

        def __init__(self, parent=None):
            super().__init__(parent)
            self.started = False
            self.cancelled = False
            workers.append(self)

        def start(self):
            self.started = True

        def cancel(self):
            self.cancelled = True

    seen_while_waiting: dict[str, object] = {}

    def _close_waiting_dialog(waiting_dialog):
        # The user closes the "Waiting for browser sign-in" dialog.
        seen_while_waiting["button_text"] = cloud_card.cloud_login_button.text()
        seen_while_waiting["button_enabled"] = cloud_card.cloud_login_button.isEnabled()
        seen_while_waiting["worker_started"] = bool(workers and workers[0].started)
        waiting_dialog.reject()
        return 0

    monkeypatch.setattr(main_window, "_CloudOAuthLoginWorker", _FakeLoginWorker)
    monkeypatch.setattr(main_window.QDialog, "exec", _close_waiting_dialog)

    cloud_card.cloud_login_button.click()

    assert len(workers) == 1
    assert seen_while_waiting == {
        "button_text": "Signing in...",
        "button_enabled": False,
        "worker_started": True,
    }
    assert workers[0].cancelled is True

    # A second click while that worker is still winding down starts nothing new.
    cloud_card._open_cloud_login()
    assert len(workers) == 1

    workers[0].finished.emit()
    assert cloud_card._cloud_login_worker is None
    assert cloud_card.cloud_login_button.text() == "Log in"
    assert cloud_card.cloud_login_button.isEnabled() is True

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_uploader_login_buttons_follow_selected_target_state(monkeypatch, qapp):
    uploaders = [SimpleNamespace(key="web", label="Artsobservasjoner")]
    parent, dialog = _build_settings_hub_dialog(
        monkeypatch,
        qapp,
        uploaders=uploaders,
        patch_controls=False,
    )
    artsobs_dialog = dialog._artsobs_dialog

    artsobs_dialog._target_status = {"web": True}
    artsobs_dialog._update_controls()

    assert artsobs_dialog.login_button.isEnabled() is False
    assert artsobs_dialog.logout_button.isEnabled() is True

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_controls_hide_privacy_slot_count_for_pro(monkeypatch, qapp):
    pro_client = SimpleNamespace(
        user_id="user-123",
        fetch_current_user_info=lambda: {"email": "sigmund.as@gmail.com"},
        fetch_profile=lambda: {
            "username": "sigmundas",
            "display_name": "Sigmundas",
            "bio": "",
            "avatar_url": "",
        },
        fetch_cloud_plan_profile=lambda: {"cloud_plan": "pro", "is_pro": True},
        count_remote_privacy_slots=lambda: 1,
        list_remote_observations=lambda: [
            {"visibility": "private", "location_precision": "fuzzed"},
            {"visibility": "friends", "location_precision": "exact"},
        ],
    )

    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, client=pro_client)
    cloud_card = dialog._artsobs_dialog

    assert cloud_card.cloud_plan_label.text() == "Plan: Pro"
    assert cloud_card.cloud_privacy_slots_label.isVisible() is False
    assert cloud_card.cloud_privacy_slots_label.text() == ""
    assert cloud_card.cloud_upgrade_label.isVisible() is False

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_controls_show_plan_even_when_privacy_count_fails(monkeypatch, qapp):
    failing_client = SimpleNamespace(
        user_id="user-123",
        fetch_current_user_info=lambda: {"email": "sigmund.as@gmail.com"},
        fetch_profile=lambda: {
            "username": "sigmundas",
            "display_name": "Sigmundas",
            "bio": "",
            "avatar_url": "",
        },
        fetch_cloud_plan_profile=lambda: {
            "cloud_plan": "pro",
            "is_pro": True,
            "storage_quota_bytes": None,
            "full_res_storage_enabled": False,
        },
        count_remote_privacy_slots=lambda: (_ for _ in ()).throw(
            cloud_sync.CloudSyncError('GET observations?user_id=eq.user-123 status=503: {"message":"Service Unavailable"}')
        ),
        list_remote_observations=lambda: [],
    )

    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, client=failing_client)
    cloud_card = dialog._artsobs_dialog

    assert cloud_card.cloud_plan_label.text() == "Plan: Pro"
    assert cloud_card.cloud_plan_label.toolTip() == ""
    assert cloud_card.cloud_privacy_slots_label.isVisible() is False
    assert cloud_card.cloud_privacy_slots_label.text() == ""

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_controls_show_private_slot_error_for_free_plan(monkeypatch, qapp):
    failing_client = SimpleNamespace(
        user_id="user-123",
        fetch_current_user_info=lambda: {"email": "sigmund.as@gmail.com"},
        fetch_profile=lambda: {
            "username": "sigmundas",
            "display_name": "Sigmundas",
            "bio": "",
            "avatar_url": "",
        },
        fetch_cloud_plan_profile=lambda: {
            "cloud_plan": "free",
            "is_pro": False,
            "storage_quota_bytes": 20_000_000,
            "full_res_storage_enabled": False,
        },
        count_remote_privacy_slots=lambda: (_ for _ in ()).throw(
            cloud_sync.CloudSyncError('GET observations?user_id=eq.user-123 status=503: {"message":"Service Unavailable"}')
        ),
        list_remote_observations=lambda: [],
    )

    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, client=failing_client)
    cloud_card = dialog._artsobs_dialog

    assert cloud_card.cloud_plan_label.text() == "Plan: Free"
    assert cloud_card.cloud_plan_label.toolTip() == ""
    assert cloud_card.cloud_privacy_slots_label.isVisible() is True
    assert cloud_card.cloud_privacy_slots_label.text() == "Private/fuzzed slots: unavailable"
    assert "Service Unavailable" in cloud_card.cloud_privacy_slots_label.toolTip()
    assert "status=503" in cloud_card.cloud_privacy_slots_label.toolTip()
    assert cloud_card.cloud_upgrade_label.isVisible() is True

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_avatar_url_triggers_avatar_fetch(monkeypatch, qapp):
    avatar_calls: list[str] = []

    fake_client = SimpleNamespace(
        user_id="user-123",
        fetch_current_user_info=lambda: {"email": "sigmund.as@gmail.com"},
        fetch_profile=lambda: {
            "username": "sigmundas",
            "display_name": "Sigmundas",
            "bio": "",
            "avatar_url": "https://example.com/avatar.jpg",
        },
    )

    monkeypatch.setattr(
        main_window.SettingsHubDialog,
        "_fetch_and_set_profile_avatar",
        lambda self, avatar_url: avatar_calls.append(str(avatar_url)),
    )

    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, client=fake_client)

    assert avatar_calls == ["https://example.com/avatar.jpg"]

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_controls_show_last_status_and_details(monkeypatch, qapp):
    app_settings = {
        "cloud_last_sync_at": "2026-06-03T08:30:00+00:00",
        "cloud_last_sync_summary": "1 observation pushed.\nOriginal uploads: 2 uploaded, 1 skipped, 1 failed.",
        "cloud_last_sync_error_count": 2,
        "cloud_last_sync_errors_json": json.dumps(["conflict A", "conflict B"]),
    }
    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, app_settings=app_settings)

    assert dialog.cloud_sync_status_label.text() == "Last sync: 2026-06-03 08:30 UTC"
    assert dialog.cloud_sync_error_label.text() == "Errors: 2"
    assert dialog.cloud_sync_log_button.text() == "Sync log"
    assert dialog.cloud_sync_log_button.isVisible() is True
    assert dialog.cloud_sync_log_button.isEnabled() is True

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_sync_log_button_shows_summary_and_errors(monkeypatch, qapp):
    parent, dialog = _build_settings_hub_dialog(
        monkeypatch,
        qapp,
        app_settings={
            "cloud_last_sync_at": "2026-06-03T08:30:00+00:00",
            "cloud_last_sync_status": "ok",
            "cloud_last_sync_summary": (
                "Cloud sync complete.\n"
                "Observations: 5 checked; 5 re-dirtied due to pending local images; 5 skipped as no-op.\n"
                "Images: 32 checked; 24 uploaded."
            ),
            "cloud_last_sync_error_count": 2,
            "cloud_last_sync_errors_json": json.dumps(["conflict A", "conflict B"]),
        },
    )

    captured: dict[str, object] = {}

    def fake_build(parent, text):
        captured["parent"] = parent
        captured["text"] = text
        return SimpleNamespace(exec=lambda: captured.setdefault("executed", True))

    # The shared Sync log builder (stage 10d1).
    monkeypatch.setattr(main_window, "build_sync_log_dialog", fake_build)

    dialog.cloud_sync_log_button.click()

    assert captured["executed"] is True and captured["parent"] is dialog
    text = captured["text"]
    assert "Status: ok" in text
    assert "Summary: Cloud sync complete." in text
    assert "Observations: 5 checked; 5 re-dirtied due to pending local images; 5 skipped as no-op." in text
    assert "Images: 32 checked; 24 uploaded." in text
    assert "Last sync: 2026-06-03 08:30 UTC" in text
    assert "Errors: 2" in text
    assert "Raw sync errors:" in text
    assert "- conflict A" in text
    assert "- conflict B" in text

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_cloud_sync_now_starts_media_sync_without_deep_pull(monkeypatch, qapp):
    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp)

    dialog.cloud_sync_now_button.click()
    qapp.processEvents()

    assert parent.start_calls == [
        {
            "show_status": True,
            "run_refresh_flow": False,
            "sync_images": True,
            "materialize_remote_images": True,
            "full_pull": False,
            "pull_only": False,
        }
    ]

    dialog.deleteLater()
    parent.deleteLater()


def test_profile_download_from_cloud_starts_pull_only_run(monkeypatch, qapp):
    """The Download from Cloud button on the Profile page triggers a pull-only run."""
    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp)

    dialog.cloud_download_button.click()
    qapp.processEvents()

    assert parent.start_calls == [
        {
            "show_status": True,
            "run_refresh_flow": False,
            "sync_images": False,
            "materialize_remote_images": True,
            "full_pull": True,
            "pull_only": True,
        }
    ]

    dialog.deleteLater()
    parent.deleteLater()


def test_main_window_start_cloud_download_forwards_pull_only():
    """start_cloud_download is a strict pull-only wrapper around start_cloud_sync."""
    calls: list[dict[str, object]] = []
    fake_window = SimpleNamespace(
        observations_tab=SimpleNamespace(
            _start_cloud_sync=lambda **kwargs: calls.append(dict(kwargs)) or True,
        ),
    )
    # start_cloud_download calls self.start_cloud_sync — bind the real
    # MainWindow method to our fake instance so we exercise both routes.
    fake_window.start_cloud_sync = MethodType(main_window.MainWindow.start_cloud_sync, fake_window)

    started = main_window.MainWindow.start_cloud_download(fake_window)

    assert started is True
    assert len(calls) == 1
    assert calls[0]["pull_only"] is True
    assert calls[0]["sync_images"] is False
    assert calls[0]["full_pull"] is True


def test_main_window_forwards_full_cloud_sync_flags():
    calls: list[dict[str, object]] = []
    fake_window = SimpleNamespace(
        observations_tab=SimpleNamespace(
            _start_cloud_sync=lambda **kwargs: calls.append(dict(kwargs)) or True,
        ),
    )

    started = main_window.MainWindow.start_cloud_sync(
        fake_window,
        show_status=True,
        run_refresh_flow=False,
        sync_images=True,
        materialize_remote_images=True,
        full_pull=True,
    )

    assert started is True
    assert calls == [
        {
            "show_status": True,
            "run_refresh_flow": False,
            "sync_images": True,
            "materialize_remote_images": True,
            "full_pull": True,
            "pull_only": False,
        }
    ]


def test_cloud_login_failure_refreshes_parent_ui_without_crashing(monkeypatch):
    events: list[str] = []
    settings_payload: dict[str, object] = {}
    warning_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    main_window_fake = SimpleNamespace(
        _refresh_background_activity_badge=lambda: events.append("badge_refresh"),
    )
    settings_hub_fake = SimpleNamespace(
        refresh_cloud_sync_status=lambda: events.append("settings_refresh"),
        parent=lambda: main_window_fake,
    )
    fake_dialog = SimpleNamespace(
        tr=lambda text: text,
        parent=lambda: settings_hub_fake,
        _show_cloud_notice=lambda text, tone="error", details=None: warning_calls.append(((text, tone, details), {})),
        observations_tab=SimpleNamespace(
            _reset_status_progress=lambda: events.append("reset_progress"),
            _set_status_progress_visible=lambda visible: events.append(f"progress_visible:{bool(visible)}"),
            set_status_message=lambda message, **kwargs: events.append(f"status:{message}:{kwargs.get('level')}"),
            _refresh_cloud_sync_idle_hint=lambda: events.append("idle_hint"),
        ),
    )
    fake_dialog._refresh_cloud_sync_ui = MethodType(
        main_window.ArtsobservasjonerSettingsDialog._refresh_cloud_sync_ui,
        fake_dialog,
    )

    monkeypatch.setattr(
        main_window,
        "update_app_settings",
        lambda payload: settings_payload.update(payload),
    )
    monkeypatch.setattr(
        main_window.QMessageBox,
        "warning",
        lambda *args, **kwargs: warning_calls.append((args, kwargs)),
    )

    main_window.ArtsobservasjonerSettingsDialog._on_cloud_login_failure(fake_dialog, "Connection closed")

    assert settings_payload["cloud_last_sync_status"] == "error"
    assert settings_payload["cloud_last_sync_error_count"] == 1
    assert events[:4] == [
        "reset_progress",
        "progress_visible:False",
        "idle_hint",
        "status:Cloud sync sign-in failed. Please sign in again.:warning",
    ]
    assert "settings_refresh" in events
    assert "badge_refresh" in events
    # The user is told in the Sporely Cloud card's bar, the error in Details.
    assert warning_calls == [(("Sporely Cloud login failed.", "error", "Connection closed"), {})]


def test_cloud_profile_refresh_temporary_refresh_failure_does_not_wipe_or_flag(monkeypatch):
    """A CloudTemporarilyUnavailableError chained from a generic
    ``auth refresh failed`` string is a benign rotation-race shape.  It
    must NOT wipe the stored refresh token and must NOT flag the
    session for re-auth — the next request may well succeed after the
    rotated token is picked up from settings."""
    events: list[str] = []
    clear_calls: list[str] = []
    settings_payload: dict[str, object] = {}

    fake_client = SimpleNamespace(
        user_id="user-123",
        fetch_current_user_info=lambda: (_ for _ in ()).throw(_auth_refresh_failure()),
        fetch_profile=lambda: {},
    )
    fake_main_window = SimpleNamespace(
        observations_tab=SimpleNamespace(
            _refresh_cloud_sync_idle_hint=lambda: events.append("idle_hint"),
        ),
    )
    fake_dialog = SimpleNamespace(
        tr=lambda text: text,
        _profile_email=QLineEdit("sigmund.as@gmail.com"),
        _profile_username=QLineEdit("sigmundas"),
        _profile_name=QLineEdit("Sigmundas"),
        _profile_bio=QPlainTextEdit("Bio"),
        _profile_avatar_url="",
        _cloud_profile_loaded_user_id="user-123",
        _cached_cloud_client=lambda: fake_client,
        _on_cloud_logout_changed=lambda: events.append("logout"),
        _settings_hub_main_window=lambda: fake_main_window,
        _render_profile_avatar=lambda: None,
        _artsobs_dialog=None,
    )
    fake_dialog._mark_cloud_session_needs_reauth = MethodType(
        main_window.SettingsHubDialog._mark_cloud_session_needs_reauth,
        fake_dialog,
    )
    fake_dialog._clear_invalid_cloud_session = MethodType(
        main_window.SettingsHubDialog._clear_invalid_cloud_session,
        fake_dialog,
    )

    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "clear_session", lambda: clear_calls.append("clear_session"))
    monkeypatch.setattr(main_window.SettingsDB, "set_profile", lambda *args, **kwargs: None)
    monkeypatch.setattr(main_window.SettingsDB, "get_setting", lambda key, default=None: default)
    monkeypatch.setattr(main_window.SettingsDB, "set_setting", lambda *args, **kwargs: None)
    monkeypatch.setattr(main_window, "get_app_settings", lambda: {"cloud_user_email": "sigmund.as@gmail.com"})
    monkeypatch.setattr(
        main_window, "update_app_settings", lambda payload: settings_payload.update(payload)
    )
    monkeypatch.setattr(
        cloud_sync, "fetch_cloud_usage_summary", lambda client: {}, raising=False
    )

    main_window.SettingsHubDialog._refresh_cloud_profile_fields(fake_dialog, force=True)

    # Stored tokens preserved: no wipe, no logout emitted.
    assert clear_calls == []
    assert "logout" not in events
    # Session state NOT flagged for re-auth — this wrapper is transient.
    assert "cloud_last_sync_status" not in settings_payload
    # Idle hint NOT re-computed either.
    assert "idle_hint" not in events


def test_cloud_profile_refresh_reauth_required_flags_session_without_wiping(monkeypatch):
    """A terminal CloudReauthRequiredError must flag the session as
    needing sign-in AND leave the stored tokens alone.  Wiping happens
    only via explicit user logout."""
    events: list[str] = []
    clear_calls: list[str] = []
    settings_payload: dict[str, object] = {}

    reauth_exc = cloud_sync.CloudReauthRequiredError(
        'Refresh failed (status=400): {"error":"invalid_grant"}'
    )
    fake_client = SimpleNamespace(
        user_id="user-123",
        fetch_current_user_info=lambda: (_ for _ in ()).throw(reauth_exc),
        fetch_profile=lambda: pytest.fail("profile fetch should stop after reauth-required"),
    )
    fake_main_window = SimpleNamespace(
        observations_tab=SimpleNamespace(
            _refresh_cloud_sync_idle_hint=lambda: events.append("idle_hint"),
        ),
    )
    fake_dialog = SimpleNamespace(
        tr=lambda text: text,
        _profile_email=QLineEdit("sigmund.as@gmail.com"),
        _profile_username=QLineEdit("sigmundas"),
        _profile_name=QLineEdit("Sigmundas"),
        _profile_bio=QPlainTextEdit("Bio"),
        _profile_avatar_url="",
        _cloud_profile_loaded_user_id="user-123",
        _cached_cloud_client=lambda: fake_client,
        _on_cloud_logout_changed=lambda: events.append("logout"),
        _settings_hub_main_window=lambda: fake_main_window,
    )
    fake_dialog._mark_cloud_session_needs_reauth = MethodType(
        main_window.SettingsHubDialog._mark_cloud_session_needs_reauth,
        fake_dialog,
    )
    fake_dialog._clear_invalid_cloud_session = MethodType(
        main_window.SettingsHubDialog._clear_invalid_cloud_session,
        fake_dialog,
    )

    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "clear_session", lambda: clear_calls.append("clear_session"))
    monkeypatch.setattr(main_window.SettingsDB, "set_profile", lambda *args, **kwargs: pytest.fail("set_profile should not run"))
    monkeypatch.setattr(main_window, "get_app_settings", lambda: {"cloud_user_email": "sigmund.as@gmail.com"})
    monkeypatch.setattr(
        main_window, "update_app_settings", lambda payload: settings_payload.update(payload)
    )

    main_window.SettingsHubDialog._refresh_cloud_profile_fields(fake_dialog, force=True)

    # Tokens preserved.
    assert clear_calls == []
    assert "logout" not in events
    # Session flagged for re-auth so the UI can prompt sign-in.
    assert settings_payload["cloud_last_sync_status"] == "reauth_required"
    assert "sign in" in str(settings_payload["cloud_last_sync_summary"]).lower()
    assert "idle_hint" in events


def test_cloud_login_success_does_not_auto_start_sync(monkeypatch):
    events: list[str] = []
    settings_payload: dict[str, object] = {}
    set_setting_calls: list[tuple[str, object]] = []
    save_calls: list[dict[str, object]] = []
    sync_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    client = SimpleNamespace(
        save_credentials=lambda **kwargs: save_calls.append(dict(kwargs)),
    )

    main_window_fake = SimpleNamespace(
        observations_tab=SimpleNamespace(
            _start_cloud_sync=lambda *args, **kwargs: sync_calls.append((args, kwargs)),
        ),
    )
    settings_hub_fake = SimpleNamespace(
        parent=lambda: main_window_fake,
        _on_cloud_login_changed=lambda *args, **kwargs: events.append("login_changed"),
    )
    fake_dialog = SimpleNamespace(
        tr=lambda text: text,
        parent=lambda: settings_hub_fake,
        _cloud_login_password="secret",
        _cloud_login_remember=True,
        set_hint=lambda text, tone="info": events.append(f"hint:{tone}:{text}"),
        _refresh_cloud_sync_ui=lambda: events.append("refresh_ui"),
    )
    _with_host_lookup(fake_dialog)

    monkeypatch.setattr(cloud_sync, "ensure_database_linked_to_cloud_user", lambda client: "user-123")
    monkeypatch.setattr(main_window, "update_app_settings", lambda payload: settings_payload.update(payload))
    monkeypatch.setattr(main_window.SettingsDB, "set_setting", lambda key, value: set_setting_calls.append((key, value)))

    main_window.ArtsobservasjonerSettingsDialog._on_cloud_login_success(fake_dialog, client, "sigmund.as@gmail.com")

    assert settings_payload["cloud_user_email"] == "sigmund.as@gmail.com"
    assert set_setting_calls == [("profile_email", "sigmund.as@gmail.com")]
    assert save_calls == [
        {
            "email": "sigmund.as@gmail.com",
        }
    ]
    assert sync_calls == []
    assert "login_changed" in events
    assert "refresh_ui" in events


def _build_profile_save_fake_dialog(events, fake_client, fake_main_window, profile_rows):
    fake_dialog = SimpleNamespace(
        tr=lambda text: text,
        _profile_username=QLineEdit("sigmundas"),
        _profile_name=QLineEdit("Sigmundas"),
        _profile_email=QLineEdit("sigmund.as@gmail.com"),
        _profile_bio=QPlainTextEdit("Bio"),
        _profile_avatar_url="",
        _profile_changed=False,
        _profile_email_for_save=lambda: "sigmund.as@gmail.com",
        _get_cloud_client=lambda: fake_client,
        _on_cloud_logout_changed=lambda: events.append("logout"),
        _settings_hub_main_window=lambda: fake_main_window,
        parent=lambda: None,
        # The Profile page's notice (stage 10d1), recorded.
        _show_profile_notice=lambda text, tone="error", *, details=None: events.append(("notice", tone, text)),
    )
    fake_dialog._profile_sync_error_notice = MethodType(
        main_window.SettingsHubDialog._profile_sync_error_notice,
        fake_dialog,
    )
    fake_dialog._mark_cloud_session_needs_reauth = MethodType(
        main_window.SettingsHubDialog._mark_cloud_session_needs_reauth,
        fake_dialog,
    )
    fake_dialog._clear_invalid_cloud_session = MethodType(
        main_window.SettingsHubDialog._clear_invalid_cloud_session,
        fake_dialog,
    )
    return fake_dialog


def test_profile_save_temporary_refresh_failure_does_not_wipe_or_flag(monkeypatch):
    """A transient refresh failure during profile save must NOT touch
    the stored tokens and must NOT preemptively flag the session for
    re-auth.  The user still sees a warning dialog."""
    events: list[str] = []
    warning_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []
    settings_payload: dict[str, object] = {}
    profile_rows: list[tuple[tuple[object, ...], dict[str, object]]] = []
    clear_calls: list[str] = []

    fake_client = SimpleNamespace(
        user_id="user-123",
        update_profile=lambda **kwargs: (_ for _ in ()).throw(_auth_refresh_failure()),
    )
    fake_main_window = SimpleNamespace(
        observations_tab=SimpleNamespace(
            _refresh_cloud_sync_idle_hint=lambda: events.append("idle_hint"),
        ),
    )
    fake_dialog = _build_profile_save_fake_dialog(events, fake_client, fake_main_window, profile_rows)

    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "clear_session", lambda: clear_calls.append("clear_session"))
    monkeypatch.setattr(main_window.SettingsDB, "set_profile", lambda *args, **kwargs: profile_rows.append((args, kwargs)))
    monkeypatch.setattr(main_window, "get_app_settings", lambda: {"cloud_user_email": "sigmund.as@gmail.com"})
    monkeypatch.setattr(
        main_window, "update_app_settings", lambda payload: settings_payload.update(payload)
    )
    monkeypatch.setattr(main_window.QMessageBox, "warning", lambda *args, **kwargs: warning_calls.append((args, kwargs)))

    result = main_window.SettingsHubDialog._save_profile(fake_dialog)

    assert result is False
    # Tokens preserved.
    assert clear_calls == []
    assert "logout" not in events
    # Session state NOT flagged — transient wrapper alone is not terminal.
    assert "cloud_last_sync_status" not in settings_payload
    assert "idle_hint" not in events
    assert profile_rows == [
        (
            ("Sigmundas", "sigmund.as@gmail.com", "Bio", "sigmundas", ""),
            {},
        )
    ]
    # The user is still told, in the Profile page's bar.
    assert [e for e in events if isinstance(e, tuple) and e[:2] == ("notice", "error")]
    assert warning_calls == []


def test_profile_save_reauth_required_flags_session_without_wiping(monkeypatch):
    """A terminal CloudReauthRequiredError from update_profile flags the
    session for re-auth but must NOT delete tokens."""
    events: list[str] = []
    warning_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []
    settings_payload: dict[str, object] = {}
    profile_rows: list[tuple[tuple[object, ...], dict[str, object]]] = []
    clear_calls: list[str] = []

    reauth_exc = cloud_sync.CloudReauthRequiredError(
        'Refresh failed (status=400): {"error":"invalid_grant"}'
    )
    fake_client = SimpleNamespace(
        user_id="user-123",
        update_profile=lambda **kwargs: (_ for _ in ()).throw(reauth_exc),
    )
    fake_main_window = SimpleNamespace(
        observations_tab=SimpleNamespace(
            _refresh_cloud_sync_idle_hint=lambda: events.append("idle_hint"),
        ),
    )
    fake_dialog = _build_profile_save_fake_dialog(events, fake_client, fake_main_window, profile_rows)

    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "clear_session", lambda: clear_calls.append("clear_session"))
    monkeypatch.setattr(main_window.SettingsDB, "set_profile", lambda *args, **kwargs: profile_rows.append((args, kwargs)))
    monkeypatch.setattr(main_window, "get_app_settings", lambda: {"cloud_user_email": "sigmund.as@gmail.com"})
    monkeypatch.setattr(
        main_window, "update_app_settings", lambda payload: settings_payload.update(payload)
    )
    monkeypatch.setattr(main_window.QMessageBox, "warning", lambda *args, **kwargs: warning_calls.append((args, kwargs)))

    result = main_window.SettingsHubDialog._save_profile(fake_dialog)

    assert result is False
    # Tokens preserved.
    assert clear_calls == []
    assert "logout" not in events
    # Session flagged for re-auth so the UI can prompt sign-in.
    assert settings_payload["cloud_last_sync_status"] == "reauth_required"
    assert "idle_hint" in events
    # The user is still told, in the Profile page's bar.
    assert [e for e in events if isinstance(e, tuple) and e[:2] == ("notice", "error")]
    assert warning_calls == []


def test_raw_processing_preferences_page_exposes_advanced_controls(monkeypatch, qapp):
    saved_settings: list[tuple[str, object]] = []
    parent, dialog = _build_settings_hub_dialog(monkeypatch, qapp, set_setting_sink=saved_settings)

    dialog._nav.setCurrentRow(main_window.SettingsHubDialog.PAGE_RAW_PROCESSING)
    qapp.processEvents()

    assert dialog._nav.item(main_window.SettingsHubDialog.PAGE_IMAGE_IMPORT).text() == "Image import"
    assert dialog._raw_dark_cutoff_spin.value() == pytest.approx(0.0)
    assert dialog._raw_dark_cutoff_slider.value() == 0
    assert dialog._raw_dark_cutoff_slider.maximum() == 200
    assert dialog._raw_bright_cutoff_spin.value() == pytest.approx(0.0)
    assert dialog._raw_bright_cutoff_slider.value() == 0
    assert dialog._raw_bright_cutoff_slider.maximum() == 200
    assert dialog._raw_companion_source_selector.selected_value() == main_window.RAW_COMPANION_SOURCE_PREFERENCE_PREFER_RAW
    assert dialog._raw_capture_mode_selector.selected_value() == main_window.LiveLabTab.RAW_CAPTURE_MODE_REVIEW

    dialog._raw_dark_cutoff_slider.setValue(12)
    dialog._raw_bright_cutoff_slider.setValue(34)
    dialog._raw_companion_source_selector.set_selected_value(main_window.RAW_COMPANION_SOURCE_PREFERENCE_CAMERA_JPEG)
    dialog._raw_capture_mode_selector.set_selected_value(main_window.LiveLabTab.RAW_CAPTURE_MODE_AUTO_SAVE)
    dialog._save_raw_processing_preferences()
    qapp.processEvents()

    assert (main_window.SETTING_RAW_PROCESSING_DARK_CUTOFF, pytest.approx(0.12 / 100.0)) in saved_settings
    assert (main_window.SETTING_RAW_PROCESSING_BRIGHT_CUTOFF, pytest.approx(0.34 / 100.0)) in saved_settings
    assert (main_window.SETTING_RAW_COMPANION_SOURCE_PREFERENCE, main_window.RAW_COMPANION_SOURCE_PREFERENCE_CAMERA_JPEG) in saved_settings
    assert (main_window.LiveLabTab.SETTING_RAW_CAPTURE_MODE, main_window.LiveLabTab.RAW_CAPTURE_MODE_AUTO_SAVE) in saved_settings

    dialog.deleteLater()
    parent.deleteLater()


# ---------------------------------------------------------------------------
# Sign-out cache invalidation (2026-09-03 regression: signing out from the
# standalone "Manage online publishing accounts" entry point — where
# ArtsobservasjonerSettingsDialog is parented directly to MainWindow instead
# of being embedded in SettingsHubDialog — left MainWindow's own cached
# client in place, so a freshly reopened dialog appeared signed in again.
# ---------------------------------------------------------------------------

def _with_host_lookup(dialog):
    """The real lookup of Preferanser (or the opening window) on a stand-in."""
    dialog._settings_hub = MethodType(main_window.ArtsobservasjonerSettingsDialog._settings_hub, dialog)
    dialog._settings_host = MethodType(main_window.ArtsobservasjonerSettingsDialog._settings_host, dialog)
    return dialog


def _make_logout_dialog(monkeypatch, *, parent, cached_client):
    """A lightweight stand-in for ArtsobservasjonerSettingsDialog, exercising
    the real _logout_cloud/_cached_cloud_client methods without building a
    full QDialog."""
    events: list[str] = []
    dialog = SimpleNamespace(
        tr=lambda text: text,
        parent=lambda: parent,
        _cloud_client=cached_client,
        _update_cloud_controls=lambda: events.append("update_controls"),
        _update_status=lambda: events.append("update_status"),
        _on_cloud_sign_out_revoked=lambda _result: events.append("revoked"),
    )
    _with_host_lookup(dialog)
    dialog._finish_cloud_logout = MethodType(main_window.ArtsobservasjonerSettingsDialog._finish_cloud_logout, dialog)
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "clear_credentials", lambda: events.append("clear_credentials"))

    def _begin_sign_out():
        # begin_cloud_sign_out clears local credentials before any request.
        cloud_sync.SporelyCloudClient.clear_credentials()
        return cloud_sync.CloudSignOutSession()

    monkeypatch.setattr(cloud_sync, "begin_cloud_sign_out", _begin_sign_out)
    monkeypatch.setattr(main_window, "_start_cloud_sign_out_revocation", lambda _session, _on_done: None)
    monkeypatch.setattr(main_window, "update_app_settings", lambda updates: events.append(("update_app_settings", dict(updates))))
    return dialog, events


def test_logout_cloud_standalone_entry_point_invalidates_stale_parent_cache(monkeypatch):
    """Reproduces the reported regression: MainWindow has no
    _on_cloud_logout_changed hook of its own, so _logout_cloud must fall back
    to clearing MainWindow's _cloud_client directly."""
    fake_client = SimpleNamespace(user_id="user-123")
    corner_ui_calls: list[str] = []
    badge_calls: list[str] = []
    main_window_fake = SimpleNamespace(
        _cloud_client=fake_client,
        _update_corner_ui=lambda: corner_ui_calls.append("refreshed"),
        _refresh_background_activity_badge=lambda: badge_calls.append("refreshed"),
    )
    assert not hasattr(main_window_fake, "_on_cloud_logout_changed")

    dialog, events = _make_logout_dialog(monkeypatch, parent=main_window_fake, cached_client=fake_client)

    main_window.ArtsobservasjonerSettingsDialog._logout_cloud(dialog)

    assert dialog._cloud_client is None
    assert main_window_fake._cloud_client is None, (
        "MainWindow's cached client must be invalidated even when this "
        "dialog was opened directly against MainWindow, not the "
        "SettingsHubDialog-embedded page."
    )
    assert corner_ui_calls == ["refreshed"]
    assert badge_calls == ["refreshed"]
    assert "clear_credentials" in events


def test_logout_cloud_embedded_entry_point_still_uses_settings_hub_hook(monkeypatch):
    """The Preferences → Profile & Cloud page (embedded in SettingsHubDialog)
    must keep using the existing, more thorough _on_cloud_logout_changed
    propagation instead of the MainWindow-only fallback path."""
    fake_client = SimpleNamespace(user_id="user-123")
    hook_calls: list[str] = []
    settings_hub_fake = SimpleNamespace(
        _on_cloud_logout_changed=lambda: hook_calls.append("hook_called"),
    )

    dialog, events = _make_logout_dialog(monkeypatch, parent=settings_hub_fake, cached_client=fake_client)

    main_window.ArtsobservasjonerSettingsDialog._logout_cloud(dialog)

    assert dialog._cloud_client is None
    assert hook_calls == ["hook_called"]


def test_stale_cached_client_does_not_survive_reopen_after_signout(monkeypatch):
    """A brand-new dialog instance (simulating "close, then reopen") parented
    to the same MainWindow must not resurrect the signed-out session by
    reading a stale parent-level cache."""
    fake_client = SimpleNamespace(user_id="user-123")
    main_window_fake = SimpleNamespace(
        _cloud_client=fake_client,
        _update_corner_ui=lambda: None,
        _refresh_background_activity_badge=lambda: None,
    )
    dialog, _events = _make_logout_dialog(monkeypatch, parent=main_window_fake, cached_client=fake_client)

    main_window.ArtsobservasjonerSettingsDialog._logout_cloud(dialog)

    reopened_dialog = _with_host_lookup(SimpleNamespace(_cloud_client=None, parent=lambda: main_window_fake))
    resolved = main_window.ArtsobservasjonerSettingsDialog._cached_cloud_client(reopened_dialog)

    assert resolved is None, "Reopening after sign-out must show the logged-out state, not the stale session"
