from __future__ import annotations

import copy
import base64
import json
import os
import time
from types import SimpleNamespace
from unittest.mock import Mock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
import utils.cloud_sync_impl.reconciliation.compare as compare
from PySide6.QtCore import QByteArray
from PySide6.QtGui import QCloseEvent, QColor
from PySide6.QtWidgets import QApplication, QMessageBox

import ui.cloud_conflict_dialog as conflict_ui
import utils.cloud_sync as cloud_sync


from tests.sync_state_helpers import inventory_from_reads

@pytest.fixture(scope="module")
def app():
    return QApplication.instance() or QApplication([])


def _measurement_conflict():
    return {
        "status": "values_differ",
        "local_id": 31,
        "cloud_id": "measurement-cloud-31",
        "local_image_id": 8,
        "cloud_image_id": "image-cloud-8",
        "fields": ["length_um", "p1_x", "p2_x"],
        "local_values": {"length_um": 8.72, "gallery_rotation": 90, "p1_x": 3, "p2_x": 9},
        "remote_values": {"length_um": 8.46, "gallery_rotation": 0, "p1_x": 2, "p2_x": 8},
        "baseline_values": {"length_um": 8.46, "gallery_rotation": 0, "p1_x": 2, "p2_x": 8},
        "baseline_available": True,
        "change_origin": "local",
        "geometry_summary": ["length axis moved"],
        "geometry_baseline": "Original geometry",
        "geometry_local": "Length axis moved",
        "geometry_cloud": "Unchanged",
    }


def _fixed_token(*, expires_in=3600):
    def part(value):
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")
    return f"{part({'alg': 'none'})}.{part({'sub': 'user-1', 'exp': time.time() + expires_in})}.signature"


def _detail(*, fields=False, measurement=True, possible=False):
    measurement_conflicts = [_measurement_conflict()] if measurement else []
    pairs = [
        {
            "pairing": "authoritative",
            "match_basis": "cloud_id",
            "status": "measurements_differ" if measurement else "same",
            "local": {
                "local_id": 8, "cloud_id": "image-cloud-8", "image_type": "microscope",
                "sort_order": 8, "measurement_count": 3, "thumbnail_source": "missing-local.jpg",
            },
            "remote": {
                "local_id": 8, "cloud_id": "image-cloud-8", "image_type": "microscope",
                "sort_order": 8, "measurement_count": 3, "thumbnail_source": "cloud/key.webp",
            },
            "measurement_conflicts": measurement_conflicts,
            "measurement_pairs": measurement_conflicts,
        },
        {
            "pairing": "unpaired", "status": "possible_match" if possible else "local_only",
            "local": {"local_id": 9, "image_type": "microscope", "sort_order": 9,
                      "measurement_count": 0, "thumbnail_source": "missing-local-2.jpg"},
            "remote": None,
            "possible_counterpart": {"cloud_id": "possible-cloud"} if possible else None,
        },
        {
            "pairing": "unpaired", "status": "cloud_only", "local": None,
            "remote": {"cloud_id": "cloud-only", "image_type": "field", "sort_order": 1,
                       "measurement_count": 0, "thumbnail_source": "cloud/missing.webp"},
        },
    ]
    return {
        "local_id": 593,
        "cloud_id": "902",
        "local_observation": {"genus": "Paxillus", "species": "involutus", "date": "2026-07-19", "location": "Oslo"},
        "remote_observation": {"genus": "Paxillus", "species": "involutus", "date": "2026-07-19", "location": "Oslo"},
        "field_rows": ([{"field": "notes", "label": "Notes", "baseline": "a", "local": "b",
                         "remote": "c", "local_changed": True, "remote_changed": True}] if fields else []),
        "image_pairs": pairs,
        "image_mismatches": [],
        "measurement_conflicts": measurement_conflicts,
        "measurement_pairs": measurement_conflicts,
        "baseline_available": True,
    }


@pytest.fixture
def dialog(app, monkeypatch):
    detail = _detail()
    monkeypatch.setattr(conflict_ui, "get_app_settings", lambda: {
        "cloud_access_token": _fixed_token(), "cloud_user_id": "user-1",
        "cloud_refresh_token": "must-not-be-read",
    })
    monkeypatch.setattr(conflict_ui, "get_conflict_detail", lambda *args, **kwargs: copy.deepcopy(detail))
    monkeypatch.setattr(conflict_ui.ConflictDetailWorker, "start", lambda self: self.run())
    monkeypatch.setattr(conflict_ui.ConflictThumbnailWorker, "start", lambda self: self.failed.emit(
        self.generation, self.cache_key, "unavailable"
    ))
    instance = conflict_ui.CloudConflictDialog(
        conflicts=[{"local_id": 593, "cloud_id": "902"}, {"local_id": 671, "cloud_id": "903"}]
    )
    app.processEvents()
    yield instance
    instance.close()
    app.processEvents()


def test_review_later_escape_and_close_perform_no_writes_when_idle(dialog, monkeypatch):
    """Turn B: Review-later, Escape, and close never invoke the resolver.

    Successful applies committed BEFORE the user hits Review-later are already
    on disk and remain in ``dialog.decisions`` as an audit log; only the
    currently-pending (unfired) plan for the visible conflict is discarded.
    """
    calls = []
    monkeypatch.setattr(conflict_ui, "apply_resolution", lambda *a, **k: calls.append("plan"))
    dialog._select_row(1)
    dialog.reject()
    assert calls == []
    dialog.closeEvent(QCloseEvent())
    assert calls == []


def test_resolution_disabled_during_loading_and_empty_fields_hidden(dialog):
    dialog._show_loading()
    assert not dialog._keep_local_btn.isEnabled()
    assert not dialog._keep_remote_btn.isEnabled()
    assert not dialog._merge_action.isEnabled()
    assert dialog._review_later_btn.isEnabled()
    dialog._populate_detail(_detail())
    assert not any(key.startswith("field:") for key in dialog._choice_specs)


def _rows(dialog):
    return [dialog._rows_layout.itemAt(index).widget() for index in range(dialog._rows_layout.count())]


def _text(widget):
    """What the widget shows, without the marks around the differences."""
    texts = [conflict_ui.html.unescape(conflict_ui.re.sub(r"<[^>]+>", "", label.text()))
             for label in widget.findChildren(conflict_ui.QLabel)]
    return " | ".join(texts)


def _all_text(dialog):
    # Row by row: replaced rows stay children of the window until Qt deletes them.
    return " | ".join(_text(row) for row in _rows(dialog))


def _thumbs(dialog):
    return [thumb for row in _rows(dialog) for thumb in row.findChildren(conflict_ui.PhotoThumb)]


def _named(dialog, name):
    return next((label for row in _rows(dialog) for label in row.findChildren(conflict_ui.QLabel, name)), None)


def _cards(dialog, key):
    """The cards of one decision, by side."""
    buttons = dialog._choice_groups[key].buttons()
    return {button.parent().side: button.parent() for button in buttons}


def test_one_sided_photos_show_the_photo_on_their_side_and_an_empty_other_side(dialog):
    dialog._populate_detail(_detail())
    local, cloud = _cards(dialog, "image:local:9"), _cards(dialog, "image:cloud:cloud-only")
    assert list(local) == ["local"] and list(cloud) == ["cloud"]
    assert local["local"].findChild(conflict_ui.PhotoThumb).image["local_id"] == 9
    assert cloud["cloud"].findChild(conflict_ui.PhotoThumb).image["cloud_id"] == "cloud-only"
    assert "Not in the cloud" in _text(local["local"].parent())
    assert "Not on this computer" in _text(cloud["cloud"].parent())
    # The cloud's field photo is also shown large; this computer has none.
    assert "No field photos" in _text(_rows(dialog)[0])
    assert [thumb.image["cloud_id"] for thumb in _rows(dialog)[0].findChildren(conflict_ui.PhotoThumb)] == ["cloud-only"]


def test_a_measurement_shows_each_sides_size_and_marks_what_differs(dialog):
    dialog._populate_detail(_detail())
    cards = _cards(dialog, "measurement:31")
    assert cards["local"].findChild(conflict_ui.PhotoThumb).image["local_id"] == 8
    assert cards["cloud"].findChild(conflict_ui.PhotoThumb).image["cloud_id"] == "image-cloud-8"
    assert "8.72 µm" in _text(cards["local"]) and "Length line moved" in _text(cards["local"])
    assert "8.46 µm" in _text(cards["cloud"]) and "Lines not moved" in _text(cards["cloud"])
    marked = [label.text() for label in cards["local"].findChildren(conflict_ui.QLabel) if "background-color" in label.text()]
    assert len(marked) == 1 and "8.72" in marked[0]


def test_presets_do_not_write(dialog, monkeypatch):
    dialog._populate_detail(_detail())
    writes = []
    monkeypatch.setattr(conflict_ui, "apply_resolution", lambda *a, **k: writes.append((a, k)))
    dialog._keep_local_btn.click()
    assert writes == []
    assert dialog._selected_choice("measurement:31") == "local"


def test_field_only_conflict_requires_a_choice(dialog):
    detail = _detail(fields=True, measurement=False)
    detail["image_pairs"] = []
    dialog._populate_detail(detail)

    assert list(dialog._choice_specs) == ["field:notes"]
    assert dialog._left_label.text() == "1 choice left"
    assert dialog._selected_choice("field:notes") is None
    assert not dialog._apply_btn.isEnabled()

    dialog._set_choice("field:notes", "cloud")
    assert dialog._left_label.text() == ""
    assert dialog._apply_btn.isEnabled()
    plan_items = dialog._build_selected_plan()["items"]
    assert len(plan_items) == 1
    assert {
        key: plan_items[0][key] for key in ("kind", "field", "choice")
    } == {"kind": "field", "field": "notes", "choice": "cloud"}


def test_possible_match_warning_does_not_pair_cards(dialog):
    dialog._populate_detail(_detail(measurement=False, possible=True))
    [card] = _cards(dialog, "image:local:9").values()
    assert "Perhaps the same photo as in another row" in _text(card.parent())
    assert len(card.parent().findChildren(conflict_ui.PhotoThumb)) == 1


def test_missing_thumbnails_do_not_disable_review(dialog):
    dialog._populate_detail(_detail())
    thumbs = _thumbs(dialog)
    assert thumbs and {thumb.text() for thumb in thumbs} == {"Photo not available"}
    assert dialog._review_later_btn.isEnabled()


def test_stale_thumbnail_result_is_cached_but_not_rendered(dialog, monkeypatch):
    dialog._populate_detail(_detail())
    cards = _thumbs(dialog)
    called = []
    monkeypatch.setattr(cards[0], "show_photo", lambda data: called.append(data))
    dialog._thumbnail_loaded(dialog._selection_generation - 1, "local:8", QByteArray(b"old"))
    assert called == []
    assert dialog._thumbnail_cache["local:8"] == QByteArray(b"old")


@pytest.mark.parametrize("button, photo, measurement", [
    ("_keep_local_btn", "keep_cloud", "delete_cloud"),
    ("_keep_remote_btn", "move_here", "download"),
    ("_merge_action", "move_here", "download"),
])
def test_presets_for_a_moved_photo_and_a_measurement_deleted_here(dialog, button, photo, measurement):
    from tools.review_ui.scenarios.conflicts import _moved_photo_detail

    dialog._populate_detail(_moved_photo_detail())
    values = {key: [b.property("choice_value") for b in group.buttons()]
              for key, group in dialog._choice_groups.items()}
    assert values["image:cloud:cloud-only"] == ["move_here", "keep_cloud"]
    assert values["measurement:cloud:measurement-cloud-31"] == ["delete_cloud", "download", "keep_cloud"]
    control = getattr(dialog, button)
    (control.click if hasattr(control, "click") else control.trigger)()
    choices = {item["kind"]: item for item in dialog._build_selected_plan()["items"]}
    assert choices["image"]["choice"] == photo and choices["image"]["held_image_id"] == 41
    assert choices["measurement"]["choice"] == measurement


def test_refresh_and_detail_loading_do_not_call_write_apis(dialog, monkeypatch):
    writes = []
    monkeypatch.setattr(conflict_ui, "apply_resolution", lambda *args, **kwargs: writes.append("plan"))
    dialog._refresh_current_detail()
    assert writes == []


def test_safe_additions_preset_leaves_scientific_conflict_unresolved(dialog):
    dialog._populate_detail(_detail())
    dialog._merge_action.trigger()
    assert dialog._selected_choice("image:local:9") == "upload"
    assert dialog._selected_choice("image:cloud:cloud-only") == "download"
    assert dialog._selected_choice("measurement:31") is None
    assert not dialog._apply_btn.isEnabled()


def _patch_inline_apply(monkeypatch, *, resolver=None):
    """Run the per-conflict apply worker synchronously and route apply_resolution."""
    monkeypatch.setattr(
        conflict_ui.ConflictPlanApplyWorker, "start",
        lambda self: self.run(),
    )
    monkeypatch.setattr(
        conflict_ui.SporelyCloudClient, "from_stored_credentials",
        lambda: SimpleNamespace(get_observation=lambda _id: {}),
    )
    if resolver is not None:
        monkeypatch.setattr(conflict_ui, "apply_resolution", resolver)


def test_apply_directly_accumulates_selected_plan_without_confirmation_dialog(dialog, monkeypatch):
    dialog._populate_detail(_detail())
    dialog._keep_local_btn.click()
    assert dialog._apply_btn.isEnabled()

    def _fail_on_question(*args, **kwargs):
        raise AssertionError("Apply must not open a second confirmation dialog")

    monkeypatch.setattr(QMessageBox, "question", _fail_on_question)
    monkeypatch.setattr(QMessageBox, "warning", _fail_on_question)
    monkeypatch.setattr(QMessageBox, "information", _fail_on_question)
    monkeypatch.setattr(QMessageBox, "critical", _fail_on_question)
    _patch_inline_apply(monkeypatch, resolver=lambda *a, **k: {'applied': True})
    dialog._apply_selected_changes()
    assert dialog.decisions[0]["action"] == "plan"
    assert dialog.decisions[0]["plan"]["allow_media_deletion"] is False
    # A rapid second click after a successful apply advances to the next
    # conflict; the resolved one is no longer present.
    assert dialog._current_conflict() is None or (
        dialog._current_conflict() != {"local_id": 593, "cloud_id": "902"}
    )


def test_apply_is_disabled_and_ignored_when_plan_incomplete(dialog, monkeypatch):
    def _fail_on_question(*args, **kwargs):
        raise AssertionError("Apply must remain disabled and cannot open dialogs")

    monkeypatch.setattr(QMessageBox, "question", _fail_on_question)
    monkeypatch.setattr(QMessageBox, "warning", _fail_on_question)
    monkeypatch.setattr(QMessageBox, "information", _fail_on_question)
    monkeypatch.setattr(QMessageBox, "critical", _fail_on_question)
    _patch_inline_apply(monkeypatch)
    dialog._merge_action.trigger()  # safe additions preset leaves scientific conflict unresolved
    assert not dialog._apply_btn.isEnabled()
    dialog._apply_selected_changes()
    assert dialog.decisions == []


def test_apply_failure_keeps_conflict_and_choices(dialog, monkeypatch):
    """B1: failed apply keeps the conflict visible with the same selection intact."""
    dialog._populate_detail(_detail())
    dialog._keep_local_btn.click()
    initial_choice = dialog._selected_choice("measurement:31")
    assert initial_choice == "local"

    def _boom(*a, **k):
        raise conflict_ui.CloudSyncError("simulated cloud failure")

    _patch_inline_apply(monkeypatch, resolver=_boom)
    dialog._apply_selected_changes()
    # Conflict remains in the dialog list.
    assert dialog._current_conflict() is not None
    # No decision recorded.
    assert dialog.decisions == []
    # Choice preserved so retry can proceed.
    assert dialog._selected_choice("measurement:31") == "local"
    # Status label surfaces the error inline.
    assert "Apply failed" in dialog._status_label.text()


def test_detail_model_pairs_only_stable_identity_and_exposes_measurement_values(monkeypatch):
    local_obs = {"id": 1, "cloud_id": "obs-cloud", "date": "2026-01-01", "genus": "Mycena", "species": "haematopus"}
    remote_obs = dict(local_obs)
    local_images = [
        {"id": 8, "cloud_id": "image-cloud-8", "filepath": "/tmp/eight.jpg", "image_type": "microscope", "sort_order": 8, "notes": "local note"},
        {"id": 9, "filepath": "/tmp/same-name.jpg", "image_type": "microscope", "sort_order": 9},
    ]
    remote_images = [
        {"id": "image-cloud-8", "desktop_id": 8, "original_filename": "eight.jpg", "image_type": "microscope", "sort_order": 8, "storage_path": "cloud/eight.webp", "notes": "cloud note"},
        {"id": "fallback-cloud", "original_filename": "same-name.jpg", "image_type": "microscope", "sort_order": 9, "storage_path": "cloud/fallback.webp"},
    ]
    local_measurement = {"id": 31, "cloud_id": "measurement-cloud-31", "image_id": 8, "length_um": 8.72, "width_um": 5.67, "p1_x": 3, "p1_y": 1, "p2_x": 9, "p2_y": 1}
    local_only_measurement = {"id": 32, "image_id": 8, "length_um": 7.1, "width_um": 4.2}
    remote_measurement = {"id": "measurement-cloud-31", "desktop_id": 31, "image_id": "image-cloud-8", "length_um": 8.46, "width_um": 5.67, "p1_x": 4, "p1_y": 1, "p2_x": 10, "p2_y": 1}
    cloud_only_measurement = {"id": "measurement-cloud-only", "image_id": "image-cloud-8", "length_um": 9.1, "width_um": 6.0}
    snapshot_measurement = {**remote_measurement, "p1_x": 2, "p2_x": 8}
    snapshot = {"observation": remote_obs, "images": [{"id": "image-cloud-8", "desktop_id": 8, "image_type": "microscope", "sort_order": 8, "notes": "baseline note"}], "measurements": [snapshot_measurement]}

    monkeypatch.setattr(cloud_sync.ObservationDB, "get_observation", lambda _id: dict(local_obs))
    monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation", lambda _id: copy.deepcopy(local_images))
    monkeypatch.setattr(cloud_sync.MeasurementDB, "get_measurements_for_observation", lambda _id: [dict(local_measurement), dict(local_only_measurement)])
    monkeypatch.setattr(cloud_sync, "_load_local_measurement_lookup", lambda _id: ({}, {31: dict(local_measurement), 32: dict(local_only_measurement)}))
    monkeypatch.setattr(cloud_sync, "_load_cloud_observation_snapshot", lambda _id: __import__("json").dumps(snapshot))

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _id):
            return dict(remote_obs)

        def pull_image_metadata(self, _id, include_deleted_for_sync=False):
            return copy.deepcopy(remote_images)

        def pull_measurements_for_images(self, _ids):
            return [dict(remote_measurement), dict(cloud_only_measurement)]

    detail = cloud_sync.get_conflict_detail(Client(), 1, "obs-cloud")
    matched = next(pair for pair in detail["image_pairs"] if pair["local"] and pair["local"].get("local_id") == 8)
    assert matched["pairing"] == "authoritative"
    assert matched["match_basis"] == "cloud_id"
    assert [row["field"] for row in matched["metadata_diff_details"]] == ["notes"]
    assert "storage_path" not in matched["metadata_diff_fields"]
    fallback_local = next(pair for pair in detail["image_pairs"] if pair["local"] and pair["local"].get("local_id") == 9)
    fallback_cloud = next(pair for pair in detail["image_pairs"] if pair["remote"] and pair["remote"].get("cloud_id") == "fallback-cloud")
    assert fallback_local["remote"] is None and fallback_cloud["local"] is None
    assert fallback_local["status"] == fallback_cloud["status"] == "possible_match"
    measurement = detail["measurement_conflicts"][0]
    assert measurement["local_image_id"] == 8
    assert measurement["cloud_image_id"] == "image-cloud-8"
    assert "length_um" in measurement["fields"]
    assert measurement["local_values"]["length_um"] == 8.72
    assert measurement["remote_values"]["length_um"] == 8.46
    assert measurement["geometry_local"] == "Length axis moved"
    assert measurement["geometry_cloud"] == "Length axis moved differently"
    # Simplified sync model: local-only and cloud-only measurements are
    # additive and auto-resolved by ordinary sync — they no longer appear in
    # measurement_pairs.  They show up under automatic_decisions.media
    # instead.  Only two-sided-differ measurements remain in the pairs list.
    assert {row["status"] for row in detail["measurement_pairs"]} == {"values_differ"}
    auto_media = detail["automatic_decisions"]["media"]
    kinds_sides = {(d["kind"], d["side"]) for d in auto_media}
    assert ("measurement", "local_only") in kinds_sides
    assert ("measurement", "cloud_only") in kinds_sides


def test_gallery_rotation_only_is_presentation_not_scientific_conflict():
    local = {"id": 31, "cloud_id": "m31", "image_id": 8, "gallery_rotation": 90}
    remote = {"id": "m31", "desktop_id": 31, "image_id": "image-8", "gallery_rotation": 0}
    assert cloud_sync._measurement_push_diff_fields(
        local, remote, cloud_image_id="image-8"
    ) == []
    assert cloud_sync._measurement_payloads_match(
        local, remote, cloud_image_id="image-8"
    )


def test_scientific_measurement_difference_still_blocks_for_choice():
    local = {"id": 31, "cloud_id": "m31", "image_id": 8, "length_um": 8.72}
    remote = {"id": "m31", "desktop_id": 31, "image_id": "image-8", "length_um": 8.46}
    assert cloud_sync._measurement_push_diff_fields(
        local, remote, cloud_image_id="image-8"
    ) == ["length_um"]


def test_image_order_only_is_informational_and_nonblocking(dialog):
    detail = _detail(measurement=False)
    detail["image_pairs"] = [{
        "status": "same", "pairing": "authoritative",
        "local": {"local_id": 8, "cloud_id": "image-8", "image_type": "microscope",
                  "sort_order": 5, "measurement_count": 0},
        "remote": {"local_id": 8, "cloud_id": "image-8", "image_type": "microscope",
                   "sort_order": 3, "measurement_count": 0},
        "metadata_diff_details": [], "measurement_pairs": [],
        "presentation_differences": [{"field": "sort_order", "local": 5, "remote": 3,
                                      "automatic_policy": "local_desktop"}],
    }]
    dialog._show_matching_action.setChecked(True)
    dialog._populate_detail(detail)
    assert not any(spec["kind"] == "image_metadata" for spec in dialog._choice_specs.values())
    assert "The photo order differs. This computer's order is used." in _all_text(dialog)


def test_spore_statistics_is_derived_and_not_an_independent_field_choice(dialog):
    detail = _detail(fields=True)
    detail["field_rows"].append({
        "field": "spore_statistics", "label": "Spore statistics",
        "baseline": "old", "local": "local", "remote": "cloud",
    })
    # get_conflict_detail removes this row; exercise the UI contract it consumes.
    detail["field_rows"] = [row for row in detail["field_rows"] if row["field"] != "spore_statistics"]
    detail["derived_statistics"] = {"status": "recompute_from_measurements", "rows": [{}]}
    dialog._populate_detail(detail)
    assert "field:spore_statistics" not in dialog._choice_specs
    assert "calculated again" in dialog._status_label.text()


def test_mixed_cloud_field_and_local_measurement_plan_recomputes_statistics(dialog):
    detail = _detail(fields=True)
    detail["field_rows"][0]["field"] = "common_name"
    detail["field_rows"][0]["label"] = "Common name"
    detail["derived_statistics"] = {"status": "recompute_from_measurements", "rows": [{}]}
    dialog._populate_detail(detail)
    dialog._set_choice("field:common_name", "cloud")
    dialog._set_choice("measurement:31", "local")
    dialog._set_choice("image:local:9", "upload")
    dialog._set_choice("image:cloud:cloud-only", "keep_cloud")
    dialog._update_apply_enabled()
    plan = dialog._build_selected_plan()
    assert dialog._apply_btn.isEnabled()
    assert {
        (item["kind"], item.get("field"), item.get("side"), item["choice"])
        for item in plan["items"]
    } >= {
        ("field", "common_name", None, "cloud"),
        ("measurement", None, "matched", "local"),
        ("image", None, "local_only", "upload"),
        ("image", None, "cloud_only", "keep_cloud"),
    }
    assert plan["derived_statistics"] == "recompute_from_measurements"
    assert plan["presentation_policy"] == {
        "gallery_rotation": "local_desktop", "image_order": "local_desktop"
    }
    assert plan["allow_media_deletion"] is False


def test_fixed_token_client_cannot_login_refresh_or_persist(monkeypatch):
    forbidden = []
    for name in ("refresh_login", "login", "_refresh_session_if_possible", "save_credentials", "clear_session", "clear_credentials"):
        monkeypatch.setattr(
            conflict_ui.SporelyCloudClient,
            name,
            lambda *args, _name=name, **kwargs: forbidden.append(_name),
        )
    monkeypatch.setattr(conflict_ui, "get_app_settings", lambda: {
        "cloud_access_token": _fixed_token(), "cloud_user_id": "user-1",
        "cloud_refresh_token": "refresh-token-that-must-not-be-loaded",
    })
    client = conflict_ui._read_only_cloud_client()
    assert client is not None
    assert isinstance(client, cloud_sync.SporelyReadOnlyCloudClient)
    assert client.refresh_token is None
    # _get on the subclass routes to get_read_only.
    assert client._get.__self__ is client
    assert client._get.__func__ is cloud_sync.SporelyReadOnlyCloudClient._get
    # Belt-and-braces: even calling these directly on the instance is a no-op
    # or raises; nothing observable happens through parent forbidden hooks.
    assert client._refresh_session_if_possible() is False
    assert client.save_credentials() is None
    with pytest.raises(cloud_sync.CloudSyncError):
        client.clear_session()
    with pytest.raises(cloud_sync.CloudSyncError):
        client.login("user", "pw")
    with pytest.raises(cloud_sync.CloudSyncError):
        cloud_sync.SporelyReadOnlyCloudClient.refresh_login("stale-token")
    assert forbidden == []


def test_actual_detail_worker_uses_fixed_token_client(monkeypatch):
    forbidden = []
    monkeypatch.setattr(conflict_ui, "get_app_settings", lambda: {
        "cloud_access_token": _fixed_token(), "cloud_user_id": "user-1",
    })
    for name in ("refresh_login", "login", "_refresh_session_if_possible", "save_credentials", "clear_session", "clear_credentials"):
        monkeypatch.setattr(conflict_ui.SporelyCloudClient, name, lambda *a, _name=name, **k: forbidden.append(_name))
    seen = []
    monkeypatch.setattr(conflict_ui, "get_conflict_detail", lambda client, *args: seen.append(client) or _detail())
    worker = conflict_ui.ConflictDetailWorker(4, "1::cloud", {"local_id": 1, "cloud_id": "cloud"})
    worker.run()
    assert len(seen) == 1 and seen[0].refresh_token is None
    assert isinstance(seen[0], cloud_sync.SporelyReadOnlyCloudClient)
    assert forbidden == []


def test_expired_fixed_token_fails_closed_without_login(monkeypatch):
    calls = []
    monkeypatch.setattr(conflict_ui, "get_app_settings", lambda: {
        "cloud_access_token": _fixed_token(expires_in=-10), "cloud_user_id": "user-1",
    })
    monkeypatch.setattr(conflict_ui.SporelyCloudClient, "login", lambda *a, **k: calls.append("login"))
    monkeypatch.setattr(conflict_ui.SporelyCloudClient, "refresh_login", lambda *a, **k: calls.append("refresh"))
    with pytest.raises(conflict_ui.CloudSyncError, match="Authentication expired"):
        conflict_ui._read_only_cloud_client()
    assert calls == []


def test_actual_cloud_thumbnail_worker_uses_fixed_token_without_refresh(monkeypatch):
    forbidden = []
    monkeypatch.setattr(conflict_ui, "get_app_settings", lambda: {
        "cloud_access_token": _fixed_token(), "cloud_user_id": "user-1",
    })
    for name in ("refresh_login", "login", "_refresh_session_if_possible", "save_credentials", "clear_session", "clear_credentials"):
        monkeypatch.setattr(conflict_ui.SporelyCloudClient, name, lambda *a, _name=name, **k: forbidden.append(_name))

    def download(_client, _source, destination):
        from pathlib import Path
        Path(destination).write_bytes(b"thumbnail-bytes")
        return Path(destination)

    monkeypatch.setattr(conflict_ui.SporelyCloudClient, "download_image_file", download)
    loaded = []
    worker = conflict_ui.ConflictThumbnailWorker(3, "cloud:x", "cloud", "cloud/key.webp")
    worker.loaded.connect(lambda generation, key, data: loaded.append((generation, key, bytes(data))))
    worker.run()
    assert loaded == [(3, "cloud:x", b"thumbnail-bytes")]
    assert forbidden == []


def test_stale_detail_success_and_failure_cannot_replace_current_result(dialog):
    dialog._selection_generation = 20
    dialog._current_detail = _detail(fields=True)
    current_title = dialog._title_label.text()
    dialog._detail_loaded(19, dialog._key(dialog._current_conflict()), _detail(fields=False))
    dialog._detail_failed(19, dialog._key(dialog._current_conflict()), "stale failure")
    assert dialog._current_detail["field_rows"]
    assert dialog._title_label.text() == current_title
    assert not dialog._status_label.isVisible()


def test_closing_invalidates_active_workers_without_waiting(dialog):
    detail_worker = Mock()
    thumbnail_worker = Mock()
    dialog._detail_workers.add(detail_worker)
    dialog._thumbnail_workers.add(thumbnail_worker)
    dialog.reject()
    detail_worker.requestInterruption.assert_called_once_with()
    thumbnail_worker.requestInterruption.assert_called_once_with()
    assert dialog._closing is True


def test_near_identical_gps_drift_is_not_a_conflict():
    assert compare.same_observation("gps_latitude", 10 + 1e-7, 10 + 7e-7)
    assert compare.same_observation("gps_longitude", 20 + 1e-7, 20 + 7e-7)
    assert not compare.same_observation("gps_latitude", 10, 10 + 5e-6)


def test_duplicate_local_cloud_identity_is_reported_and_disables_actions(monkeypatch, dialog):
    local_obs = {"id": 1, "cloud_id": "obs", "date": "2026-01-01"}
    local_images = [
        {"id": 1, "cloud_id": "shared", "filepath": "/tmp/a.jpg", "image_type": "field"},
        {"id": 2, "cloud_id": "shared", "filepath": "/tmp/b.jpg", "image_type": "field"},
    ]
    remote_images = [{"id": "shared", "desktop_id": 1, "image_type": "field", "storage_path": "cloud/a"}]
    monkeypatch.setattr(cloud_sync.ObservationDB, "get_observation", lambda _id: dict(local_obs))
    monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation", lambda _id: copy.deepcopy(local_images))
    monkeypatch.setattr(cloud_sync.MeasurementDB, "get_measurements_for_observation", lambda _id: [])
    monkeypatch.setattr(cloud_sync, "_load_local_measurement_lookup", lambda _id: ({}, {}))
    pass
    monkeypatch.setattr(cloud_sync, "_load_cloud_observation_snapshot", lambda _id: "")

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _id): return dict(local_obs)
        def pull_image_metadata(self, _id, include_deleted_for_sync=False): return copy.deepcopy(remote_images)

    detail = cloud_sync.get_conflict_detail(Client(), 1, "obs")
    assert detail["identity_conflicts"]
    assert any("multiple local images" in reason for pair in detail["identity_conflicts"] for reason in pair["identity_conflict_reasons"])
    dialog._closing = False
    dialog._populate_detail(detail)
    assert not dialog._keep_local_btn.isEnabled()
    assert not dialog._keep_remote_btn.isEnabled()
    assert not dialog._merge_action.isEnabled()
    assert dialog._review_later_btn.isEnabled()


def test_matching_photos_hidden_by_default_and_revealed_by_toggle(dialog):
    detail = _detail(measurement=False)
    detail["image_pairs"] = [
        {"status": "same", "pairing": "authoritative",
         "local": {"local_id": 1, "image_type": "field", "measurement_count": 0},
         "remote": {"cloud_id": "one", "image_type": "field", "measurement_count": 0},
         "measurement_pairs": []}
    ]
    dialog._show_matching_action.setChecked(False)
    dialog._populate_detail(detail)
    # Only the strip of field photos: nothing to decide, nothing to compare.
    assert dialog._rows_layout.count() == 1
    assert "Same on both sides" not in _all_text(dialog)
    dialog._show_matching_action.setChecked(True)
    assert dialog._rows_layout.count() == 2
    assert "Same on both sides" in _text(_rows(dialog)[1])


def test_metadata_details_show_exact_user_fields_not_storage_diagnostics(dialog):
    detail = _detail(measurement=False)
    detail["image_pairs"] = [{
        "status": "metadata_differs", "pairing": "authoritative",
        "local": {"local_id": 1, "cloud_id": "one", "image_type": "microscope", "sort_order": 5, "measurement_count": 0},
        "remote": {"cloud_id": "one", "local_id": 1, "image_type": "microscope", "sort_order": 3, "measurement_count": 0},
        "metadata_diff_details": [
            {"field": "crop_mode", "local": "Fit", "remote": "Fill", "baseline": "Fit", "change_origin": "cloud"},
        ],
        "presentation_differences": [
            {"field": "sort_order", "local": 5, "remote": 3, "automatic_policy": "local_desktop"}
        ],
    }]
    dialog._show_matching_action.setChecked(False)
    dialog._populate_detail(detail)
    cards = _cards(dialog, "image_metadata:1")
    assert "Crop mode: Fit" in _text(cards["local"])
    assert "Crop mode: Fill" in _text(cards["cloud"])
    text = _all_text(dialog)
    assert "photo order differs" in text
    assert "storage" not in text.lower()
    assert dialog._merge_action.isEnabled()


def test_a_measurement_moved_on_both_sides_says_so_for_each_side(dialog):
    detail = _detail()
    comparison = detail["measurement_pairs"][0]
    comparison["change_origin"] = "both"
    comparison["geometry_local"] = "Length and width axes moved"
    comparison["geometry_cloud"] = "Length axis moved differently"
    dialog._populate_detail(detail)
    cards = _cards(dialog, "measurement:31")
    assert "Both lines moved" in _text(cards["local"])
    assert "Length line moved differently" in _text(cards["cloud"])


@pytest.mark.parametrize(("text", "other", "marked"), [
    ("On a mossy birch stump", "On a birch stump", ["mossy"]),
    ("On a birch stump", "On a mossy birch stump", []),
    ("8.40 µm × 5.10 µm", "8.90 µm × 5.10 µm", ["8.40"]),
    ("Congo red", "Melzer's reagent", ["Congo red"]),
    ("Bleeding fairy helmet", "", ["Bleeding fairy helmet"]),
    ("a  b", "a b", ["&nbsp;&nbsp;"]),
    ("<b>x</b> & y", "z", ["&lt;b&gt;x&lt;/b&gt; &amp; y"]),
])
def test_only_what_differs_is_marked_and_user_text_is_escaped(text, other, marked):
    shown = conflict_ui._difference_html(text, other, "M")
    assert conflict_ui.re.findall(r'<span style="M">(.*?)</span>', shown) == marked
    plain = conflict_ui.html.unescape(conflict_ui.re.sub(r"<[^>]+>", "", shown)).replace("\xa0", " ")
    assert plain == text


def test_clicking_a_card_chooses_its_side_and_shows_it(qtbot, dialog):
    detail = _detail(fields=True, measurement=False)
    detail["image_pairs"] = []
    dialog._populate_detail(detail)
    dialog.show()
    cards = _cards(dialog, "field:notes")
    text = cards["cloud"].findChild(conflict_ui.QLabel)
    qtbot.mouseClick(text, conflict_ui.Qt.LeftButton)       # on the text, not on the round button
    assert dialog._selected_choice("field:notes") == "cloud"
    assert (cards["local"].property("chosen"), cards["cloud"].property("chosen")) == ("no", "yes")
    qtbot.mouseClick(cards["local"], conflict_ui.Qt.LeftButton)
    assert dialog._selected_choice("field:notes") == "local"
    assert (cards["local"].property("chosen"), cards["cloud"].property("chosen")) == ("yes", "no")


def test_a_click_beside_the_actions_of_a_one_sided_photo_chooses_nothing(qtbot, dialog):
    dialog._populate_detail(_detail(measurement=False))
    dialog.show()
    [card] = _cards(dialog, "image:local:9").values()
    qtbot.mouseClick(card.findChild(conflict_ui.PhotoThumb), conflict_ui.Qt.LeftButton)
    assert dialog._selected_choice("image:local:9") is None
    # Its text chooses an action, like its round button.
    text = next(label for label in card.findChildren(conflict_ui.QLabel) if label.text() == "Leave it only on this computer")
    qtbot.mouseClick(text, conflict_ui.Qt.LeftButton)
    assert dialog._selected_choice("image:local:9") == "keep_local"


def test_showing_what_is_the_same_keeps_the_choices(dialog):
    from tools.review_ui.scenarios.conflicts import _dependents_detail

    detail = _dependents_detail()
    detail["image_pairs"] = _detail()["image_pairs"]
    dialog._populate_detail(detail)
    chosen = {"field:genus": "local", "field:red_list_category": "cloud", "measurement:31": "cloud",
              "image:local:9": "keep_local"}
    for key, value in chosen.items():
        dialog._set_choice(key, value)
    before = dialog._build_selected_plan()
    dialog._show_matching_action.setChecked(True)
    assert dialog._build_selected_plan() == before
    dialog._show_matching_action.setChecked(False)
    assert {key: dialog._selected_choice(key) for key in chosen} == chosen


def test_the_same_photo_shown_twice_is_loaded_once(dialog, monkeypatch):
    started = []
    monkeypatch.setattr(conflict_ui.ConflictThumbnailWorker, "start", lambda self: started.append(self.cache_key))
    dialog._thumbnail_cache.clear()
    dialog._populate_detail(_detail())
    assert sorted(started) == ["cloud:cloud-only", "cloud:image-cloud-8", "local:8", "local:9"]
    thumbs = [t for t in _thumbs(dialog) if t.image.get("cloud_id") == "cloud-only"]
    assert len(thumbs) == 2
    dialog._thumbnail_failed(dialog._selection_generation, "cloud:cloud-only", "gone")
    assert {thumb.text() for thumb in thumbs} == {"Photo not available"}


def test_a_conflict_in_a_note_shows_the_photos_and_the_common_name(dialog):
    detail = _detail(fields=True, measurement=False)
    detail["image_pairs"] = []
    detail["photo_pairs"] = [{
        "status": "metadata_differs", "pairing": "authoritative",
        "local": {"local_id": 5, "cloud_id": "c5", "image_type": "field"},
        "remote": {"cloud_id": "c5", "image_type": "field"},
    }]
    detail["local_observation"] = {"genus": "Inonotus", "species": "obliquus", "common_name": "kreftkjuke",
                                   "date": "2026-12-25 11:35", "location": "Aure"}
    dialog._populate_detail(detail)
    assert [thumb.side for thumb in _thumbs(dialog)] == ["local", "cloud"]
    assert dialog._identity_label.text() == "kreftkjuke · 2026-12-25 · 11:35 · Aure"
    # A single photo is shown whole, not cropped to the wide frame.
    thumb = _thumbs(dialog)[0]
    photo = conflict_ui.QPixmap(90, 160)
    photo.fill(QColor("red"))
    conflict_ui.QPainter(photo).fillRect(0, 0, 90, 8, QColor("blue"))
    thumb.resize(500, 260)
    thumb.show_photo(photo)
    drawn = thumb.grab().toImage()
    ratio = drawn.devicePixelRatio()
    assert drawn.pixelColor(int(250 * ratio), int(3 * ratio)).blue() > 200  # the photo's top edge
    assert drawn.pixelColor(int(250 * ratio), int(255 * ratio)).red() > 200
    assert drawn.pixelColor(int(20 * ratio), int(130 * ratio)) != QColor("red")  # beside the photo
    # The photo is only shown: it asks for no choice.
    assert all(key.startswith("field:") for key in dialog._choice_groups)


def test_the_common_name_is_the_shown_species_own():
    identity = conflict_ui._conflict_identity({
        "local_observation": {"genus": "Inonotus", "species": "obliquus", "common_name": ""},
        "remote_observation": {"genus": "Fomes", "species": "fomentarius", "common_name": "knuskkjuke"},
    })
    assert (identity["species"], identity["common_name"]) == ("Inonotus obliquus", "")
    only_common = conflict_ui._conflict_identity({"local_observation": {"common_name": "kreftkjuke"}})
    assert (only_common["species"], only_common["common_name"]) == ("kreftkjuke", "")
    guess = conflict_ui._conflict_identity({"local_observation": {
        "genus": "Fomes", "species": "", "common_name": "knuskkjuke", "species_guess": "Inonotus obliquus"}})
    assert (guess["species"], guess["common_name"]) == ("Inonotus obliquus", "")


def test_the_strip_uses_each_sides_own_photo_type(dialog):
    detail = _detail(fields=True, measurement=False)
    detail["image_pairs"] = []
    detail["photo_pairs"] = [{
        "status": "metadata_differs", "pairing": "authoritative",
        "local": {"local_id": 5, "cloud_id": "c5", "image_type": "microscope"},
        "remote": {"cloud_id": "c5", "image_type": "field"},
    }]
    dialog._populate_detail(detail)
    assert [thumb.side for thumb in _thumbs(dialog)] == ["cloud"]


def test_each_side_of_the_strip_is_drawn_from_its_own_file(dialog, monkeypatch):
    started = []
    monkeypatch.setattr(conflict_ui.ConflictThumbnailWorker, "start",
                        lambda self: started.append((self.cache_key, self.source)))
    detail = _detail(fields=True, measurement=False)
    detail["image_pairs"] = [{
        "status": "same",
        "local": {"local_id": 1, "cloud_id": "one", "image_type": "field", "thumbnail_source": "here.jpg"},
        "remote": {"local_id": 1, "cloud_id": "one", "image_type": "field", "thumbnail_source": "cloud/one.webp"}}]
    dialog._populate_detail(detail)
    assert started == [("local:1", "here.jpg"), ("cloud:one", "cloud/one.webp")]


def _png():
    from PySide6.QtGui import QImage

    image = QImage(40, 20, QImage.Format_RGB32)
    image.fill(QColor("#a5524c"))
    data = QByteArray()
    buffer = conflict_ui.QBuffer(data)
    buffer.open(conflict_ui.QIODevice.WriteOnly)
    image.save(buffer, "PNG")
    return data


def test_a_photo_with_many_measurements_is_decoded_once(dialog, monkeypatch):
    monkeypatch.setattr(conflict_ui.ConflictThumbnailWorker, "start",
                        lambda self: self.loaded.emit(self.generation, self.cache_key, _png()))
    decoded = []
    decode = conflict_ui._decode_preview
    monkeypatch.setattr(conflict_ui, "_decode_preview", lambda data: decoded.append(1) or decode(data))
    dialog._thumbnail_cache.clear()
    detail = _detail()
    detail["image_pairs"] = detail["image_pairs"][:1]
    detail["image_pairs"][0]["measurement_conflicts"] = [
        {**_measurement_conflict(), "local_id": number, "cloud_id": f"m{number}"} for number in range(1, 21)]
    dialog._populate_detail(detail)
    thumbs = _thumbs(dialog)
    assert len(thumbs) == 40 and all(thumb._photo is not None for thumb in thumbs)
    assert len(decoded) == 2
    assert len({thumb._photo.cacheKey() for thumb in thumbs}) == 2


def test_two_long_rewritten_notes_are_compared_quickly():
    text, other = (" ".join(f"{word}{n}" for n in range(3000)) for word in ("a", "b"))
    started = time.perf_counter()
    assert conflict_ui._difference_html(text, other, "M") == f'<span style="M">{text}</span>'
    # One changed word in a long note is still found.
    assert conflict_ui._difference_html(text, text.replace("a1500 ", "x "), "M").count("<span") == 1
    assert time.perf_counter() - started < 2


def test_a_measurement_on_different_photos_shows_each_sides_own_photo(dialog):
    detail = _detail()
    detail["image_pairs"].append({
        "status": "same", "local": {"local_id": 12, "cloud_id": "image-cloud-12", "image_type": "microscope"},
        "remote": {"local_id": 12, "cloud_id": "image-cloud-12", "image_type": "microscope"}})
    detail["measurement_pairs"][0]["cloud_image_id"] = "image-cloud-12"
    dialog._populate_detail(detail)
    cards = _cards(dialog, "measurement:31")
    assert cards["local"].findChild(conflict_ui.PhotoThumb).image["local_id"] == 8
    assert cards["cloud"].findChild(conflict_ui.PhotoThumb).image["cloud_id"] == "image-cloud-12"


def test_lines_that_differ_without_an_earlier_state_show_where_they_are(dialog):
    detail = _detail()
    comparison = detail["measurement_pairs"][0]
    comparison.update(baseline_values=None, geometry_local="Current geometry", geometry_cloud="Current geometry",
                      fields=["p1_x"])
    comparison["local_values"] = {"length_um": 8.4, "p1_x": 3, "p1_y": 1}
    comparison["remote_values"] = {"length_um": 8.4, "p1_x": 5, "p1_y": 1}
    dialog._populate_detail(detail)
    cards = _cards(dialog, "measurement:31")
    assert "The lines are placed differently" in _text(cards["local"])
    assert "(3, 1)" in _text(cards["local"]) and "(5, 1)" in _text(cards["cloud"])


def test_a_one_sided_measurement_says_what_type_it_is(dialog):
    from tools.review_ui.scenarios.conflicts import _moved_photo_detail

    detail = _moved_photo_detail()
    detail["measurement_pairs"][0]["remote_values"] = {"length_um": 10.0, "measurement_type": "calibration"}
    dialog._populate_detail(detail)
    [card] = _cards(dialog, "measurement:cloud:measurement-cloud-31").values()
    assert "10.00 µm" in _text(card) and "calibration" in _text(card)


def test_the_arrows_step_through_the_observations(dialog):
    assert dialog._position_label.text() == "Observation 1 of 2"
    assert not dialog._previous_btn.isEnabled()
    dialog._next_btn.click()
    assert dialog._current_conflict()["local_id"] == 671
    assert dialog._position_label.text() == "Observation 2 of 2"
    assert not dialog._next_btn.isEnabled()
    dialog._previous_btn.click()
    assert dialog._current_conflict()["local_id"] == 593


def test_after_an_apply_the_next_observation_can_be_decided_later(dialog, monkeypatch):
    dialog._populate_detail(_detail())
    dialog._keep_local_btn.click()
    _patch_inline_apply(monkeypatch, resolver=lambda *a, **k: {"applied": True})
    dialog._apply_selected_changes()
    assert dialog._current_conflict()["local_id"] == 671
    assert dialog._review_later_btn.isEnabled()
    assert dialog._position_label.isHidden()        # one left: no arrows


def test_an_apply_in_progress_locks_the_choices_and_the_arrows(dialog, monkeypatch):
    dialog._populate_detail(_detail())
    dialog._keep_local_btn.click()
    monkeypatch.setattr(conflict_ui.ConflictPlanApplyWorker, "start", lambda self: None)
    dialog._apply_selected_changes()
    assert not dialog._next_btn.isEnabled()
    assert not dialog._show_matching_action.isEnabled()
    dialog._on_apply_failed("changed meanwhile")
    assert dialog._next_btn.isEnabled() and dialog._show_matching_action.isEnabled()
    assert dialog._selected_choice("measurement:31") == "local"


@pytest.mark.parametrize("dark", [False, True])
def test_the_mark_has_readable_contrast(dialog, dark):
    palette = dialog.palette()
    palette.setColor(conflict_ui.QPalette.Window, QColor("#202124" if dark else "#f8fafc"))
    dialog.setPalette(palette)
    background, foreground = (QColor(value) for value in conflict_ui.re.findall(
        r"#[0-9a-f]{6}", conflict_ui._mark_css(dialog)))

    def luminance(color):
        return 0.2126 * color.redF() + 0.7152 * color.greenF() + 0.0722 * color.blueF()
    assert abs(luminance(background) - luminance(foreground)) > 0.45


def test_every_displayed_coordinate_difference_is_visible():
    local = 59.9139000
    cloud = 59.9139050
    assert not compare.same_observation("gps_latitude", local, cloud)
    assert conflict_ui._format_compare_value("gps_latitude", local) != conflict_ui._format_compare_value("gps_latitude", cloud)


def test_a_statistics_only_review_can_be_applied(dialog):
    # (Codex round 8, P2 16.) No chooser: applying recomputes the statistics.
    detail = _detail(fields=False, measurement=False)
    detail["image_pairs"] = []
    detail["derived_statistics"] = {"status": "recompute_from_measurements"}
    dialog._populate_detail(detail)

    assert dialog._choice_specs == {}
    assert dialog._apply_btn.isEnabled()
    assert dialog._build_selected_plan()["derived_statistics"] == "recompute_from_measurements"


def _photo_pair_with(details):
    return {
        "status": "metadata_differs", "pairing": "authoritative",
        "local": {"local_id": 1, "cloud_id": "one", "image_type": "microscope", "sort_order": 1, "measurement_count": 0},
        "remote": {"cloud_id": "one", "local_id": 1, "image_type": "microscope", "sort_order": 1, "measurement_count": 0},
        "metadata_diff_details": details,
    }


def test_a_whole_photo_choice_shows_what_each_side_overwrites(dialog):
    """Owner refinement 2026-12-18: the photo is decided whole, so the
    dialog says what each choice sends or replaces, including the fields
    only the other side changed."""
    detail = _detail(measurement=False)
    detail["image_pairs"] = [_photo_pair_with([
        {"field": "notes", "local": "dev", "remote": "base", "baseline": "base", "change_origin": "local"},
        {"field": "stain", "local": "Congo red", "remote": "Melzer", "baseline": "Congo red", "change_origin": "cloud"},
        {"field": "mount_medium", "local": "Water", "remote": "KOH", "baseline": "Glycerol", "change_origin": "both"},
    ])]
    dialog._populate_detail(detail)
    device = _named(dialog, "consequenceDevice")
    cloud = _named(dialog, "consequenceCloud")
    assert device is not None and cloud is not None
    assert device.text() == "Replaces changes made in the cloud: Stain, Mount medium"
    assert cloud.text() == "Replaces changes made on this computer: Notes, Mount medium"
    # The choice itself is still one selector for the whole photo.
    buttons = dialog._choice_groups["image_metadata:1"].buttons()
    assert sorted(str(b.property("choice_value")) for b in buttons) == ["cloud", "local"]
    dialog._set_choice("image_metadata:1", "local")
    assert dialog._choice_groups["image_metadata:1"].checkedButton().property("choice_value") == "local"


def test_a_photo_without_an_earlier_state_says_the_origin_is_unknown(dialog):
    detail = _detail(measurement=False)
    detail["image_pairs"] = [_photo_pair_with([
        {"field": "notes", "local": "a", "remote": "b", "baseline": None, "change_origin": "baseline_unavailable"},
    ])]
    dialog._populate_detail(detail)
    assert _named(dialog, "consequenceDevice") is None
    assert "Not known which side changed" in _all_text(dialog)
