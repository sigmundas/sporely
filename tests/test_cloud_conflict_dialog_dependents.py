"""The conflict dialog's dependent rows (owner decision 2026-12-17): the
assessment shown with the taxon, the country with the point, and the
classified fields outside the per-field list. The detail comes from the
real ``get_conflict_detail`` over the fake cloud; the production dialog
widget is driven by its choosers; the plan it builds is applied by the
real executor."""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PySide6.QtWidgets import QApplication

import ui.cloud_conflict_dialog as conflict_ui
from tests.sync_state_helpers import under_review
from tests.test_cloud_sync_interleavings import _cloud, _linked
from tests.test_sync_key_child_identity import _push, _row, _set, two_desktops  # noqa: F401
from utils import cloud_sync


@pytest.fixture(scope="module")
def app():
    return QApplication.instance() or QApplication([])


def _dialog(app, monkeypatch, detail):
    monkeypatch.setattr(conflict_ui, "get_app_settings", lambda: {})
    monkeypatch.setattr(conflict_ui.ConflictDetailWorker, "start", lambda self: None)
    monkeypatch.setattr(conflict_ui.ConflictThumbnailWorker, "start", lambda self: None)
    dialog = conflict_ui.CloudConflictDialog(conflicts=[{"local_id": detail["local_id"],
                                                         "cloud_id": detail["cloud_id"]}])
    dialog._populate_detail(detail)
    app.processEvents()
    return dialog


def _taxon_and_assessment_conflict():
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, genus="Mycena", red_list_category="EN", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius", red_list_category="VU",
                         red_list_categories_json={"NO": "VU"})
    client = cloud.client()
    assert _push(client, images=False)["errors"]
    return cloud, client, obs_id, obs_cloud_id


def test_the_assessment_row_follows_the_taxon_choice_until_chosen_apart(app, monkeypatch, two_desktops):
    cloud, client, obs_id, obs_cloud_id = _taxon_and_assessment_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    fields = [row["field"] for row in detail["field_rows"]]
    assert "genus" in fields and "red_list_category" in fields and "red_list_categories_json" in fields
    dialog = _dialog(app, monkeypatch, detail)
    try:
        assert "field:red_list_categories_json" not in dialog._choice_groups, "one chooser for the unit"
        dialog._set_choice("field:genus", "local")
        assert dialog._selected_choice("field:red_list_category") == "local"
        dialog._set_choice("field:genus", "cloud")
        assert dialog._selected_choice("field:red_list_category") == "cloud"
        dialog._set_choice("field:red_list_category", "local")          # chosen apart
        dialog._set_choice("field:genus", "local")
        dialog._set_choice("field:genus", "cloud")
        assert dialog._selected_choice("field:red_list_category") == "local", "the user's own choice stays"
    finally:
        dialog.close()


@pytest.mark.parametrize(("taxon", "assessment", "expected"), [
    ("local", None, ("Mycena", "EN")),
    ("cloud", None, ("Cortinarius", "VU")),
    ("local", "cloud", ("Mycena", "VU")),        # the cloud assessment chosen for the new taxon
    ("cloud", "local", ("Cortinarius", "EN")),   # the local assessment chosen for the cloud taxon
])
def test_the_dialogs_plan_settles_the_pair_as_chosen(app, monkeypatch, two_desktops, taxon, assessment, expected):
    cloud, client, obs_id, obs_cloud_id = _taxon_and_assessment_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    dialog = _dialog(app, monkeypatch, detail)
    try:
        for key in list(dialog._choice_groups):
            if key.startswith("field:") and dialog._choice_units.get(key) == "identity":
                dialog._set_choice(key, taxon)
        if assessment:
            dialog._set_choice("field:red_list_category", assessment)
        for key in list(dialog._choice_groups):
            if dialog._selected_choice(key) is None:
                dialog._set_choice(key, taxon)
        plan = dialog._build_selected_plan()
    finally:
        dialog.close()

    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan=plan)

    assert result["settled"], result
    row, local = _cloud(cloud, obs_cloud_id), _row("observations", obs_id)
    assert (row["genus"], row["red_list_category"]) == expected
    assert (local["genus"], local["red_list_category"]) == expected
    _push(client, images=False)
    assert not under_review(_row("observations", obs_id))


def test_a_pure_assessment_conflict_is_offered_and_resolved(app, monkeypatch, two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, red_list_category="EN", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="VU")
    client = cloud.client()
    assert _push(client, images=False)["errors"]
    manual, errors = cloud_sync.finalize_sync_candidates(client, [{"local_id": obs_id, "cloud_id": obs_cloud_id}])
    assert errors == [] and len(manual) == 1
    dialog = _dialog(app, monkeypatch, manual[0]["detail"])
    try:
        dialog._set_choice("field:red_list_category", "cloud")
        plan = dialog._build_selected_plan()
    finally:
        dialog.close()
    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan=plan)
    assert result["settled"], result
    assert _row("observations", obs_id)["red_list_category"] == "VU"


def test_a_country_row_follows_the_point(app, monkeypatch, two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _set("observations", obs_id, gps_latitude=51.10, gps_longitude=10.40, country_code="DE", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=52.37, gps_longitude=4.90,
                         country_code="NL", region_id=None)
    client = cloud.client()
    assert _push(client, images=False)["errors"]
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    dialog = _dialog(app, monkeypatch, detail)
    try:
        assert "field:country_code" in dialog._choice_groups
        dialog._set_choice("field:gps_latitude", "cloud")
        assert dialog._selected_choice("field:country_code") == "cloud"
        plan = dialog._build_selected_plan()
    finally:
        dialog.close()
    assert cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan=plan)["settled"]
    local = _row("observations", obs_id)
    assert (local["gps_latitude"], local["country_code"]) == (52.37, "NL")


def test_a_longitude_only_point_row_has_its_chooser(app, monkeypatch, two_desktops):
    """Round 4, finding 12."""
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _set("observations", obs_id, country_code="SE", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_longitude=11.50)
    client = cloud.client()
    _push(client, images=False)
    manual, _errors = cloud_sync.finalize_sync_candidates(client, [{"local_id": obs_id, "cloud_id": obs_cloud_id}])
    detail = manual[0]["detail"]
    dialog = _dialog(app, monkeypatch, detail)
    try:
        assert "field:gps_longitude" in dialog._choice_groups or "field:gps_latitude" in dialog._choice_groups
        for key in list(dialog._choice_groups):
            dialog._set_choice(key, "cloud")
        plan = dialog._build_selected_plan()
    finally:
        dialog.close()
    assert cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan=plan)["settled"]


def test_clicking_the_selected_dependent_side_keeps_it(app, monkeypatch, two_desktops):
    """Round 4, finding 17."""
    cloud, client, obs_id, obs_cloud_id = _taxon_and_assessment_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    dialog = _dialog(app, monkeypatch, detail)
    try:
        dialog._set_choice("field:genus", "local")
        group = dialog._choice_groups["field:red_list_category"]
        [local_button] = [b for b in group.buttons() if b.property("choice_value") == "local"]
        assert local_button.isChecked()
        local_button.click()                     # the already-selected side, by the user
        dialog._set_choice("field:genus", "cloud")
        assert dialog._selected_choice("field:red_list_category") == "local"
    finally:
        dialog.close()


def test_the_rows_of_one_unit_are_chosen_from_one_side(app, monkeypatch, two_desktops):
    """Round 5, P3: genus and species choosers move together."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria")
    _set("observations", obs_id, genus="Mycena", species="pura", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Boletus", species="edulis")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    dialog = _dialog(app, monkeypatch, detail)
    try:
        dialog._set_choice("field:genus", "local")
        dialog._set_choice("field:species", "cloud")
        assert dialog._selected_choice("field:genus") == "cloud"
    finally:
        dialog.close()
