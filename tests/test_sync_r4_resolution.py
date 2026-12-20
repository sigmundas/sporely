"""R4: a conflict resolution as a local rebase (redesign §11.4).

Apply (``apply_resolution``) makes no network call. In one committer
transaction it checks what the comparison showed, rebases the decided units'
baselines onto the cloud rows shown, takes cloud-side choices locally, records
local-side choices as intents, and ends the decided reviews; the ordinary sync
then sends what is left. The real client, ``push_all`` and SQLite run against
the interleaving fake cloud (the D0 server double).
"""
from __future__ import annotations

import json

import pytest

from database import observation_sync_state as state
from database.schema import get_connection
from tests.sync_state_helpers import under_review
from tests.test_cloud_sync_interleavings import _cloud, _desktop_edit, _linked
from tests.test_sync_key_child_identity import (
    _push,
    _row,
    _set,
    two_desktops,  # noqa: F401  (fixture)
)
from utils import cloud_sync


def _saves(cloud) -> list[dict]:
    return [r["payload"] for r in cloud.requests if r["path"] == "rpc/save_observation"]


def _notes_conflict():
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    client = cloud.client()
    assert _push(client, images=False)["errors"], "the conflict is reviewed"
    assert under_review(_row("observations", obs_id))
    return cloud, client, obs_id, obs_cloud_id


def _plan(detail, **choices) -> dict:
    return {"baseline": detail["plan_baseline"],
            "items": [{"kind": "field", "field": field, "choice": side} for field, side in choices.items()]}


def _intents(obs_id) -> dict:
    conn = get_connection()
    try:
        return {unit: json.loads(context or "{}") for unit, context in conn.execute(
            "SELECT unit, context FROM observation_sync_intents WHERE observation_id = ?", (obs_id,))}
    finally:
        conn.close()


def _baseline(obs_cloud_id) -> dict:
    return json.loads(cloud_sync._load_cloud_observation_snapshot(str(obs_cloud_id)) or "{}").get("observation") or {}


def test_apply_writes_nothing_to_the_cloud_and_the_choice_survives_until_the_sync(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.requests.clear()

    result = cloud_sync.apply_resolution(obs_id, _plan(detail, notes="local"))

    assert result["applied"] and result["pending"]
    assert cloud.requests == [], "Apply makes no network call"
    local = _row("observations", obs_id)
    assert not under_review(local) and local["sync_status"] == "dirty"
    assert local["notes"] == "desktop note"
    assert _baseline(obs_cloud_id)["notes"] == "web note", "rebased onto the cloud value shown"
    assert "notes" in _intents(obs_id), "the choice is recorded: an app stop before the sync keeps it"

    # The next ordinary sync (here a later one: the app stopped in between)
    # sends it as a one-sided local change.
    _push(cloud.client(), images=False)
    assert _cloud(cloud, obs_cloud_id)["notes"] == "desktop note"
    assert [set(save["p_changes"]) for save in _saves(cloud)] == [{"notes"}]
    assert _row("observations", obs_id)["sync_status"] == "synced"


def test_a_cloud_choice_is_taken_locally_and_needs_no_write(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.requests.clear()

    cloud_sync.apply_resolution(obs_id, _plan(detail, notes="cloud"))

    local = _row("observations", obs_id)
    assert local["notes"] == "web note" and not under_review(local)
    assert "notes" not in _intents(obs_id)
    _push(cloud.client(), images=False)
    assert _saves(cloud) == [] and _row("observations", obs_id)["sync_status"] == "synced"


def test_an_edit_after_the_comparison_refuses_the_apply(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    _desktop_edit(obs_id, habitat="edited meanwhile")
    before = _baseline(obs_cloud_id)

    with pytest.raises(cloud_sync.CloudSyncError, match="changed since the comparison"):
        cloud_sync.apply_resolution(obs_id, _plan(detail, notes="local"))

    assert under_review(_row("observations", obs_id))
    assert _baseline(obs_cloud_id) == before, "nothing was applied"


def test_a_review_opened_after_the_comparison_over_a_decided_unit_refuses(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, [state.WHOLE_ROW_REVIEW], reasons=["opened since"])
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(cloud_sync.CloudSyncError, match="review_opened"):
        cloud_sync.apply_resolution(obs_id, _plan(detail, notes="local"))
    assert "notes" in state.review_units(get_connection().cursor(), obs_id)


def test_an_outstanding_save_refuses_the_apply(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    conn = get_connection()
    try:
        state.store_save_attempt(conn.cursor(), obs_id, {"mutation_id": "m-1", "request": {}})
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(cloud_sync.CloudSyncError, match="save_outstanding"):
        cloud_sync.apply_resolution(obs_id, _plan(detail, notes="local"))


def test_an_undecided_unit_keeps_its_review_and_baseline(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    _set("observations", obs_id, notes="desktop note", habitat="desktop habitat", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note", habitat="web habitat")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    cloud_sync.apply_resolution(obs_id, _plan(detail, notes="local"))

    units = state.review_units(get_connection().cursor(), obs_id)
    assert "habitat" in units and "notes" not in units
    assert _baseline(obs_cloud_id)["habitat"] == "first habitat"
    # The ordinary save waits while a unit of the row is under review (the
    # review rule): nothing goes over the undecided habitat, and the notes
    # choice stays recorded until it can be sent.
    _push(cloud.client(), images=False)
    row = _cloud(cloud, obs_cloud_id)
    assert row["habitat"] == "web habitat"
    assert "notes" in _intents(obs_id)


def test_a_cloud_country_beside_a_local_point_is_restated_by_the_save(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _desktop_edit(obs_id, gps_latitude=51.10, gps_longitude=10.40, country_code="DE")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=60.30, country_code="SE")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    fields = {row["field"] for row in detail["field_rows"]}
    assert {"gps_latitude", "country_code"} <= fields, fields

    cloud_sync.apply_resolution(obs_id, _plan(detail, gps_latitude="local", country_code="cloud"))

    assert _intents(obs_id).get("geography") == {"restate": True}
    cloud.requests.clear()
    _push(cloud.client(), images=False)
    [save] = _saves(cloud)
    assert save["p_location"]["country_code"] == "SE", save
    row = _cloud(cloud, obs_cloud_id)
    assert (row["gps_latitude"], row["country_code"]) == (51.10, "SE")
    assert _row("observations", obs_id)["country_code"] == "SE"


def test_identical_copies_under_review_are_acknowledged_by_the_gate(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="same")
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, ["notes"], reasons=["test"])
        conn.commit()
    finally:
        conn.close()
    cloud.requests.clear()

    manual, errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])

    assert manual == [] and errors == []
    assert not under_review(_row("observations", obs_id))
    assert _saves(cloud) == [] and not [r for r in cloud.requests if r["method"] in {"POST", "PATCH"}]


def test_the_gate_runs_no_automatic_plan(two_desktops):
    """One-sided work beside a manual conflict is the ordinary sync's: the
    gate writes nothing."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note", habitat="web habitat")
    client = cloud.client()
    _push(client, images=False)
    cloud.requests.clear()

    manual, errors = cloud_sync.finalize_sync_candidates(client, [{"local_id": obs_id, "cloud_id": obs_cloud_id}])

    assert [m["local_id"] for m in manual] == [obs_id] and errors == []
    assert not [r for r in cloud.requests if r["method"] in {"POST", "PATCH"}]


def test_a_plan_without_its_comparison_or_with_media_deletion_is_refused(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    with pytest.raises(cloud_sync.CloudSyncError, match="comparison"):
        cloud_sync.apply_resolution(obs_id, {"items": [{"kind": "field", "field": "notes", "choice": "local"}]})
    with pytest.raises(cloud_sync.CloudSyncError, match="media deletion"):
        cloud_sync.apply_resolution(obs_id, {**_plan(detail, notes="local"), "allow_media_deletion": True})
    assert under_review(_row("observations", obs_id))
