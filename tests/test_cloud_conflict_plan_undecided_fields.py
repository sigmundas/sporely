"""A conflict plan never moves the baseline past an observation field it left
undecided.

Found reviewing PR #112 (2026-12-13): the gate (``finalize_sync_candidates``)
ran the automatic part of a conflict and ``resolve_conflict_plan`` then stored
a fresh copy of the whole cloud row as the baseline. A field edited on both
sides, which the automatic plan does not decide, so read as a local-only
change: the dialog never showed it, the row was stamped synced, and the next
push of the row would have sent the desktop value over the web edit. A
cloud-only change a reviewed plan left out was likewise recorded as already
seen and never reached the desktop.

The real client, ``push_all``, ``pull_all``, ``finalize_sync_candidates``,
``resolve_conflict_plan`` and SQLite run against the shared fake cloud of
``test_sync_key_child_identity``; the identity case uses the fake cloud of
``test_cloud_identity_cloud_release_refusal``, whose identity RPCs apply the
server's guards.
"""
from __future__ import annotations

import json

import pytest

from utils import cloud_sync
from tests.sync_state_helpers import record_review_like_the_push, under_review
from utils.taxon_identity import TaxonIdentity
from tests.test_cloud_identity_cloud_release_refusal import (
    _DESKTOP_ONLY_ID,
    _IN_CLOUD_RELEASE_ID,
    ScopedReleaseCloud,
    _resolved_observation,
    installed_release_maps_the_tuple,  # noqa: F401  (fixture)
)
from tests.test_sync_key_child_identity import (
    ChildCloud,
    _observation,
    _push,
    _row,
    _set,
    two_desktops,  # noqa: F401  (fixture)
)

_WEB_ONLY_ID = 77777


def _baseline_observation(obs_cloud_id) -> dict:
    snapshot = json.loads(cloud_sync._load_cloud_observation_snapshot(str(obs_cloud_id)) or '{}')
    return snapshot.get("observation") or {}


def _linked_observation(cloud=None, **values) -> tuple:
    obs_id = _observation(**values)
    cloud = cloud or ChildCloud()
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    assert obs_cloud_id
    return cloud, obs_id, str(obs_cloud_id)


def _cloud_row(cloud, obs_cloud_id) -> dict:
    return cloud.client().get_observation(obs_cloud_id)


def _manual_fields(candidate: dict) -> list[str]:
    return [row["field"] for row in candidate["detail"]["field_rows"]]


# ── The gate: automatic work beside a manual field conflict ──────────────────

def test_automatic_work_beside_a_manual_field_keeps_the_field_in_review(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked_observation(notes="first note", habitat="first habitat")
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note", habitat="web habitat")
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)

    manual, errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )

    assert errors == []
    assert _row("observations", obs_id)["habitat"] == "web habitat", "the automatic part ran"
    assert [c["local_id"] for c in manual] == [obs_id], "the notes conflict still reaches the dialog"
    assert _manual_fields(manual[0]) == ["notes"]
    baseline = _baseline_observation(obs_cloud_id)
    assert baseline["notes"] == "first note", "the baseline kept the undecided field"
    assert baseline["habitat"] == "web habitat", "the decided field moved on"
    row = _row("observations", obs_id)
    assert row["sync_status"] == "dirty"
    assert under_review(row)

    result = _push(cloud.client())

    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note", "never pushed over the web edit"
    assert _row("observations", obs_id)["notes"] == "desktop note"
    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], result["errors"]


def test_automatic_work_beside_a_secondary_field_conflict_keeps_it_for_the_dialog(two_desktops):
    """``habitat_host_genus`` blocks the push when both sides change it. The
    dialog shows it now (a row outside the per-field list, D6); finalize
    runs the automatic part and keeps the row flagged for that choice."""
    cloud, obs_id, obs_cloud_id = _linked_observation(
        habitat="first habitat", habitat_host_genus="Betula",
    )
    _set("observations", obs_id, habitat_host_genus="Alnus", sync_status="dirty")
    cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat_host_genus="Picea", habitat="web habitat",
    )
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)

    manual, errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )

    assert _row("observations", obs_id)["habitat"] == "web habitat", "the automatic part ran"
    assert [m["local_id"] for m in manual] == [obs_id] and errors == []
    assert "habitat_host_genus" in [r["field"] for r in manual[0]["detail"]["field_rows"]]
    assert _baseline_observation(obs_cloud_id)["habitat_host_genus"] == "Betula"
    row = _row("observations", obs_id)
    assert row["sync_status"] == "dirty"
    assert under_review(row)


def test_a_whole_row_review_leaves_every_difference_to_the_user(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked_observation(habitat="first habitat")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)

    manual, errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )

    # A whole-row review (no conflicting unit was named) leaves every
    # difference to the user (the review rule); the choice settles it.
    assert errors == [] and _manual_fields(manual[0]) == ["habitat"]
    result = cloud_sync.resolve_conflict_plan(cloud.client(), obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": manual[0]["detail"]["plan_baseline"],
        "items": [{"kind": "field", "field": "habitat", "choice": "cloud"}],
    })
    assert result["settled"], result
    row = _row("observations", obs_id)
    assert row["habitat"] == "web habitat"
    assert row["sync_status"] == "synced"
    assert row["sync_blocked_reason"] is None


def test_choosing_the_field_afterwards_settles_it(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked_observation(notes="first note", habitat="first habitat")
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note", habitat="web habitat")
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)
    [candidate], _ = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )

    cloud_sync.resolve_conflict_plan(cloud.client(), obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": candidate["detail"]["plan_baseline"],
        "derived_statistics": "unchanged",
        "items": [{"kind": "field", "field": "notes", "choice": "cloud"}],
    })

    assert _row("observations", obs_id)["notes"] == "web note"
    assert _baseline_observation(obs_cloud_id)["notes"] == "web note"
    assert _row("observations", obs_id)["sync_status"] == "synced"
    assert not cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)["has_manual_conflicts"]


def test_automatic_work_beside_a_manual_identity_conflict_keeps_it_in_review(
    two_desktops, installed_release_maps_the_tuple,
):
    cloud = ScopedReleaseCloud(release={_IN_CLOUD_RELEASE_ID, _DESKTOP_ONLY_ID, _WEB_ONLY_ID})
    obs_id = _resolved_observation(_IN_CLOUD_RELEASE_ID)
    _set("observations", obs_id, habitat="first habitat")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    old_key = _baseline_observation(obs_cloud_id)["taxon_identity"]
    # Desktop: another proven resolution. Web: another selection.
    local_identity = TaxonIdentity.from_prefixed_external_id(
        "NBIC:52330", scientific_name="Panaeolina foenisecii",
    ).resolved_to(_DESKTOP_ONLY_ID)
    _set("observations", obs_id, sync_status="dirty", **local_identity.to_row())
    cloud.edit_elsewhere(
        "observations", int(obs_cloud_id),
        selected_sporely_taxon_id=_WEB_ONLY_ID, taxon_identity_state="sporely_v2",
        taxon_identity_source_system="sporely", taxon_identity_namespace="sporely_taxon_id",
        taxon_identity_external_id=str(_WEB_ONLY_ID), taxon_identity_raw_external_id=None,
        habitat="web habitat",
    )
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)

    manual, errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )

    assert errors == []
    assert _row("observations", obs_id)["habitat"] == "web habitat", "the automatic part ran"
    assert [c["local_id"] for c in manual] == [obs_id]
    assert _manual_fields(manual[0]) == [cloud_sync.TAXON_IDENTITY_SYNC_FIELD]
    assert _baseline_observation(obs_cloud_id)["taxon_identity"] == old_key

    _push(cloud.client())

    assert _cloud_row(cloud, obs_cloud_id)["selected_sporely_taxon_id"] == _WEB_ONLY_ID
    assert not cloud.identity_rpcs()[1:], "no identity RPC after the first push"
    assert _row("observations", obs_id)["sporely_taxon_id"] == _DESKTOP_ONLY_ID


# ── A reviewed plan that leaves an automatic change out ──────────────────────

def test_cloud_only_change_left_out_of_a_plan_still_reaches_the_desktop(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked_observation(notes="first note", habitat="first habitat")
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note", habitat="web habitat")
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    # Only the manual choice: the cloud-only habitat change is not in the plan.
    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "derived_statistics": "unchanged",
        "items": [{"kind": "field", "field": "notes", "choice": "local"}],
    })

    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "desktop note"
    assert _baseline_observation(obs_cloud_id)["habitat"] == "first habitat", "not recorded as seen"
    row = _row("observations", obs_id)
    assert row["sync_status"] == "dirty" and not row["sync_blocked_reason"]
    after = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    assert [(e["field"], e["action"]) for e in after["automatic_decisions"]["fields"]] == [
        ("habitat", "pull_cloud"),
    ]


# ── The rule itself ───────────────────────────────────────────────────────────

def test_a_location_bundle_member_left_undecided_keeps_the_whole_bundle():
    """D3: the plan's save decides by unit. An undecided point conflict stays
    a conflict for the whole point (its baseline is kept, the review open);
    a choice for one coordinate decides the whole point."""
    baseline = {"id": "1", "gps_latitude": 60.0, "gps_longitude": 10.0, "notes": "b"}
    local = {"id": 1, "cloud_id": "1", "gps_latitude": 61.0, "gps_longitude": 10.0, "notes": "b"}
    remote = {"id": "1", "gps_latitude": 62.0, "gps_longitude": 10.0, "notes": "b", "row_version": 3}

    undecided, open_review = cloud_sync.resolution_classification(local, remote, baseline, {})
    decided, decided_review = cloud_sync.resolution_classification(
        local, remote, baseline, {cloud_sync.field_unit("gps_latitude"): cloud_sync.CHOICE_LOCAL},
    )

    assert undecided.decisions == {"point": cloud_sync.DECISION_CONFLICT}
    assert open_review == {"point"}
    assert decided.decisions == {"point": cloud_sync.DECISION_SEND}
    assert decided_review == set()


# ── Automatic work the manual field depends on ────────────────────────────────

def test_a_local_name_edit_behind_an_identity_conflict_waits_for_the_choice(
    two_desktops, installed_release_maps_the_tuple,
):
    cloud = ScopedReleaseCloud(release={_IN_CLOUD_RELEASE_ID, _WEB_ONLY_ID})
    obs_id = _resolved_observation(_IN_CLOUD_RELEASE_ID)
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    # Desktop: renames the genus. Web: selects another taxon, same name.
    _set("observations", obs_id, genus="Panaeolus", sync_status="dirty")
    cloud.edit_elsewhere(
        "observations", int(obs_cloud_id),
        selected_sporely_taxon_id=_WEB_ONLY_ID, taxon_identity_state="sporely_v2",
        taxon_identity_source_system="sporely", taxon_identity_namespace="sporely_taxon_id",
        taxon_identity_external_id=str(_WEB_ONLY_ID), taxon_identity_raw_external_id=None,
        habitat="web habitat",
    )
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)

    manual, errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )

    assert errors == []
    assert _row("observations", obs_id)["habitat"] == "web habitat", "the automatic part ran"
    assert [c["local_id"] for c in manual] == [obs_id]
    assert set(_manual_fields(manual[0])) == {"genus", cloud_sync.TAXON_IDENTITY_SYNC_FIELD}
    remote = _cloud_row(cloud, obs_cloud_id)
    assert remote["genus"] == "Panaeolina", "the name waits for the identity choice"
    assert remote["selected_sporely_taxon_id"] == _WEB_ONLY_ID
    assert _row("observations", obs_id)["sporely_taxon_id"] == _IN_CLOUD_RELEASE_ID


def test_an_undecided_guess_keeps_its_meaning_beside_a_pulled_name(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked_observation(
        genus="Mycena", species="pura", species_guess="Mycena pura",
    )
    _set("observations", obs_id, species_guess="Mycena sp.", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species="rosea")
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)
    client = cloud.client()
    before = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    assert [row["field"] for row in before["field_rows"]] == ["species_guess"]

    manual, errors = cloud_sync.finalize_sync_candidates(
        client, [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )

    assert errors == []
    assert _row("observations", obs_id)["species"] == "rosea", "the automatic part ran"
    assert [c["local_id"] for c in manual] == [obs_id]
    assert _manual_fields(manual[0]) == ["species_guess"]
    _push(cloud.client())
    assert _cloud_row(cloud, obs_cloud_id)["species_guess"] == "Mycena pura"


# ── A plan that decides nothing for a field, or cannot finish ─────────────────

def test_a_field_item_without_a_choice_decides_nothing(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked_observation(notes="first note")
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "derived_statistics": "unchanged",
        "items": [{"kind": "field", "field": "notes"}],
    })

    assert _baseline_observation(obs_cloud_id)["notes"] == "first note"
    assert under_review(_row("observations", obs_id))
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note"


def test_a_cloud_row_gone_before_the_save_is_a_partial_failure(two_desktops, monkeypatch):
    """D3: the plan reads the row once, before its media step, and never
    after its write. A row deleted before the save is refused by the server
    (``not_owner``): the plan fails as a partial failure, stores no baseline
    and leaves the row pending."""
    from utils.cloud_sync_impl.errors import CloudWriteRejectedError

    cloud, obs_id, obs_cloud_id = _linked_observation(notes="first note", habitat="first habitat")
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    stored = cloud_sync._load_cloud_observation_snapshot(obs_cloud_id)

    def gone(_request):
        raise CloudWriteRejectedError(
            "RPC save_observation failed", status_code=403, code="42501",
            message="not the owner", hint="not_owner",
        )

    monkeypatch.setattr(client, "save_observation_rpc", gone)

    with pytest.raises(cloud_sync.PartialConflictPlanError) as raised:
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
            "baseline": detail["plan_baseline"],
            "derived_statistics": "unchanged",
            "items": [{"kind": "field", "field": "notes", "choice": "local"}],
        })

    assert raised.value.partial_result["operations"][-1]["op"] == "save_observation"
    assert cloud_sync._load_cloud_observation_snapshot(obs_cloud_id) == stored
    assert _row("observations", obs_id)["sync_status"] == "dirty"
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note"


def test_a_kept_guess_does_not_hold_back_the_name_beside_it(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked_observation(
        genus="Mycena", species="pura", species_guess="Mycena pura",
    )
    _set("observations", obs_id, species_guess="Mycena sp.", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species="rosea")
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)
    cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])
    assert _baseline_observation(obs_cloud_id)["species"] == "rosea", "the converged name moved on"
    # The web corrects the name back later; the desktop never touched it.
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species="pura")

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)

    # The guess both sides changed keeps the identity review open (D3), so
    # under the review rule the web's later name and the guess are both the
    # user's choice: nothing of the identity is automatic.
    assert detail["automatic_decisions"]["fields"] == []
    assert sorted(row["field"] for row in detail["field_rows"]) == ["species", "species_guess"]


def test_a_kept_explicit_guess_equal_to_the_new_name_stays_a_guess(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked_observation(
        genus="Mycena", species="pura", species_guess="Mycena rosea",
    )
    _set("observations", obs_id, species_guess="Mycena galericulata", sync_status="dirty")
    cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), species="rosea", species_guess="Mycena haematopus",
    )
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)
    manual, _ = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )
    assert _row("observations", obs_id)["species"] == "rosea", "the automatic part ran"
    assert _manual_fields(manual[0]) == ["species_guess"]
    # The web then clears its guess: still a change against "Mycena rosea".
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species_guess=None)

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    result = _push(cloud.client())

    assert [row["field"] for row in detail["field_rows"]] == ["species_guess"]
    assert _cloud_row(cloud, obs_cloud_id)["species_guess"] is None, "the web clear stands"
    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], result["errors"]


def test_materializing_media_from_the_snapshot_keeps_its_observation_section(two_desktops, tmp_path):
    from tests.test_sync_key_child_identity import _image

    cloud, obs_id, obs_cloud_id = _linked_observation(
        genus="Mycena", species="pura", species_guess="Mycena rosea",
    )
    _image(obs_id, tmp_path)
    assert _push(cloud.client())["errors"] == []
    _set("observations", obs_id, species_guess="Mycena galericulata", sync_status="dirty")
    cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), species="rosea", species_guess="Mycena haematopus",
    )
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)
    cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])
    kept = _baseline_observation(obs_cloud_id)
    assert kept.get(cloud_sync.EXPLICIT_GUESS_SNAPSHOT_KEY) is True

    result = cloud_sync.materialize_cloud_media_for_observation(cloud.client(), obs_id)

    assert result["used_snapshot_data"] and result["warnings"] == [], result
    assert _baseline_observation(obs_cloud_id) == kept


# ── The writer: a guess and a name from different snapshots ──────────────────

def _stored_after_withholding(previous: dict, fresh: dict, fields: set[str]) -> dict:
    from utils.cloud_sync_impl.baseline import _with_previous_observation_fields

    snapshot = json.dumps({"schema_version": 2, "observation": fresh})
    return json.loads(_with_previous_observation_fields(
        snapshot, {"observation": previous}, fields,
    ))["observation"]


def _guess_change(local: dict, remote: dict, baseline: dict) -> str | None:
    from utils.cloud_sync_impl.push_payloads import _analyze_observation_field_changes

    analysis = _analyze_observation_field_changes(local, remote, baseline)
    for category in ("conflict_fields", "local_only_fields", "remote_only_fields"):
        if "species_guess" in analysis[category]:
            return category
    return None


def test_a_kept_name_and_guess_are_restored_together_before_the_guess_is_marked():
    previous = {"id": "1", "genus": "Mycena", "species": "rosea", "species_guess": "Mycena rosea",
                cloud_sync.EXPLICIT_GUESS_SNAPSHOT_KEY: True}
    fresh = {"id": "1", "genus": "Mycena", "species": "alba", "species_guess": "Mycena haematopus"}

    stored = _stored_after_withholding(previous, fresh, {"species", "species_guess", "notes"})

    assert stored["species"] == "rosea"
    assert stored["species_guess"] == "Mycena rosea"
    assert stored.get(cloud_sync.EXPLICIT_GUESS_SNAPSHOT_KEY) is True
    local = {"id": 1, "genus": "Mycena", "species": "rosea", "species_guess": "Mycena galericulata"}
    remote = {"id": "1", "genus": "Mycena", "species": "alba", "species_guess": None}
    assert _guess_change(local, remote, stored) == "conflict_fields"


def test_a_fresh_guess_kept_beside_an_old_name_keeps_its_meaning():
    previous = {"id": "1", "genus": "Mycena", "species": "rosea", "species_guess": "Mycena rosea",
                cloud_sync.EXPLICIT_GUESS_SNAPSHOT_KEY: True}
    fresh = {"id": "1", "genus": "Mycena", "species": "alba", "species_guess": "Mycena rosea"}

    stored = _stored_after_withholding(previous, fresh, {"species"})

    assert stored["species"] == "rosea"
    assert stored.get(cloud_sync.EXPLICIT_GUESS_SNAPSHOT_KEY) is True
    # The desktop cleared its guess; the cloud still holds it.
    local = {"id": 1, "genus": "Mycena", "species": "rosea", "species_guess": None}
    remote = {"id": "1", "genus": "Mycena", "species": "alba", "species_guess": "Mycena rosea"}
    assert _guess_change(local, remote, stored) == "local_only_fields"


def test_a_failed_live_fallback_keeps_the_stored_observation_section(two_desktops, tmp_path):
    cloud, obs_id, obs_cloud_id = _linked_observation(
        genus="Mycena", species="pura", species_guess="Mycena rosea",
    )
    _set("observations", obs_id, species_guess="Mycena galericulata", sync_status="dirty")
    cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), species="rosea", species_guess="Mycena haematopus",
    )
    record_review_like_the_push(cloud.client(), obs_id, obs_cloud_id)
    cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])
    # A cache without measurements, and a live read that finds no row.
    stored = json.loads(cloud_sync._load_cloud_observation_snapshot(obs_cloud_id))
    stored.pop("measurements", None)
    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, json.dumps(stored))
    kept = _baseline_observation(obs_cloud_id)
    assert kept.get(cloud_sync.EXPLICIT_GUESS_SNAPSHOT_KEY) is True
    client = cloud.client()
    client.get_observation = lambda cloud_id: None

    result = cloud_sync.materialize_cloud_media_for_observation(client, obs_id)

    assert result["used_live_fallback"], result
    assert _baseline_observation(obs_cloud_id) == kept
