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

    assert _intents(obs_id).get("geography", {}).get("restate") is True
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
    assert _saves(cloud) == [] and not [r for r in cloud.requests if r["method"] in {"POST", "PATCH"}
                                        and r["path"] != "rpc/get_observation_child_inventory"]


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
    assert not [r for r in cloud.requests if r["method"] in {"POST", "PATCH"}
                and r["path"] != "rpc/get_observation_child_inventory"], "reads only"


def test_a_plan_without_its_comparison_or_with_media_deletion_is_refused(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    with pytest.raises(cloud_sync.CloudSyncError, match="comparison"):
        cloud_sync.apply_resolution(obs_id, {"items": [{"kind": "field", "field": "notes", "choice": "local"}]})
    with pytest.raises(cloud_sync.CloudSyncError, match="media deletion"):
        cloud_sync.apply_resolution(obs_id, {**_plan(detail, notes="local"), "allow_media_deletion": True})
    assert under_review(_row("observations", obs_id))


# ── Codex challenge round 1 (R4) regressions ────────────────────────────────

def test_a_shared_review_stays_while_a_member_it_covers_is_undecided(two_desktops):
    """Round 1 item 2: deciding the audience never releases an undecided
    Public GPS change the same review covers."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first", sharing_scope="public", location_public=False)
    _set("observations", obs_id, notes="desktop", location_public=True, sharing_scope="friends",
         sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web", visibility="private")
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, ["visibility", "notes"], reasons=["test"])
        conn.commit()
    finally:
        conn.close()
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    fields = {row["field"] for row in detail["field_rows"]}
    assert {"visibility", "location_public"} <= fields, fields

    # The audience and Public GPS share one review: decided together, or
    # Apply is refused (Codex round 2, item 5).
    with pytest.raises(cloud_sync.CloudSyncError, match="decided together"):
        cloud_sync.apply_resolution(obs_id, _plan(detail, visibility="cloud", notes="local"))
    _push(cloud.client(), images=False)

    assert _cloud(cloud, obs_cloud_id)["location_public"] is False, "the undecided GPS change was not sent"
    assert "visibility" in state.review_units(get_connection().cursor(), obs_id)


def test_a_dependent_pair_offered_whole_is_decided_whole(two_desktops):
    """Finding 8: a cloud point chosen without the country shown beside it is
    refused (the local country would go with the cloud point)."""
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _desktop_edit(obs_id, gps_latitude=51.10, gps_longitude=10.40, country_code="DE")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=60.30, country_code="SE")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    with pytest.raises(cloud_sync.CloudSyncError, match="decided together"):
        cloud_sync.apply_resolution(obs_id, _plan(detail, gps_latitude="cloud"))


def test_a_restatement_ends_when_its_point_is_edited_again(two_desktops):
    """Finding 9: the cloud country chosen beside this device's point is not
    restated beside another point the user sets afterwards."""
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _desktop_edit(obs_id, gps_latitude=51.10, gps_longitude=10.40, country_code="DE")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=60.30, country_code="SE")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud_sync.apply_resolution(obs_id, _plan(detail, gps_latitude="local", country_code="cloud"))
    _desktop_edit(obs_id, gps_latitude=48.85, gps_longitude=2.35)
    cloud.requests.clear()

    _push(cloud.client(), images=False)

    for save in _saves(cloud):
        assert (save.get("p_location") or {}).get("country_code") != "SE", save


def test_a_partial_rebase_keeps_the_row_version_so_the_pull_reads_the_row_again(two_desktops):
    """Finding 10: a cloud change of an undecided unit is not hidden from the
    fast pull by the shown version."""
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    before = _baseline(obs_cloud_id).get("row_version")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    assert detail["plan_baseline"]["shown"]["cloud_observation"]["habitat"] == "web habitat"

    cloud_sync.apply_resolution(obs_id, _plan(detail, notes="cloud"))

    baseline = _baseline(obs_cloud_id)
    assert baseline["notes"] == "web note" and baseline["habitat"] == "first habitat"
    assert baseline.get("row_version") == before


def test_converge_is_never_taken_from_a_plan(two_desktops):
    """Finding 15: only the gate's own acknowledgement converges."""
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    cloud_sync.apply_resolution(obs_id, {"items": [], "converge": True, "baseline": detail["plan_baseline"]})

    assert "notes" in state.review_units(get_connection().cursor(), obs_id)


def test_a_diagnostic_statistics_row_is_never_recomputed_by_a_preset(two_desktops):
    """Finding 5: without measurements a preset never clears statistics."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _set("observations", obs_id, spore_statistics="Spores: desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), spore_statistics="Spores: web")
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, ["spore_statistics"], reasons=["test"])
        conn.commit()
    finally:
        conn.close()
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    assert (detail["derived_statistics"] or {}).get("status") == "diagnostic_without_measurements"
    plan = cloud_sync.preset_plan(detail, "keep_cloud")
    assert plan["derived_statistics"] == "unchanged"
    try:
        cloud_sync.apply_resolution(obs_id, {**plan, "derived_statistics": "recompute_from_measurements"})
    except cloud_sync.CloudSyncError:
        pass
    assert _row("observations", obs_id)["spore_statistics"] == "Spores: desktop"


def test_coverage_keys_never_mix_a_local_and_a_cloud_id():
    """Finding 14."""
    local = {"kind": "image", "side": "local_only", "local_id": 5002, "cloud_id": None}
    remote = {"kind": "image", "side": "cloud_only", "local_id": None, "cloud_id": "5002"}
    assert cloud_sync.coverage_key(local) != cloud_sync.coverage_key(remote)


# ── Codex challenge round 2 (R4) regressions ────────────────────────────────

def test_a_chosen_identity_is_not_forced_over_a_newer_cloud_name(two_desktops):
    """Round 2 item 2: the cloud's names moved after the rebase: the chosen
    identity is not forced over them."""
    from utils.cloud_sync_impl.observation_save_push import _chosen_identity_unsent

    base = {"genus": "Amanita", "species": "muscaria", "common_name": "fluesopp",
            "taxon_identity": "sporely:4242"}
    remote = {"genus": "Amanita", "species": "muscaria", "common_name": "rød fluesopp",
              "selected_sporely_taxon_id": 4242, "taxon_identity_state": "sporely_v2"}
    local = {"genus": "Amanita", "species": "muscaria", "common_name": "fluesopp"}
    assert not _chosen_identity_unsent(local, remote, base)


def test_a_chosen_identity_is_not_retired_by_a_newer_cloud_name():
    """Review of b3141ef, P1: the cloud changed only a name after the
    rebase, and the classification reads the chosen identity (no proven
    concept) as unchanged and takes the cloud's: a conflict instead, so
    neither side overwrites the other."""
    from utils.cloud_sync_impl.observation_save_push import (
        DECISION_APPLY_REMOTE,
        DECISION_CONFLICT,
        DECISION_SEND,
        chosen_identity_decision,
    )

    base = {"genus": "Amanita", "species": "muscaria", "common_name": "fluesopp",
            "taxon_identity": "sporely:4242"}
    moved = {"genus": "Amanita", "species": "muscaria", "common_name": "rød fluesopp",
             "selected_sporely_taxon_id": 4242, "taxon_identity_state": "sporely_v2"}
    unmoved = {**moved, "common_name": "fluesopp"}
    local = {"genus": "Amanita", "species": "regalis", "common_name": "brun fluesopp"}
    assert chosen_identity_decision(DECISION_APPLY_REMOTE, local, moved, base) == DECISION_CONFLICT
    assert chosen_identity_decision(None, local, unmoved, base) == DECISION_SEND
    assert chosen_identity_decision(DECISION_CONFLICT, local, unmoved, base) == DECISION_CONFLICT


def test_a_local_child_changed_since_the_comparison_refuses_the_apply(two_desktops, tmp_path):
    """Round 2 item 6: a sync-owned write of a child row (no revision moves)
    since the comparison refuses the Apply."""
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    image_cloud_id = str(_row("images", image_id)["cloud_id"])
    _set("images", image_id, notes="desktop")
    cloud.edit_elsewhere("observation_images", int(image_cloud_id), notes="web")
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, ["images"], reasons=["test"])
        conn.commit()
    finally:
        conn.close()
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    conn = get_connection()
    try:
        conn.execute("UPDATE images SET notes = 'sync-owned meanwhile' WHERE id = ?", (image_id,))
        conn.commit()
    finally:
        conn.close()

    with pytest.raises(cloud_sync.CloudSyncError, match="child_changed"):
        cloud_sync.apply_resolution(obs_id, cloud_sync.preset_plan(detail, "keep_local"))


def test_a_local_child_write_during_the_comparison_refuses_the_apply(two_desktops, tmp_path):
    """Review of b3141ef, P2: a sync-owned child write landing while the
    comparison reads the cloud (after its local fingerprints, before what it
    shows is recorded) refuses the Apply: the fingerprints are read first."""
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    image_cloud_id = str(_row("images", image_id)["cloud_id"])
    _set("images", image_id, notes="desktop")
    cloud.edit_elsewhere("observation_images", int(image_cloud_id), notes="web")
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, ["images"], reasons=["test"])
        conn.commit()
    finally:
        conn.close()
    client = cloud.client()
    read = client.get_observation_child_inventory

    def _read_while_a_sync_writes(cloud_id):
        conn = get_connection()
        try:
            conn.execute("UPDATE images SET notes = 'sync-owned meanwhile' WHERE id = ?", (image_id,))
            conn.commit()
        finally:
            conn.close()
        return read(cloud_id)

    client.get_observation_child_inventory = _read_while_a_sync_writes
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    with pytest.raises(cloud_sync.CloudSyncError, match="child_changed"):
        cloud_sync.apply_resolution(obs_id, cloud_sync.preset_plan(detail, "keep_local"))


def test_the_precision_confirmation_is_committed_with_the_apply(two_desktops):
    """Review of b3141ef, P2: the dialog's precision confirmation is written
    in the Apply's own commit (a stop right after the Apply cannot lose it),
    and a refused Apply writes none."""
    from utils.cloud_sync_impl.location_precision import _confirmed_location_precision

    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    stale = {**_plan(detail, notes="local"), "precision_confirmed": "exact"}
    _desktop_edit(obs_id, notes="edited after the comparison")
    with pytest.raises(cloud_sync.CloudSyncError):
        cloud_sync.apply_resolution(obs_id, stale)
    assert _confirmed_location_precision(obs_id) is None

    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud_sync.apply_resolution(obs_id, {**_plan(detail, notes="local"), "precision_confirmed": "exact"})
    assert _confirmed_location_precision(obs_id) == "exact"
