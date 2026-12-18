"""The review rule (owner decision 2026-12-17): no automatic path applies a
value to, sends, or re-baselines a unit with an open review of any kind;
only the user's acknowledged resolution ends a review. Codex re-challenge
round 6 of the D4 release-candidate fixes, each reproduced first. Fake
cloud and SQLite, as the rest of the D3 suite."""
from __future__ import annotations

import json
import sqlite3

import pytest

from database import observation_sync_state as state
from database import schema
from database.schema import get_connection
from tests.sync_state_helpers import under_review
from tests.test_cloud_sync_interleavings import _cloud, _desktop_edit, _linked, _pull
from tests.test_sync_key_child_identity import _push, _row, _set, two_desktops  # noqa: F401
from utils import cloud_sync


def _record(obs_id, units, *, unread=False, reasons=("stale_editor",)):
    conn = get_connection()
    state.record_review(conn.cursor(), obs_id, units, reasons=list(reasons), unread=unread)
    conn.commit()
    conn.close()


def _wipe_baseline(obs_cloud_id):
    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, "")


def _reviews(obs_id) -> dict:
    with sqlite3.connect(schema.get_database_path()) as connection:
        return dict(connection.execute(
            "SELECT unit, cloud_read FROM observation_sync_reviews WHERE observation_id = ?", (obs_id,)))


def test_r6_1_a_no_baseline_pull_never_baselines_a_reviewed_field(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _wipe_baseline(obs_cloud_id)
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    client = cloud.client()
    _push(client, images=False)
    assert under_review(_row("observations", obs_id))

    _pull(client)
    _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "web"
    assert _row("observations", obs_id)["notes"] == "desktop" and under_review(_row("observations", obs_id))


def test_r6_2_a_pull_never_applies_a_unit_under_an_unread_review(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _record(obs_id, ["notes"], unread=True)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")

    _pull(cloud.client())

    assert _row("observations", obs_id)["notes"] == "first"


def test_r6_3_the_no_baseline_adoption_in_the_push_never_overwrites_a_reviewed_unit(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Cortinarius", species="violaceus", notes="desktop")
    _wipe_baseline(obs_cloud_id)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web", selected_sporely_taxon_id=4242,
                         taxon_identity_state="sporely_v2")
    _record(obs_id, ["notes"], unread=True)

    _push(cloud.client(), images=False)

    assert _row("observations", obs_id)["notes"] == "desktop"


def test_r6_4_a_receipt_without_its_image_keeps_a_chosen_cloud_assessment(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import observation_save as wire

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC",
                                          habitat="first")
    _set("observations", obs_id, genus="Mycena", red_list_category="EN", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius", red_list_category="VU")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    real = client.save_observation_rpc

    def lost(request):
        real(request)
        raise wire.SaveTransportError("no answer (simulated)")

    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a: None)
    monkeypatch.setattr(client, "save_observation_rpc", lost)
    items = [{"kind": "field", "field": r["field"], "choice": "local"} for r in detail["field_rows"]
             if r.get("unit") == "identity"]
    items.append({"kind": "field", "field": "red_list_category", "choice": "cloud"})
    try:
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
            "baseline": detail["plan_baseline"], "items": items})
    except cloud_sync.CloudSyncError:
        pass
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    assert _cloud(cloud, obs_cloud_id)["red_list_category"] == "VU"
    for receipt in cloud.saves.receipts.values():
        receipt["acknowledged_image"] = None
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")

    _push(cloud.client(), images=False)
    _push(cloud.client(), images=False)

    assert _cloud(cloud, obs_cloud_id)["red_list_category"] == "VU"


def test_r6_5_an_unread_review_stays_unread_when_recorded_again(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(red_list_category="LC")
    _record(obs_id, ["assessment"], unread=True)
    _record(obs_id, ["assessment"], unread=False, reasons=("unit_conflict",))
    assert _reviews(obs_id)["assessment"] == 0


def test_r6_6_an_unlinked_review_links_only_identical_copies(two_desktops, monkeypatch):
    from tests.test_cloud_sync_create_marker import _notes_adoption_review
    from tests.test_sync_key_observation_identity import _local

    cloud, local_id, cloud_id = _notes_adoption_review()
    from database.models import ObservationDB
    ObservationDB.update_observation(local_id, notes="B")
    real = cloud_sync.get_conflict_detail

    def caption_differs(*args, **kwargs):
        detail = real(*args, **kwargs)
        detail["image_pairs"] = [{"status": "same", "pairing": "authoritative",
                                  "metadata_diff_details": [{"field": "notes"}]}]
        return detail

    monkeypatch.setattr(cloud_sync, "get_conflict_detail", caption_differs)
    from tests.test_sync_key_observation_identity import _push as _push_marker
    _push_marker(cloud.client())
    assert _local(local_id)["cloud_id"] is None


def test_r6_7_tombstones_wait_for_an_unlinked_review(two_desktops, monkeypatch):
    from tests.test_cloud_sync_create_marker import _notes_adoption_review
    from utils.cloud_sync_impl import tombstones

    cloud, local_id, _cloud_id = _notes_adoption_review()
    monkeypatch.setattr(tombstones, "list_pending_image_tombstones", lambda: [
        {"deleted_cloud_id": "img-1", "local_image_id": 0, "local_observation_id": local_id}])
    monkeypatch.setattr(tombstones, "reconcile_legacy_publish_exclusion_tombstones", lambda: {})
    calls = []
    client = type("C", (), {"soft_delete_image": lambda self, *a: calls.append(a)})()
    tombstones._push_pending_image_tombstones(client)
    assert calls == []


def test_r6_8_reviewed_children_and_statistics_stay_dialog_choices(two_desktops, tmp_path):
    from tests.test_cloud_sync_interleavings import _linked_image_conflict

    cloud, obs_id, image_id, obs_cloud_id = _linked_image_conflict(tmp_path)
    # Only the desktop changed the caption now; the children are reviewed.
    cloud.edit_elsewhere("observation_images", int(_row("images", image_id)["cloud_id"]), notes=None)
    _record(obs_id, ["images"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert any(pair.get("metadata_diff_details") for pair in detail["image_pairs"]), detail["image_pairs"]
    assert detail["has_manual_conflicts"]


def test_r6_9_the_identical_acknowledgement_counts_the_region(two_desktops):
    from tests.test_cloud_sync_create_marker import _interrupted_adoption, _notes_adoption_review
    from database.models import ObservationDB

    cloud, local_id, cloud_id = _notes_adoption_review()
    _interrupted_adoption(cloud, local_id, cloud_id)
    ObservationDB.update_observation(local_id, notes="B")
    cloud.edit_elsewhere(int(cloud_id), region_id="NO-03")

    cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": local_id, "cloud_id": cloud_id}])

    # The region follows the country (never sent): with the copies otherwise
    # identical the acknowledgement takes the cloud's region locally, so no
    # baseline records a region the desktop does not hold.
    from tests.test_sync_key_observation_identity import _local
    assert not cloud_sync._adoption_review_open(local_id)
    assert _local(local_id)["region_id"] == "NO-03"


def test_r6_9b_the_identical_acknowledgement_refuses_a_photo_that_arrived_meanwhile(two_desktops, tmp_path):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, _image_id, _measurement_id = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    _record(obs_id, ["notes"])
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    detail["plan_baseline"]["remote_images"] = []          # the photo arrived after the detail

    error = cloud_sync._acknowledge_identical_copies(client, obs_id, obs_cloud_id, detail)

    assert error is not None and under_review(_row("observations", obs_id))


def test_r6_10_a_refused_identity_retry_never_retires_an_edit_made_meanwhile(two_desktops, monkeypatch):
    cloud, obs_id, obs_cloud_id = _linked(notes="first", habitat="first")
    _set("observations", obs_id, notes="desktop", sporely_taxon_id=777, taxon_identity_state="sporely_v2",
         taxon_identity_proof="taxonomy_v2_artifact", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    cloud.saves.release_taxa = {1}
    client = cloud.client()
    _push(client, images=False)
    real = client.save_observation_rpc
    calls = []

    def edit_on_refusal(request):
        answer = real(request)
        if not calls:
            _desktop_edit(obs_id, habitat="edited meanwhile")
        calls.append(1)
        return answer

    monkeypatch.setattr(client, "save_observation_rpc", edit_on_refusal)
    with pytest.raises(cloud_sync.CloudSyncError, match="edited on this device"):
        cloud_sync.resolve_conflict(client, obs_id, "keep_local", cloud_id=obs_cloud_id)
    assert _row("observations", obs_id)["sync_status"] != "synced"


def test_r6_13_a_location_precision_difference_never_blocks_a_choice(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(citation="first", gps_latitude=60.1, gps_longitude=10.2)
    _set("observations", obs_id, citation="desktop", location_precision="exact", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), citation="web", location_precision="hidden")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": r["field"], "choice": "cloud"} for r in detail["field_rows"]
                  if r.get("bundle_leader", True) and r.get("bundle") != "location" or r["field"] == "gps_latitude"],
    })
    assert result["settled"], result


def test_r6_14_a_local_tuple_of_the_clouds_concept_replaces_nothing():
    import utils.cloud_sync_impl.observation_save_push as push

    local = {"id": 1, "genus": "Cortinarius", "species": "violaceus", "sporely_taxon_id": None,
             "taxon_identity_state": "external_unresolved", "taxon_identity_source_system": "sporely",
             "taxon_identity_namespace": "sporely_taxon_id", "taxon_identity_external_id": "222"}
    remote = {"genus": "Cortinarius", "species": "violaceus", "selected_sporely_taxon_id": 222,
              "taxon_identity_state": "sporely_v2"}
    assert not push.dependency_replaces_dependent("identity", local, remote)


# ── Codex re-challenge, round 7 ─────────────────────────────────────────

def test_r7_1_a_retry_never_sends_a_unit_reviewed_since(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import observation_save as wire

    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _desktop_edit(obs_id, notes="desktop")
    client = cloud.client()
    real = client.save_observation_rpc
    monkeypatch.setattr(client, "save_observation_rpc", lambda request: wire.SaveAnswer.parse(
        {"status": "rate_limited", "retry_after_seconds": 1, "reason": "taxon_rate"}))
    _push(client, images=False)
    monkeypatch.setattr(client, "save_observation_rpc", real)
    attempt = cloud_sync.load_outstanding_save_attempt(obs_id)
    cloud_sync.update_save_attempt(obs_id, attempt["mutation_id"], not_before=None)
    _record(obs_id, ["notes"], unread=True)

    _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "first"


def test_r7_2_a_review_recorded_by_field_name_protects_its_unit(two_desktops):
    _cloud_, obs_id, _cid = _linked(red_list_category="LC")
    _record(obs_id, ["red_list_category"])
    assert set(_reviews(obs_id)) == {"assessment"}


def test_r7_3_a_move_never_clears_a_reviewed_country(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.1, gps_longitude=10.2, country_code="NO")
    _record(obs_id, ["geography"])
    _desktop_edit(obs_id, gps_latitude=61.5, gps_longitude=11.0)

    _push(cloud.client(), images=False)

    assert _cloud(cloud, obs_cloud_id)["country_code"] == "NO"


def test_r7_4_a_never_uploaded_row_gets_no_stale_editor_review(two_desktops):
    from database.models import ObservationDB
    from tests.test_sync_key_child_identity import _observation

    obs_id = _observation(notes="A")
    ObservationDB.update_observation(obs_id, notes="B")
    ObservationDB.update_observation(obs_id, notes="C", shown={"notes": "A"})
    assert _reviews(obs_id) == {}


def test_r7_5_a_keyed_copy_under_review_links_only_identical_copies(two_desktops, monkeypatch):
    from tests.test_cloud_sync_create_marker import MarkerCloud, USER_ID, _create
    from tests.test_sync_key_observation_identity import _local
    from database.models import ObservationDB

    cloud = MarkerCloud()
    local_id = _create(notes="A")
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    other = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key, "notes": "B"})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, other)
    cloud.rows.append(other)
    from tests.test_sync_key_observation_identity import _push as _push_marker
    _push_marker(cloud.client())
    ObservationDB.update_observation(local_id, notes="B")
    real = cloud_sync.get_conflict_detail

    def photo_only_in_the_cloud(*args, **kwargs):
        detail = real(*args, **kwargs)
        detail["image_pairs"] = [{"status": "cloud_only", "pairing": "unpaired"}]
        return detail

    monkeypatch.setattr(cloud_sync, "get_conflict_detail", photo_only_in_the_cloud)
    _push_marker(cloud.client())
    assert _local(local_id)["cloud_id"] is None


def test_r7_6_a_pull_never_applies_a_reviewed_caption(two_desktops, tmp_path):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    _set("images", image_id, notes="desktop caption")
    cloud.edit_elsewhere("observation_images", int(_row("images", image_id)["cloud_id"]), notes="web caption")
    _record(obs_id, ["images"])

    _pull(cloud.client())

    assert _row("images", image_id)["notes"] == "desktop caption"


def test_r7_7_the_gates_media_only_plan_ends_no_review(two_desktops, monkeypatch):
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    _record(obs_id, ["notes"])
    real = cloud_sync.get_conflict_detail

    def with_media(*args, **kwargs):
        detail = real(*args, **kwargs)
        detail["automatic_decisions"]["media"] = [{"kind": "measurement", "side": "cloud_only", "cloud_id": "m1"}]
        return detail

    monkeypatch.setattr(cloud_sync, "get_conflict_detail", with_media)
    plan = cloud_sync._build_plan_from_automatic_decisions(with_media(cloud.client(), obs_id, obs_cloud_id))
    assert plan["automatic_plan"] is True
    try:
        cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])
    except Exception:
        pass
    assert "notes" in _reviews(obs_id)


def test_r7_8_the_gate_never_recomputes_reviewed_statistics(two_desktops, monkeypatch):
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    _record(obs_id, ["spore_statistics"])
    plans = []
    real = cloud_sync.get_conflict_detail

    def with_statistics(*args, **kwargs):
        detail = real(*args, **kwargs)
        detail["derived_statistics"] = {"status": "recompute_from_measurements", "rows": [{}]}
        return detail

    monkeypatch.setattr(cloud_sync, "get_conflict_detail", with_statistics)
    monkeypatch.setattr(cloud_sync, "resolve_conflict_plan", lambda *a, **k: plans.append(k.get("plan")) or {})
    cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])
    assert all(plan.get("derived_statistics") == "unchanged" for plan in plans if plan.get("automatic_plan"))


def test_r7_10_tombstones_find_the_parent_by_its_cloud_id(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import tombstones

    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _record(obs_id, ["images"])
    monkeypatch.setattr(tombstones, "list_pending_image_tombstones", lambda: [
        {"deleted_cloud_id": "img-1", "local_image_id": 0, "local_observation_id": None,
         "deleted_observation_cloud_id": obs_cloud_id}])
    monkeypatch.setattr(tombstones, "reconcile_legacy_publish_exclusion_tombstones", lambda: {})
    calls = []
    client = type("C", (), {"soft_delete_image": lambda self, *a: calls.append(a)})()
    tombstones._push_pending_image_tombstones(client)
    assert calls == []


def test_r7_11_a_partial_baseline_never_gains_reviewed_children():
    new = json.dumps({"observation": {"notes": "x"}, "images": [{"id": "photo"}]})
    old = json.dumps({"observation": {"notes": "x"}})
    kept = json.loads(state.protected_baseline(new, old, {"images"}))
    assert "images" not in kept


def test_r7_12_a_resolution_ends_only_the_reviews_it_decided(two_desktops, monkeypatch):
    cloud, obs_id, obs_cloud_id = _linked(notes="first", habitat="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    client = cloud.client()
    _push(client, images=False)
    real = client.save_observation_rpc

    def review_during(request):
        _record(obs_id, ["habitat"], unread=True)
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", review_during)
    result = cloud_sync.resolve_conflict(client, obs_id, "keep_local", cloud_id=obs_cloud_id)

    assert "habitat" in _reviews(obs_id) and "notes" not in _reviews(obs_id)
    assert not result["settled"]


def test_r7_14_the_precision_repair_leaves_a_reviewed_precision(two_desktops):
    from utils.cloud_sync_impl.location_precision import repair_legacy_location_precision

    cloud, obs_id, obs_cloud_id = _linked(notes="first", gps_latitude=60.1, gps_longitude=10.2)
    snapshot = json.loads(cloud_sync._load_cloud_observation_snapshot(obs_cloud_id))
    snapshot["observation"]["location_precision"] = "hidden"
    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, json.dumps(snapshot))
    _set("observations", obs_id, location_precision="exact")
    _record(obs_id, ["location_precision"])
    repair_legacy_location_precision(force=True)
    assert _row("observations", obs_id)["location_precision"] == "exact"


def test_r7_p2_1_a_whole_row_review_shows_a_one_sided_secondary_field(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(citation="initial")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), citation="remote")
    _record(obs_id, ["*"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert "citation" in {r["field"] for r in detail["field_rows"]}


def test_r7_p2_2_the_identical_acknowledgement_refuses_observation_drift(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="base")
    _record(obs_id, ["notes"])
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="remote")

    error = cloud_sync._acknowledge_identical_copies(client, obs_id, obs_cloud_id, detail)

    assert error is not None and "notes" in _reviews(obs_id)


# ── Codex re-challenge round 8 ──────────────────────────────────────────────


def test_r8_1_the_no_baseline_identity_adoption_keeps_a_pending_edit(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Cortinarius", species="violaceus", notes="base")
    _wipe_baseline(obs_cloud_id)
    _desktop_edit(obs_id, notes="unsent")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), selected_sporely_taxon_id=4242,
                         taxon_identity_state="sporely_v2")

    _push(cloud.client(), images=False)

    assert _row("observations", obs_id)["notes"] == "unsent"


def test_r8_2_a_waiting_resolution_never_sends_a_unit_reviewed_since(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import observation_save as wire

    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    client = cloud.client()
    _push(client, images=False)
    real = client.save_observation_rpc
    monkeypatch.setattr(client, "save_observation_rpc", lambda request: wire.SaveAnswer.parse(
        {"status": "rate_limited", "retry_after_seconds": 1, "reason": "taxon_rate"}))
    try:
        cloud_sync.resolve_conflict(client, obs_id, "keep_local", cloud_id=obs_cloud_id)
    except Exception:
        pass
    monkeypatch.setattr(client, "save_observation_rpc", real)
    attempt = cloud_sync.load_outstanding_save_attempt(obs_id)
    assert attempt is not None
    cloud_sync.update_save_attempt(obs_id, attempt["mutation_id"], not_before=None)
    _record(obs_id, ["*"], unread=True)

    _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "web"


def test_r8_3_reviewed_measurements_are_no_automatic_write(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import measurements

    _cloud_, obs_id, _cid = _linked(notes="first")
    _record(obs_id, ["measurements"])

    class NoWrites:
        # Reads are allowed (S4b: each row is decided on its own); no write.
        user_id = "u"

        def __getattr__(self, name):
            if name.startswith(("pull_", "_get", "_read", "_observation_", "_measurement_supports")):
                return lambda *a, **k: []
            raise AssertionError(f"a reviewed measurement reached the cloud ({name})")

    measurements._push_measurements_for_observation(NoWrites(), obs_id)


def test_r8_4_a_resolution_save_that_does_not_replace_keeps_other_reviews(two_desktops):
    from utils.cloud_sync_impl.sync_commit import commit_sync_result, read_guard, resolution_scope

    _cloud_, obs_id, _cid = _linked(notes="first")
    _record(obs_id, ["notes"])
    with resolution_scope(obs_id):
        assert commit_sync_result(read_guard(obs_id), review={"visibility"})
    assert {"notes", "visibility"} <= set(_reviews(obs_id))


def test_r8_5_a_review_opened_after_the_detail_stays_open(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    _record(obs_id, ["images"])

    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": "notes", "choice": "local"}],
    })

    assert "images" in _reviews(obs_id)


def test_r8_7_the_materializer_leaves_reviewed_children(two_desktops):
    cloud, obs_id, _cid = _linked(notes="first")
    _record(obs_id, ["images"])
    summary = cloud_sync.materialize_cloud_media_for_observation(cloud.client(), obs_id)
    # S4b: per photo; a collective review locks every photo of the row.
    assert summary.get("downloaded", 0) == 0
    assert cloud_sync.child_unit_locked(obs_id, "photo:any", cloud_sync.AUTOMATIC) == {"images"}


def test_r8_9_a_cloud_photo_deletion_waits_for_the_review(two_desktops):
    from utils.cloud_sync_impl.tombstones import _record_remote_image_tombstones

    _cloud_, obs_id, obs_cloud_id = _linked(notes="first")
    _record(obs_id, ["images"])
    recorded = _record_remote_image_tombstones(
        [{"id": "photo-9", "deleted_at": "2026-12-17T10:00:00+00:00", "observation_id": obs_cloud_id}],
        cloud_observation_id=obs_cloud_id,
    )
    assert recorded == set()


def test_r8_10_a_review_stored_by_field_name_before_the_upgrade_protects_its_unit(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(red_list_category="LC")
    with sqlite3.connect(schema.get_database_path()) as connection:
        connection.execute(
            "INSERT INTO observation_sync_reviews (observation_id, unit, cloud_read, reasons, recorded_at) "
            "VALUES (?, 'red_list_category', 1, '[]', '2026-12-01T00:00:00+00:00')", (obs_id,))
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="VU")

    _pull(cloud.client())

    assert _row("observations", obs_id)["red_list_category"] == "LC"


def test_r8_12_the_identical_acknowledgement_refuses_a_photo_added_during_it(two_desktops, tmp_path, monkeypatch):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, _image_id, _measurement_id = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    _record(obs_id, ["notes"])
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    real = cloud_sync._pull_remote_images_for_sync
    calls = []

    def a_photo_on_the_second_read(*args, **kwargs):
        rows = list(real(*args, **kwargs) or [])
        calls.append(1)
        if len(calls) > 1 and rows:
            rows.append({**rows[0], "id": "photo-added", "sync_key": "photo-added-key", "notes": "new"})
        return rows

    monkeypatch.setattr(cloud_sync, "_pull_remote_images_for_sync", a_photo_on_the_second_read)
    error = cloud_sync._acknowledge_identical_copies(client, obs_id, obs_cloud_id, detail)

    assert error is not None and "notes" in _reviews(obs_id)


def test_r8_13_a_protected_guess_keeps_its_meaning():
    new = json.dumps({"observation": {"genus": "Foo", "species": "bar", "species_guess": "Foo bar"}})
    old = json.dumps({"observation": {"genus": "Foo", "species": "bar", "species_guess": "Foo bar",
                                      "species_guess_explicit": True}})
    kept = json.loads(state.protected_baseline(new, old, {"species_guess"}))
    assert kept["observation"].get("species_guess_explicit") is True


def test_r8_14_a_difference_no_row_shows_is_not_identical(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="same", gps_latitude=60.1, gps_longitude=10.2,
                                          location_source="manual")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), location_source="device_gps")
    _record(obs_id, ["*"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert not cloud_sync._copies_identical(detail, False, False)


def test_r8_15_a_precision_changed_after_the_detail_is_drift(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="base", gps_latitude=60.1, gps_longitude=10.2)
    _record(obs_id, ["notes"])
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    _set("observations", obs_id, location_precision="exact" if (
        _row("observations", obs_id).get("location_precision") or "exact") != "exact" else "hidden")

    error = cloud_sync._acknowledge_identical_copies(client, obs_id, obs_cloud_id, detail)

    assert error is not None and "notes" in _reviews(obs_id)


def test_r8_17_a_push_refused_by_a_review_reports_it(two_desktops):
    cloud, obs_id, _cid = _linked(notes="first")
    _desktop_edit(obs_id, notes="desktop")
    _record(obs_id, ["notes"])

    result = _push(cloud.client(), images=False)

    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], result["errors"]


# ── Codex re-challenge round 9 (regressions of round 8) ────────────────────


def test_r9_6_a_review_opened_after_the_detail_stays_even_when_its_unit_was_chosen(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first", habitat="first")
    _set("observations", obs_id, notes="desktop", habitat="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web", habitat="web")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    # The dialog read the comparison before the notes review opened.
    detail["plan_baseline"]["review_units"] = [u for u in detail["plan_baseline"]["review_units"] if u != "notes"]

    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": f, "choice": "local"} for f in ("notes", "habitat")],
    })

    assert "notes" in _reviews(obs_id) and not result["settled"]


def test_r9_15_a_reviewed_edit_never_holds_back_a_privacy_narrowing(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first", sharing_scope="public")
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "public"
    _desktop_edit(obs_id, notes="desktop", sharing_scope="private")
    _record(obs_id, ["notes"])

    _push(cloud.client(), images=False)

    assert _cloud(cloud, obs_cloud_id)["visibility"] == "private"
    assert _cloud(cloud, obs_cloud_id)["notes"] == "first"


def test_r9_16_a_refused_narrowing_is_pending_not_a_crash(two_desktops):
    from utils.cloud_sync_impl import observation_save_push
    from utils.cloud_sync_impl.sync_commit import read_guard

    cloud, obs_id, obs_cloud_id = _linked(notes="first", sharing_scope="public")
    client = cloud.client()
    guard = read_guard(obs_id)
    _desktop_edit(obs_id, notes="later")
    remote = client.get_observation(obs_cloud_id)

    outcome = observation_save_push._send_visibility_only(
        client, guard, _row("observations", obs_id), remote, "private", "intent:test")

    assert outcome.status == "pending"


# ── Round 10: the review generation, and the rest of Codex round 9 ─────────


def test_r10_1_the_no_baseline_identity_adoption_keeps_a_pending_common_name(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Cortinarius", species="violaceus", common_name="old name")
    _wipe_baseline(obs_cloud_id)
    _desktop_edit(obs_id, common_name="new name")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), selected_sporely_taxon_id=4242,
                         taxon_identity_state="sporely_v2")

    _push(cloud.client(), images=False)

    assert _row("observations", obs_id)["common_name"] == "new name"


def test_r10_2_the_gate_never_recomputes_statistics_under_a_whole_row_review(two_desktops, monkeypatch):
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    _record(obs_id, ["*"])
    plans = []
    real = cloud_sync.get_conflict_detail

    def with_statistics(*args, **kwargs):
        detail = real(*args, **kwargs)
        detail["derived_statistics"] = {"status": "recompute_from_measurements", "rows": [{}]}
        detail["automatic_decisions"]["media"] = [{"kind": "measurement", "side": "local_only", "local_id": 1}]
        return detail

    monkeypatch.setattr(cloud_sync, "get_conflict_detail", with_statistics)
    monkeypatch.setattr(cloud_sync, "resolve_conflict_plan", lambda *a, **k: plans.append(k.get("plan")) or {})
    cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])
    assert all(plan.get("derived_statistics") == "unchanged" for plan in plans if plan.get("automatic_plan"))


def test_r10_3_a_tombstone_queued_under_a_stale_parent_waits_for_the_review(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import tombstones

    _cloud_, obs_id, obs_cloud_id = _linked(notes="first")
    _record(obs_id, ["images"])
    monkeypatch.setattr(tombstones, "list_pending_image_tombstones", lambda: [
        {"deleted_cloud_id": "img-1", "local_image_id": 0, "local_observation_id": 999,
         "deleted_observation_cloud_id": obs_cloud_id}])
    monkeypatch.setattr(tombstones, "reconcile_legacy_publish_exclusion_tombstones", lambda: {})
    calls = []
    client = type("C", (), {"soft_delete_image": lambda self, *a: calls.append(a)})()
    tombstones._push_pending_image_tombstones(client)
    assert calls == []


def test_r10_4a_the_first_delivery_never_sends_a_unit_reviewed_after_recording(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import observation_save_push

    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _desktop_edit(obs_id, notes="desktop")
    real = observation_save_push.record_save_attempt

    def review_after_recording(guard, attempt):
        result = real(guard, attempt)
        _record(obs_id, ["notes"], unread=True)
        return result

    monkeypatch.setattr(observation_save_push, "record_save_attempt", review_after_recording)
    _push(cloud.client(), images=False)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "first"


def test_r10_4b_the_frozen_insert_never_sends_after_a_review_opened(two_desktops, monkeypatch):
    from tests.test_sync_key_child_identity import ChildCloud, _observation

    cloud = ChildCloud()
    obs_id = _observation(notes="A")
    real = cloud_sync.sync_fault_point

    def review_after_freezing(point, **kwargs):
        if point == "after_create_marker":
            _record(obs_id, ["notes"], unread=True)
        return real(point, **kwargs)

    monkeypatch.setattr(cloud_sync, "sync_fault_point", review_after_freezing)
    _push(cloud.client(), images=False)

    assert _row("observations", obs_id)["cloud_id"] in (None, "")
    assert cloud.rows("observations") == []


def test_r10_5_an_automatic_image_plan_built_before_a_review_pushes_no_caption(two_desktops, tmp_path):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full, _prepare_all

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    image_cloud_id = int(_row("images", image_id)["cloud_id"])
    _set("images", image_id, notes="desktop caption")
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    plan = cloud_sync._build_plan_from_automatic_decisions(detail)
    assert any(item["kind"] == "image_metadata" for item in plan["items"]), plan
    _record(obs_id, ["images"], unread=True)

    try:
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan=plan,
                                         prepare_images_cb=_prepare_all)
    except Exception:
        pass

    [cloud_image] = [row for row in cloud.rows("observation_images") if int(row["id"]) == image_cloud_id]
    assert cloud_image.get("notes") != "desktop caption"
    assert "images" in _reviews(obs_id)


def test_r10_7_a_resolution_never_applies_a_unit_reviewed_during_its_save(two_desktops, monkeypatch):
    cloud, obs_id, obs_cloud_id = _linked(notes="first", habitat="first")
    _set("observations", obs_id, habitat="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web", notes="web notes")
    client = cloud.client()
    _push(client, images=False)
    real = client.save_observation_rpc

    def review_during(request):
        _record(obs_id, ["notes"], unread=True)
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", review_during)
    cloud_sync.resolve_conflict(client, obs_id, "keep_local", cloud_id=obs_cloud_id)

    assert _row("observations", obs_id)["notes"] == "first"
    assert "notes" in _reviews(obs_id)


def test_r10_8_the_commit_keeps_a_review_opened_just_before_it(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import observation_save_push

    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    client = cloud.client()
    _push(client, images=False)
    real = observation_save_push.commit_sync_result
    opened = []

    def review_before_commit(*args, **kwargs):
        if kwargs.get("acknowledge_attempt") and not opened:
            opened.append(1)
            _record(obs_id, ["images"], unread=True)
        return real(*args, **kwargs)

    monkeypatch.setattr(observation_save_push, "commit_sync_result", review_before_commit)
    result = cloud_sync.resolve_conflict(client, obs_id, "keep_local", cloud_id=obs_cloud_id)

    assert opened and "images" in _reviews(obs_id) and not result["settled"]


def test_r10_9_an_automatic_step_inside_a_resolution_ends_no_review(two_desktops):
    from utils.cloud_sync_impl.sync_commit import (
        commit_sync_result, outside_resolution_scope, read_guard, resolution_scope,
    )

    _cloud_, obs_id, _cid = _linked(notes="first")
    with resolution_scope(obs_id):
        _record(obs_id, ["habitat"], unread=True)     # opened while it runs
        assert commit_sync_result(read_guard(obs_id), review=frozenset())
        assert "habitat" in _reviews(obs_id)
        _record(obs_id, ["notes"])
        with outside_resolution_scope():
            commit_sync_result(read_guard(obs_id), review=frozenset())
    assert {"habitat", "notes"} <= set(_reviews(obs_id))


def test_r10_10_a_missing_provider_tuple_is_not_identical(two_desktops, monkeypatch):
    cloud, obs_id, obs_cloud_id = _linked(notes="same")
    _record(obs_id, ["identity"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert cloud_sync._copies_identical(detail, False, False)
    monkeypatch.setattr(cloud_sync, "tuple_enrichment_due", lambda local, remote: True)
    assert not cloud_sync._copies_identical(detail, False, False)


def test_r10_11_the_identical_acknowledgement_refuses_an_edit_during_its_second_read(
        two_desktops, tmp_path, monkeypatch):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, _image_id, _measurement_id = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    _record(obs_id, ["notes"])
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    real = cloud_sync._pull_remote_images_for_sync
    calls = []

    def edit_on_the_second_read(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="edited meanwhile")
        return real(*args, **kwargs)

    monkeypatch.setattr(cloud_sync, "_pull_remote_images_for_sync", edit_on_the_second_read)
    error = cloud_sync._acknowledge_identical_copies(client, obs_id, obs_cloud_id, detail)

    assert error is not None and "notes" in _reviews(obs_id)


def test_r10_12_a_reviewed_precision_can_be_taken_from_the_cloud(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first", gps_latitude=60.1, gps_longitude=10.2)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), location_precision="hidden")
    _set("observations", obs_id, location_precision="exact")
    _record(obs_id, ["location_precision"])
    client = cloud.client()

    result = cloud_sync.resolve_conflict(client, obs_id, "keep_cloud", cloud_id=obs_cloud_id)

    assert _row("observations", obs_id)["location_precision"] == "hidden"
    assert result["settled"], result


def test_r10_13_a_provenance_only_whole_row_review_has_a_chooser(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="same", gps_latitude=60.1, gps_longitude=10.2,
                                          location_source="manual")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), location_source="device_gps",
                         location_status="acquired")
    _record(obs_id, ["*"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert "location_source" in {row["field"] for row in detail["field_rows"]}


def test_r10_14_a_read_review_with_a_cloud_change_is_reported(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    _record(obs_id, ["notes"])
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")

    result = _push(cloud.client(), images=False)

    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], result["errors"]


# ── Codex re-challenge round 10 ─────────────────────────────────────────────


def test_r11_1_a_resolution_of_one_row_never_drains_anothers_reviewed_tombstone(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import tombstones
    from utils.cloud_sync_impl.sync_commit import resolution_scope

    _cloud_a, obs_a, _cid_a = _linked(notes="a")
    from tests.test_cloud_sync_interleavings import _linked as _linked_again
    _cloud_b, obs_b, cid_b = _linked_again(notes="b")
    _record(obs_b, ["images"], unread=True)
    monkeypatch.setattr(tombstones, "list_pending_image_tombstones", lambda: [
        {"deleted_cloud_id": "img-b", "local_image_id": 0, "local_observation_id": obs_b,
         "deleted_observation_cloud_id": cid_b}])
    monkeypatch.setattr(tombstones, "reconcile_legacy_publish_exclusion_tombstones", lambda: {})
    calls = []
    client = type("C", (), {"soft_delete_image": lambda self, *a: calls.append(a)})()
    with resolution_scope(obs_a):
        tombstones._push_pending_image_tombstones(client)
    assert calls == []


def test_r11_2_keeping_this_devices_photo_metadata_keeps_it(two_desktops, tmp_path):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full, _prepare_all

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    _set("images", image_id, notes="original")
    _set("observations", obs_id, sync_status="dirty")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    image_cloud_id = str(_row("images", image_id)["cloud_id"])
    cloud.edit_elsewhere("observation_images", int(image_cloud_id), notes="web")
    _record(obs_id, ["images"])
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, prepare_images_cb=_prepare_all, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "image_metadata", "local_id": image_id, "cloud_id": image_cloud_id,
                   "choice": "local"}],
    })

    [cloud_image] = [row for row in cloud.rows("observation_images") if str(row["id"]) == image_cloud_id]
    assert (_row("images", image_id)["notes"], cloud_image.get("notes")) == ("original", "original")


def test_r11_3_the_identity_adoption_keeps_a_cleared_common_name(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Cortinarius", species="violaceus", common_name="old name")
    _wipe_baseline(obs_cloud_id)
    _desktop_edit(obs_id, common_name="")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), selected_sporely_taxon_id=4242,
                         taxon_identity_state="sporely_v2")

    _push(cloud.client(), images=False)

    assert not _row("observations", obs_id)["common_name"]


def test_r11_7_a_statistics_review_opened_during_a_resolution_stops_the_recompute(two_desktops):
    from utils.cloud_sync_impl.sync_commit import resolution_scope

    _cloud_, obs_id, _cid = _linked(notes="first")
    with resolution_scope(obs_id):
        assert not cloud_sync._statistics_reviewed_now(obs_id)
        _record(obs_id, ["spore_statistics"], unread=True)
        assert cloud_sync._statistics_reviewed_now(obs_id)


def test_r11_10_a_gateway_word_is_no_proof_the_insert_was_refused():
    from utils.cloud_sync_impl import observation_create

    class Response:
        status_code, ok = 502, False

        def json(self):
            return {"code": "ERROR", "message": "bad gateway"}

    class Client:
        _REST_BASE_URL, _REST_TIMEOUT = "https://example.invalid", 1
        user_id = "u1"
        _s = type("S", (), {"request": lambda self, *a, **k: Response()})()

        def _check_upload_refusal(self):
            pass

        def _send_write(self, *_a, **_k):    # the client's one write (sync_writer)
            return self._s.request()

    with pytest.raises(observation_create.CreateTransportError):
        observation_create.post_observation_once(Client(), {"sync_key": "k"})


def test_r11_12_an_unconfirmed_older_precision_is_no_difference(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="same", gps_latitude=60.1, gps_longitude=10.2)
    snapshot = json.loads(cloud_sync._load_cloud_observation_snapshot(obs_cloud_id))
    snapshot["observation"]["location_precision"] = "hidden"
    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, json.dumps(snapshot))
    cloud.edit_elsewhere("observations", int(obs_cloud_id), location_precision="hidden")
    _set("observations", obs_id, location_precision="exact")
    _record(obs_id, ["notes"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert cloud_sync._copies_identical(detail, False, False)


def test_r11_14_a_reviewed_guess_with_a_cloud_change_is_reported(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Mycena", species="pura", species_guess="Mycena sp.")
    _record(obs_id, ["species_guess"])
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species_guess="Mycena rosea")

    result = _push(cloud.client(), images=False)

    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], result["errors"]


# ── Codex re-challenge round 11 ─────────────────────────────────────────────


def test_r12_1_the_tombstone_queue_drains_as_automatic_work_inside_a_resolution(two_desktops, tmp_path, monkeypatch):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full, _prepare_all
    from utils.cloud_sync_impl import image_push

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    image_cloud_id = str(_row("images", image_id)["cloud_id"])
    _set("images", image_id, notes="desktop caption")
    cloud.edit_elsewhere("observation_images", int(image_cloud_id), notes="web caption")
    _record(obs_id, ["images"])
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    scopes = []
    real = image_push._push_pending_image_tombstones

    def watch(*args, **kwargs):
        scopes.append(cloud_sync.in_resolution_scope())
        return real(*args, **kwargs)

    monkeypatch.setattr(image_push, "_push_pending_image_tombstones", watch)
    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, prepare_images_cb=_prepare_all, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "image_metadata", "local_id": image_id, "cloud_id": image_cloud_id, "choice": "local"}],
    })
    assert scopes and not any(scopes)


def test_r12_3_a_photo_difference_the_dialog_omits_is_not_identical(two_desktops, tmp_path):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    cloud.edit_elsewhere("observation_images", int(_row("images", image_id)["cloud_id"]), measure_color="#eeeeee")
    _set("images", image_id, measure_color="#aaaaaa")
    _record(obs_id, ["images"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert not cloud_sync._copies_identical(detail, False, False)


def test_r12_6_an_automatic_plan_chooses_no_photo_metadata(two_desktops, monkeypatch):
    from utils.cloud_sync_impl import image_push

    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    seen = []
    monkeypatch.setattr(cloud_sync, "_resolve_conflict_plan_linked",
                        lambda *a, **k: seen.append(set(image_push._LOCAL_METADATA_CHOSEN.get())) or {})
    cloud_sync.resolve_conflict_plan(cloud.client(), obs_id, cloud_id=obs_cloud_id, plan={
        "automatic_plan": True, "baseline": {},
        "items": [{"kind": "image_metadata", "local_id": 5, "cloud_id": "c5", "choice": "local"}],
    })
    assert seen == [set()]


def test_r12_9_a_gateway_code_outside_the_sqlstate_classes_proves_nothing():
    from utils.cloud_sync_impl import observation_create

    class Response:
        status_code, ok = 502, False

        def json(self):
            return {"code": "HTTP2"}

    class Client:
        _REST_BASE_URL, _REST_TIMEOUT = "https://example.invalid", 1
        user_id = "u1"
        _s = type("S", (), {"request": lambda self, *a, **k: Response()})()

        def _check_upload_refusal(self):
            pass

        def _send_write(self, *_a, **_k):    # the client's one write (sync_writer)
            return self._s.request()

    with pytest.raises(observation_create.CreateTransportError):
        observation_create.post_observation_once(Client(), {"sync_key": "k"})


def test_r12_10_a_guess_that_is_the_name_is_identical_to_none(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", species_guess="Amanita muscaria")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species_guess=None)
    _record(obs_id, ["species_guess"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert not detail["has_manual_conflicts"]
    assert cloud_sync._copies_identical(detail, False, False)


def test_r12_11_every_row_under_review_reaches_the_review_list(two_desktops):
    cloud, obs_id, _cid = _linked(notes="first")
    _record(obs_id, ["notes"])

    result = _push(cloud.client(), images=False)

    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], result["errors"]


# ── Codex re-challenge round 12 (regressions of rounds 10 and 11) ──────────


@pytest.mark.parametrize("review", [("images", False), ("notes", True)])
def test_r13_1_the_dialog_shows_a_photo_whole_and_the_choice_takes_the_photo(two_desktops, tmp_path, review):
    """Rewritten in S1 (single comparator; no automatic photo merge, owner
    decision 2026-12-17): a photo changed on both sides is shown whole, the
    cloud's colour edit beside the two-sided caption, under an images review
    and under an unread field review alike (nothing of it is automatic), so
    choosing this device's photo sends what the user saw, colour included."""
    from tests.test_sync_key_child_identity import ChildCloud, _create_full, _prepare_all

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    _set("images", image_id, notes="original", measure_color="#000000")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    image_cloud_id = str(_row("images", image_id)["cloud_id"])
    _set("images", image_id, notes="desktop")
    cloud.edit_elsewhere("observation_images", int(image_cloud_id), notes="web", measure_color="#eeeeee")
    unit, unread = review
    _record(obs_id, [unit], unread=unread)
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    [pair] = [p for p in detail["image_pairs"] if p.get("local") and p["local"].get("local_id") == image_id]
    shown = {row["field"]: row["change_origin"] for row in pair["metadata_diff_details"]}
    assert shown == {"notes": "both", "measure_color": "cloud"}

    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, prepare_images_cb=_prepare_all, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "image_metadata", "local_id": image_id, "cloud_id": image_cloud_id, "choice": "local"}],
    })

    [cloud_image] = [row for row in cloud.rows("observation_images") if str(row["id"]) == image_cloud_id]
    assert (cloud_image.get("notes"), cloud_image.get("measure_color")) == ("desktop", "#000000")


def test_r13_6_a_photo_gone_from_the_cloud_is_not_identical(two_desktops, tmp_path):
    from tests.test_sync_key_child_identity import ChildCloud, _create_full

    cloud = ChildCloud()
    obs_id, image_id, _m = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    cloud.edit_elsewhere("observation_images", int(_row("images", image_id)["cloud_id"]),
                         deleted_at="2026-12-17T10:00:00+00:00")
    _record(obs_id, ["images"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert not cloud_sync._copies_identical(detail, False, False)


def test_r13_7_numbers_are_equal_only_when_equal():
    import utils.cloud_sync_impl.reconciliation.compare as compare

    assert compare.same_photo("sort_order", 1, 1.0)
    scale = 7 / 200                     # a calibration scale
    assert not compare.same_photo("scale_microns_per_pixel", scale, scale + 3e-10)


@pytest.mark.parametrize("status,code", [(499, None), (502, "00000")])
def test_r13_8_no_definite_refusal_without_a_database_refusal(status, code):
    from utils.cloud_sync_impl import observation_create

    class Response:
        status_code, ok = status, False

        def json(self):
            return {"code": code} if code else {}

    class Client:
        _REST_BASE_URL, _REST_TIMEOUT = "https://example.invalid", 1
        user_id = "u1"
        _s = type("S", (), {"request": lambda self, *a, **k: Response()})()

        def _check_upload_refusal(self):
            pass

        def _send_write(self, *_a, **_k):    # the client's one write (sync_writer)
            return self._s.request()

    with pytest.raises(observation_create.CreateTransportError):
        observation_create.post_observation_once(Client(), {"sync_key": "k"})


def test_r13_11_a_plan_without_a_visibility_choice_shows_no_narrowing_review(two_desktops):
    from utils.cloud_sync_impl.sync_commit import resolution_scope, shown_reviews

    _cloud_, obs_id, _cid = _linked(notes="first")
    _record(obs_id, ["visibility"], reasons=("privacy_narrowing_saved",))
    with resolution_scope(obs_id, known_units=["images"]):
        assert "visibility" not in shown_reviews(obs_id)
    with resolution_scope(obs_id, known_units=["images"], admit_narrowing=True):
        assert "visibility" in shown_reviews(obs_id)


def test_r13_14_an_images_review_stops_the_statistics_recompute(two_desktops):
    _cloud_, obs_id, _cid = _linked(notes="first")
    _record(obs_id, ["images"])
    assert cloud_sync._statistics_reviewed_now(obs_id)


def test_r13_16_a_blank_guess_beside_the_clouds_derived_one_is_identical(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", species_guess=None)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species_guess="Amanita muscaria")
    _record(obs_id, ["species_guess"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert cloud_sync._copies_identical(detail, False, False)
