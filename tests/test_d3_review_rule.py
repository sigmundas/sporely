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

    assert cloud_sync._adoption_review_open(local_id)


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
