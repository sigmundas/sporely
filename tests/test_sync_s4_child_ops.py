"""S4 of the desktop sync executor redesign: one decision per linked photo,
version-conditional child writes under persisted operation records, and the
lost-answer cases of §6 ("Lost answer with B").

The cloud is the in-memory PostgREST double of ``test_sync_key_child_identity``
extended with the D6 version half (option B): ``observation_images.row_version``
moves on every content write and is filtered like any column. A mock
transport: these tests prove the client flow, not live server behavior (the
isolated-stack wire check of S0 covers the server).

Design: docs/plans/active/2026-12-17-desktop-sync-executor-redesign.md §2, §3.3, §6.
"""

from __future__ import annotations

import copy
import json

import pytest
import requests

from database import observation_sync_state as state
from database.models import ImageDB
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    ChildCloud,
    _image,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from utils import cloud_sync
from utils.cloud_sync_impl import child_writer, sync_writer
from utils.cloud_sync_impl.sync_commit import AUTOMATIC
from utils.cloud_sync_impl.sync_writer import ChildOp, WriteTicketError


class VersionedCloud(ChildCloud):
    """The shared double (photo rows versioned as option B; ``versioned=False``
    is option A'), plus a PATCH that loses its answer after it landed
    (``lose_next_patch_answer``) or before (``drop_next_patch``)."""

    def __init__(self, *, versioned: bool = True):
        super().__init__()
        self.child_row_version = versioned
        self.lose_next_patch_answer = False
        self.drop_next_patch = False

    def _patch(self, table, filters, payload, headers, **_kw):
        if table == "observation_images" and self.drop_next_patch:
            self.drop_next_patch = False
            raise requests.ConnectionError("connection reset before the request was read")
        matched = bool(self._match(table, filters))
        response = super()._patch(table, filters, payload, headers)
        if table == "observation_images" and self.lose_next_patch_answer and matched:
            self.lose_next_patch_answer = False
            raise requests.Timeout("read timed out after the PATCH landed")
        return response


def _linked_photo(tmp_path, cloud):
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path, image_type="field", name="p.jpg")
    assert _push(cloud.client())["errors"] == []
    [row] = cloud.rows("observation_images")
    return obs_id, image_id, row


def _edit_locally(image_id, **values):
    ImageDB.update_image(image_id, **values)


def _push_without_answer(client):
    """A push whose photo write got no answer: a temporary error for the
    whole sync; the operation stays outstanding for the next one."""
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(client)


def _photo_patches(cloud):
    return [w for w in cloud.writes("observation_images", "PATCH")]


def _reviews(obs_id) -> dict:
    conn = get_connection()
    try:
        return state.review_ids(conn.cursor(), obs_id)
    finally:
        conn.close()


def _child_op(kind, unit):
    conn = get_connection()
    try:
        return state.load_child_op(conn.cursor(), kind, unit)
    finally:
        conn.close()


def _child_baseline(obs_id, cloud_id):
    conn = get_connection()
    try:
        return state.child_baseline_row(conn.cursor(), obs_id, "photo", str(cloud_id))
    finally:
        conn.close()


def test_a_local_edit_is_one_version_conditional_patch_and_its_baseline_has_the_version(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    version = cloud.rows("observation_images")[0]["row_version"]
    _edit_locally(image_id, notes="desktop note")
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    [patch] = _photo_patches(cloud)
    assert ("row_version", f"eq.{version}") in patch["params"]
    assert patch["payload"] == {"notes": "desktop note"}
    assert cloud.rows("observation_images")[0]["notes"] == "desktop note"
    snapshot, baseline_version = _child_baseline(obs_id, row["id"])
    assert snapshot["notes"] == "desktop note"
    assert _child_op("photo", f"photo:{row['id']}") is None
    assert baseline_version is None or baseline_version == version + 1


def test_a_web_edit_between_read_and_write_is_a_review_never_an_overwrite(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.after_get = None
    reads = {"n": 0}

    def edit_after_the_listing(table, filters):
        # The web edits the photo right after the push read it.
        if table == "observation_images" and reads["n"] == 0:
            reads["n"] += 1
            cloud.edit_elsewhere("observation_images", row["id"], notes="web note")

    cloud.after_get = edit_after_the_listing
    cloud.requests.clear()

    _push(cloud.client())

    assert cloud.rows("observation_images")[0]["notes"] == "web note"
    assert f"photo:{row['id']}" in _reviews(obs_id)
    assert _row("images", image_id)["notes"] == "desktop note"
    assert _child_op("photo", f"photo:{row['id']}") is None


def test_a_lost_answer_of_a_landed_patch_is_acknowledged_without_a_resend(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.lose_next_patch_answer = True

    _push_without_answer(cloud.client())

    op = _child_op("photo", f"photo:{row['id']}")
    assert op is not None and op["state"] == "sending"     # outstanding: the next sync settles it
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    assert _photo_patches(cloud) == [], "a landed write is never resent"
    assert _child_op("photo", f"photo:{row['id']}") is None
    assert _child_baseline(obs_id, row["id"])[0]["notes"] == "desktop note"
    assert f"photo:{row['id']}" not in _reviews(obs_id)


def test_a_lost_request_that_never_landed_is_delivered_again_at_the_same_version(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    version = cloud.rows("observation_images")[0]["row_version"]
    _edit_locally(image_id, notes="desktop note")
    cloud.drop_next_patch = True

    _push_without_answer(cloud.client())
    assert _child_op("photo", f"photo:{row['id']}") is not None
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    [patch] = _photo_patches(cloud)
    assert ("row_version", f"eq.{version}") in patch["params"]
    assert patch["payload"] == {"notes": "desktop note"}
    assert cloud.rows("observation_images")[0]["notes"] == "desktop note"
    assert _child_op("photo", f"photo:{row['id']}") is None


def test_a_revert_after_a_lost_answer_is_reviewed_never_resent(two_desktops, tmp_path):
    # §6: the record, not the local diff, decides: a restart never resends a
    # value the cloud has since reverted.
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.lose_next_patch_answer = True
    _push_without_answer(cloud.client())
    cloud.edit_elsewhere("observation_images", row["id"], notes=None)   # the web reverts it
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert cloud.rows("observation_images")[0]["notes"] is None
    assert f"photo:{row['id']}" in _reviews(obs_id)
    assert _child_op("photo", f"photo:{row['id']}") is None


def test_without_a_row_version_an_unsettled_answer_is_uncertain_and_held(two_desktops, tmp_path):
    # Option A' (no D6 column): the precondition is updated_at; a row that
    # shows the old values under another timestamp may have been reverted.
    cloud = VersionedCloud(versioned=False)
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.lose_next_patch_answer = True
    _push_without_answer(cloud.client())
    op = _child_op("photo", f"photo:{row['id']}")
    assert op is not None and op["sent"]["precondition"].startswith("updated_at=eq.")
    cloud.edit_elsewhere("observation_images", row["id"], notes=None)
    cloud.requests.clear()

    result = _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert _child_op("photo", f"photo:{row['id']}")["state"] == "uncertain"
    assert any("uncertain" in str(error) for error in result["errors"])
    cloud.requests.clear()
    _push(cloud.client())
    assert _photo_patches(cloud) == [], "an uncertain write is never resent automatically"


def test_a_cloud_only_edit_is_applied_with_the_rows_own_baseline(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    cloud.edit_elsewhere("observation_images", row["id"], notes="web note")
    cloud.requests.clear()

    _pull(cloud.client())
    _push(cloud.client())

    assert _photo_patches(cloud) == [], "a one-sided cloud edit is never overwritten"
    assert _row("images", image_id)["notes"] == "web note"


def test_both_sides_changed_in_different_fields_is_one_review_of_the_photo(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.edit_elsewhere("observation_images", row["id"], stain="Melzer")
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert f"photo:{row['id']}" in _reviews(obs_id)
    assert "images" not in _reviews(obs_id)
    assert _row("images", image_id)["notes"] == "desktop note"
    assert cloud.rows("observation_images")[0]["stain"] == "Melzer"


def test_a_review_opened_after_authorization_is_neither_baselined_nor_ended(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    unit = f"photo:{row['id']}"
    before = _child_baseline(obs_id, row["id"])[0]
    op = child_writer.authorize_child(
        observation_id=obs_id, cloud_observation_id=_row("observations", obs_id)["cloud_id"],
        link_generation=_row("observations", obs_id)["sync_link_generation"], kind="photo", unit_key=unit,
        op="patch", authority=AUTOMATIC, expected_row_version=1, sent={"notes": "x"},
        before={}, precondition="row_version=eq.1",
    )
    cloud_sync.record_child_review(obs_id, [unit], reasons=["opened meanwhile"])

    cloud_sync.acknowledge_child_op(op, baseline={**before, "notes": "x"}, row_version=2,
                                    cloud_id=str(row["id"]), local_id=image_id)

    assert _child_op("photo", unit) is None
    assert unit in _reviews(obs_id)
    assert _child_baseline(obs_id, row["id"])[0].get("notes") == before.get("notes")


def test_a_row_with_an_outstanding_operation_refuses_a_second_writer(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, row = _linked_photo(tmp_path, cloud)
    kwargs = dict(
        observation_id=obs_id, cloud_observation_id=_row("observations", obs_id)["cloud_id"],
        link_generation=_row("observations", obs_id)["sync_link_generation"], kind="photo",
        unit_key=f"photo:{row['id']}", op="patch", authority=AUTOMATIC,
        expected_row_version=1, sent={"notes": "x"}, before={}, precondition="row_version=eq.1",
    )
    child_writer.authorize_child(**kwargs)
    with pytest.raises(sync_writer.ChildOpOutstanding):
        child_writer.authorize_child(**kwargs)


def test_a_reviewed_row_is_never_authorized_automatically(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, row = _linked_photo(tmp_path, cloud)
    unit = f"photo:{row['id']}"
    for review in ([unit], ["images"], ["*"]):
        conn = get_connection()
        try:
            state.clear_review(conn.cursor(), obs_id)
            state.record_review(conn.cursor(), obs_id, review)
            conn.commit()
        finally:
            conn.close()
        with pytest.raises(sync_writer.ChildOpHeld) as held:
            child_writer.authorize_child(
                observation_id=obs_id, cloud_observation_id=_row("observations", obs_id)["cloud_id"],
                link_generation=_row("observations", obs_id)["sync_link_generation"], kind="photo",
                unit_key=unit, op="patch", authority=AUTOMATIC, expected_row_version=1,
                sent={"notes": "x"}, before={}, precondition="row_version=eq.1",
            )
        assert held.value.reason == "review"
        assert _child_op("photo", unit) is None
    # Another photo's review does not lock this one.
    conn = get_connection()
    try:
        state.clear_review(conn.cursor(), obs_id)
        state.record_review(conn.cursor(), obs_id, ["photo:other"])
        conn.commit()
    finally:
        conn.close()
    child_writer.authorize_child(
        observation_id=obs_id, cloud_observation_id=_row("observations", obs_id)["cloud_id"],
        link_generation=_row("observations", obs_id)["sync_link_generation"], kind="photo",
        unit_key=unit, op="patch", authority=AUTOMATIC, expected_row_version=1,
        sent={"notes": "x"}, before={}, precondition="row_version=eq.1",
    )


def test_a_child_ticket_binds_its_row_precondition_and_body(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, row = _linked_photo(tmp_path, cloud)
    op = child_writer.authorize_child(
        observation_id=obs_id, cloud_observation_id=_row("observations", obs_id)["cloud_id"],
        link_generation=_row("observations", obs_id)["sync_link_generation"], kind="photo",
        unit_key=f"photo:{row['id']}", op="patch", authority=AUTOMATIC, expected_row_version=3,
        sent={"notes": "x"}, before={}, precondition="row_version=eq.3",
    )
    base = f"https://example.test/rest/v1/observation_images?id=eq.{row['id']}&user_id=eq.u"
    with pytest.raises(WriteTicketError):         # no precondition
        sync_writer.child_op_ticket(op, account="u", method="PATCH", url=base, json_body={"notes": "x"})
    with pytest.raises(WriteTicketError):         # another row
        sync_writer.child_op_ticket(op, account="u", method="PATCH",
                                    url=base.replace(str(row["id"]), "999") + "&row_version=eq.3",
                                    json_body={"notes": "x"})
    with pytest.raises(WriteTicketError):         # another body
        sync_writer.child_op_ticket(op, account="u", method="PATCH", url=base + "&row_version=eq.3",
                                    json_body={"notes": "y"})
    with pytest.raises(WriteTicketError):         # another delivery
        sync_writer.child_op_ticket(ChildOp(**{**op.__dict__, "delivery": 2}), account="u", method="PATCH",
                                    url=base + "&row_version=eq.3", json_body={"notes": "x"})
    ticket = sync_writer.child_op_ticket(op, account="u", method="PATCH", url=base + "&row_version=eq.3",
                                         json_body={"notes": "x"})
    assert ticket.path == "child.photo.patch"


def test_photo_metadata_is_no_longer_a_legacy_write_path():
    assert "photo.metadata" not in sync_writer.LEGACY_PATHS


# ── Codex S4 round 1 regressions ───────────────────────────────────────────


def _authorize(obs_id, unit, **overrides):
    kwargs = dict(
        observation_id=obs_id, cloud_observation_id=_row("observations", obs_id)["cloud_id"],
        link_generation=_row("observations", obs_id)["sync_link_generation"], kind="photo", unit_key=unit,
        op="patch", authority=AUTOMATIC, expected_row_version=1, sent={"notes": "x"}, before={},
        precondition="row_version=eq.1",
    )
    kwargs.update(overrides)
    return child_writer.authorize_child(**kwargs)


def test_the_image_read_selects_what_pins_a_photo_write():
    client = cloud_sync.SporelyCloudClient("token", "u")
    columns = client._observation_image_select_columns().split(",")
    assert "updated_at" in columns and "row_version" in columns
    client._observation_image_row_version_unsupported = True
    assert "row_version" not in client._observation_image_select_columns().split(",")


def test_a_row_read_without_version_or_timestamp_is_never_written(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    with pytest.raises(sync_writer.ChildOpHeld) as held:
        cloud_sync.send_child_patch(
            cloud.client(), observation_id=obs_id, obs_cloud_id=_row("observations", obs_id)["cloud_id"],
            link_generation=0, kind="photo", cloud_id=str(row["id"]), local_id=image_id, body={"notes": "x"},
            remote_row={"id": row["id"]}, authority=AUTOMATIC, baseline_of=dict, previous_baseline=None,
        )
    assert held.value.reason == "precondition"
    assert _child_op("photo", f"photo:{row['id']}") is None


@pytest.mark.parametrize("narrowing", [{"location_public": 0}, {"spore_data_visibility": "private"}])
def test_a_narrower_public_gps_or_spore_data_visibility_holds_child_writes(two_desktops, tmp_path, narrowing):
    cloud = VersionedCloud()
    obs_id, _image_id, row = _linked_photo(tmp_path, cloud)
    conn = get_connection()
    try:
        conn.execute("UPDATE observations SET location_public = 1, spore_data_visibility = 'public' WHERE id = ?",
                     (obs_id,))
        snapshot = json.loads(state.load_baseline(conn.cursor(), _row("observations", obs_id)["cloud_id"]))
        snapshot["observation"].update({"location_public": True, "spore_data_visibility": "public"})
        state.write_baseline(conn.cursor(), obs_id, _row("observations", obs_id)["cloud_id"], json.dumps(snapshot),
                             _row("observations", obs_id)["sync_link_generation"])
        assert cloud_sync.privacy_hold(conn.cursor(), obs_id) is None
        column, value = next(iter(narrowing.items()))
        conn.execute(f"UPDATE observations SET {column} = ? WHERE id = ?", (value, obs_id))
        conn.commit()
    finally:
        conn.close()
    with pytest.raises(sync_writer.ChildOpHeld) as held:
        _authorize(obs_id, f"photo:{row['id']}")
    assert held.value.reason == "privacy"


def test_a_photo_moved_since_the_read_is_not_written_for_its_old_observation(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    other = _observation()
    conn = get_connection()
    try:
        conn.execute("UPDATE images SET observation_id = ? WHERE id = ?", (other, image_id))
        conn.commit()
    finally:
        conn.close()
    with pytest.raises(sync_writer.ChildOpHeld) as held:
        _authorize(obs_id, f"photo:{row['id']}", local_id=image_id)
    assert held.value.reason == "binding"


def test_a_cloud_apply_never_replaces_an_edit_made_after_the_decision(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    seq = _row("observations", obs_id)["sync_edit_seq"]
    _edit_locally(image_id, notes="newer local note")
    result = cloud_sync.commit_child_apply(
        observation_id=obs_id, cloud_observation_id=_row("observations", obs_id)["cloud_id"],
        link_generation=_row("observations", obs_id)["sync_link_generation"], kind="photo",
        unit_key=f"photo:{row['id']}", cloud_id=str(row["id"]), local_id=image_id, row_version=2,
        baseline={"notes": "web"}, apply=lambda cursor: cursor.execute(
            "UPDATE images SET notes = 'web' WHERE id = ?", (image_id,)), edit_seq=seq,
    )
    assert not result.committed and result.reason == "edit_seq"
    assert _row("images", image_id)["notes"] == "newer local note"


def test_a_ticket_is_built_from_the_persisted_authorization(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, row = _linked_photo(tmp_path, cloud)
    op = _authorize(obs_id, f"photo:{row['id']}")
    url = (f"https://example.test/rest/v1/observation_images?id=eq.{row['id']}&user_id=eq.u"
           f"&row_version=eq.1")
    forged = ChildOp(**{**op.__dict__, "sent": {"notes": "forged"}})
    with pytest.raises(WriteTicketError):
        sync_writer.child_op_ticket(forged, account="u", method="PATCH", url=url, json_body={"notes": "forged"})


def test_an_authorized_operation_keeps_its_observation_pending(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, _image_id, row = _linked_photo(tmp_path, cloud)
    assert _row("observations", obs_id)["sync_status"] == "synced"
    _authorize(obs_id, f"photo:{row['id']}")
    assert _row("observations", obs_id)["sync_status"] == "dirty"


def test_a_resolution_does_not_start_while_a_photo_write_is_unsettled(two_desktops, tmp_path):
    cloud = VersionedCloud(versioned=False)
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.lose_next_patch_answer = True
    _push_without_answer(cloud.client())
    cloud.edit_elsewhere("observation_images", row["id"], notes=None)
    cloud.requests.clear()
    with pytest.raises(cloud_sync.CloudSyncError, match="unsettled"):
        cloud_sync.resolve_conflict(cloud.client(), obs_id, "keep_cloud")
    assert _photo_patches(cloud) == []


# ── Codex S4 round 2 regressions ───────────────────────────────────────────


def test_without_a_row_version_a_dropped_request_is_uncertain_not_resent(two_desktops, tmp_path):
    # Option A': nothing proves a write did not land, so it is never resent.
    cloud = VersionedCloud(versioned=False)
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.drop_next_patch = True
    _push_without_answer(cloud.client())
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert _child_op("photo", f"photo:{row['id']}")["state"] == "uncertain"


def test_a_photo_moved_or_deleted_in_the_cloud_is_never_restored_by_a_metadata_write(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.edit_elsewhere("observation_images", row["id"], deleted_at="2026-12-18T00:00:00+00:00")
    cloud.requests.clear()

    _push(cloud.client())

    assert _photo_patches(cloud) == []
    assert cloud.rows("observation_images")[0]["deleted_at"] is not None


def test_a_proven_undelivered_write_that_cannot_be_delivered_now_is_abandoned(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    unit = f"photo:{row['id']}"
    version = cloud.rows("observation_images")[0]["row_version"]
    _authorize(obs_id, unit, expected_row_version=version, precondition=f"row_version=eq.{version}",
               before=dict(cloud.rows("observation_images")[0]), local_id=image_id)
    cloud_sync.record_child_review(obs_id, [unit], reasons=["a resolution's shown review"])

    with pytest.raises(sync_writer.ChildOpHeld):
        cloud_sync.settle_outstanding(cloud.client(), "photo", unit, local_id=image_id,
                                      baseline_of=cloud_sync.photo_baseline_of)

    assert _child_op("photo", unit) is None, "never left blocking the row"
    assert _photo_patches(cloud) == []
    assert unit in _reviews(obs_id)


def test_inside_a_resolution_only_the_decided_photos_apply_with_its_authority(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    unit = f"photo:{row['id']}"
    cloud.edit_elsewhere("observation_images", row["id"], notes="web note")
    cloud_sync.record_child_review(obs_id, [unit], reasons=["shown"])
    remote = cloud.rows("observation_images")
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]

    with cloud_sync.resolution_scope(obs_id), cloud_sync.resolution_photos([]):
        cloud_sync.reconcile_cloud_photos(cloud.client(), obs_cloud_id, obs_id, remote)
    assert _row("images", image_id)["notes"] != "web note", "an undecided reviewed photo is left alone"

    with cloud_sync.resolution_scope(obs_id), cloud_sync.resolution_photos([image_id]):
        cloud_sync.reconcile_cloud_photos(cloud.client(), obs_cloud_id, obs_id, remote)
    assert _row("images", image_id)["notes"] == "web note"


def test_an_unsettled_photo_write_holds_its_bytes(two_desktops, tmp_path):
    cloud = VersionedCloud(versioned=False)
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="desktop note")
    cloud.lose_next_patch_answer = True
    _push_without_answer(cloud.client())
    cloud.edit_elsewhere("observation_images", row["id"], notes=None)
    _push(cloud.client())                       # now uncertain
    cloud.media_requests.clear()
    ImageDB.update_image(image_id, notes="another edit")

    result = _push(cloud.client())

    assert [m for m in cloud.media_requests if m[0] == "PUT"] == []
    assert any("uncertain" in str(error) or "unsettled" in str(error) for error in result["errors"])


# ── Codex S4 round 3 regressions ───────────────────────────────────────────


def test_a_pull_never_applies_a_photo_with_an_unsettled_write(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="B")
    cloud.lose_next_patch_answer = True
    _push_without_answer(cloud.client())          # B landed, its answer lost
    _edit_locally(image_id, notes="C")            # a newer local edit

    _pull(cloud.client())

    assert _row("images", image_id)["notes"] == "C"
    assert _child_op("photo", f"photo:{row['id']}") is not None


def test_a_bulk_snapshot_never_baselines_a_cloud_value_the_local_photo_does_not_hold(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    before = cloud_sync.baseline_photos(obs_cloud_id)[str(row["id"])]
    cloud.edit_elsewhere("observation_images", row["id"], notes="web note")
    remote = cloud.rows("observation_images")
    # The web note was not applied locally (a resolution's undecided photo,
    # or a replay without the apply hook): the stored baseline keeps the old
    # element, read in the commit's own transaction.
    cloud_sync._store_remote_snapshot(cloud.client(), obs_cloud_id, remote_images=remote)
    assert cloud_sync.baseline_photos(obs_cloud_id)[str(row["id"])] == before
    assert _child_baseline(obs_id, row["id"])[0] == before


# ── Codex re-review of the round-3 fixes (S4b step 1) ───────────────────────


def _lost_answer_then_newer_edit(tmp_path, cloud):
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    _edit_locally(image_id, notes="B")
    cloud.lose_next_patch_answer = True
    _push_without_answer(cloud.client())          # B landed, its answer lost
    _edit_locally(image_id, notes="C")            # a newer local edit
    return obs_id, image_id, row


def test_materializing_never_applies_a_photo_with_an_unsettled_write(two_desktops, tmp_path, monkeypatch):
    cloud = VersionedCloud()
    obs_id, image_id, row = _lost_answer_then_newer_edit(tmp_path, cloud)
    applied = []
    monkeypatch.setattr(cloud_sync, "_ensure_local_metadata_only_microscope_anchor",
                        lambda *a, **k: applied.append(a))
    monkeypatch.setattr(cloud_sync, "_sync_existing_remote_image_to_local",
                        lambda *a, **k: applied.append(a))
    from pathlib import Path as _P

    _P(_row("images", image_id)["filepath"]).unlink()      # the repair path

    summary = cloud_sync.materialize_cloud_media_for_observation(cloud.client(), obs_id)

    assert applied == []
    assert _row("images", image_id)["notes"] == "C"
    assert any("unsettled" in w for w in summary["warnings"])


def test_order_normalization_never_moves_a_photo_with_an_unsettled_write(two_desktops, tmp_path):
    from utils.cloud_sync_impl import image_pull

    obs_id = _observation()
    field = _image(obs_id, tmp_path, image_type="field", name="f.jpg")
    micro = _image(obs_id, tmp_path, image_type="microscope", name="m.jpg")
    conn = get_connection()
    try:
        conn.execute("UPDATE images SET sort_order = 0, cloud_id = 'c-micro', source_role = 'cloud_recovery_cache' "
                     "WHERE id = ?", (micro,))
        conn.execute("UPDATE images SET sort_order = 1, cloud_id = 'c-field' WHERE id = ?", (field,))
        conn.execute("UPDATE observations SET cloud_id = 'c-obs' WHERE id = ?", (obs_id,))
        conn.commit()
        state.insert_child_op(conn.cursor(), observation_id=obs_id, kind="photo", unit_key="photo:c-micro",
                              op="patch", authority="automatic", link_generation=0, expected_row_version=1,
                              sent={"fields": {"sort_order": 0}}, before={})
        conn.commit()
    finally:
        conn.close()

    image_pull._normalize_cloud_pulled_image_order(obs_id)

    assert _row("images", micro)["sort_order"] == 0, "held until its write is settled"


def test_a_bulk_commit_keeps_a_newer_per_row_acknowledgement_of_a_held_photo(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    cloud.edit_elsewhere("observation_images", row["id"], notes="web note")
    snapshot = cloud_sync._cloud_observation_snapshot(
        cloud.client().get_observation(obs_cloud_id), [], [])
    snapshot = cloud_sync.with_held_children(snapshot, {"photo": [str(row["id"])]})
    acknowledged = {**cloud_sync.baseline_photos(obs_cloud_id)[str(row["id"])], "notes": "B"}
    # An acknowledgement committed between the bulk read and its commit.
    conn = get_connection()
    try:
        state.write_child_baseline(conn.cursor(), kind="photo", cloud_id=str(row["id"]), observation_id=obs_id,
                                   link_generation=_row("observations", obs_id)["sync_link_generation"],
                                   local_id=image_id, row_version=5, snapshot=acknowledged)
        conn.commit()
    finally:
        conn.close()

    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, snapshot)

    assert _child_baseline(obs_id, row["id"]) == (acknowledged, 5)


def test_a_bulk_commit_never_baselines_a_photo_with_an_outstanding_write_even_when_values_match(
        two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    before = _child_baseline(obs_id, row["id"])
    _edit_locally(image_id, notes="B")
    cloud.lose_next_patch_answer = True
    _push_without_answer(cloud.client())          # both copies now show B

    cloud_sync._store_remote_snapshot(cloud.client(), obs_cloud_id)

    assert _child_baseline(obs_id, row["id"]) == before, "its own acknowledgement decides"


def test_a_failed_binding_read_never_stores_an_unprotected_baseline(two_desktops, tmp_path, monkeypatch):
    import sqlite3

    from utils.cloud_sync_impl import baseline

    def locked():
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(baseline, "get_connection", locked)
    with pytest.raises(sqlite3.OperationalError):
        baseline.held_child_rows("c-obs", [{"id": 1}], None)


def test_upload_facts_are_written_only_onto_the_key_they_describe():
    from utils.cloud_sync_impl import reconcile_child

    op = ChildOp(op_id=1, observation_id=1, kind="photo", unit_key="photo:7", op="patch", authority=AUTOMATIC,
                 link_generation=0, expected_row_version=3, sent={"stored_width": 640},
                 before={"observation_id": "9", "storage_path": "u/k1.jpg"}, precondition="row_version=eq.3")

    class _Client:
        user_id = "u"

    path = reconcile_child._row_path(_Client(), op, "7")
    assert "storage_path=eq.u%2Fk1.jpg" in path


def test_a_recovery_copy_without_a_cloud_object_is_reconciled_in_the_prepass(two_desktops, tmp_path):
    from utils.cloud_sync_impl import image_push

    cloud = VersionedCloud()
    obs_id, image_id, row = _linked_photo(tmp_path, cloud)
    conn = get_connection()
    try:
        conn.execute("UPDATE images SET source_role = 'cloud_recovery_cache', synced_at = '2026-01-01' "
                     "WHERE id = ?", (image_id,))
        conn.commit()
    finally:
        conn.close()
    for stored in cloud.tables["observation_images"]:
        stored["storage_path"] = None
    _edit_locally(image_id, notes="device note")
    cloud.requests.clear()
    held: list[str] = []

    skipped = image_push._push_linked_photos_without_new_bytes(
        cloud.client(), _row("observations", obs_id), _row("observations", obs_id)["cloud_id"],
        cloud.rows("observation_images"), held=held,
    )

    assert image_id in skipped
    assert [p["payload"].get("notes") for p in _photo_patches(cloud)] == ["device note"]
