"""R2b part 2, challenge round 2 findings 2, 3, 4, 5 and 8 (redesign §11.8).

The cloud is the shared PostgREST and media Worker double of
``test_sync_key_child_identity`` below the real client: these tests prove
the client flow, not live server behaviour.
"""

from __future__ import annotations


import shutil
from pathlib import Path

import pytest
import requests

from database import observation_sync_state as state
from database.models import ImageDB, ObservationDB
from database.schema import get_connection
from tests.test_sync_key_child_identity import (
    USER_ID,
    ChildCloud,
    _create_full,
    _FakeResponse,
    _image,
    _Killed,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r2a_part2 import _linked_full
from utils import cloud_sync
from utils.cloud_sync_impl import anchors, image_push
from utils.cloud_sync_impl.child_reconcile import (
    CHILD_SEND_ALL,
    begin_child_pass,
    reconcile_child_photos,
    reconcile_children,
)
from utils.cloud_sync_impl.sync_commit import record_child_review

# (Direct calls of the child writers, outside a push: conftest.)
pytestmark = pytest.mark.usefixtures("direct_child_writes")


def _execute(sql: str, params=()) -> None:
    conn = get_connection()
    try:
        conn.execute(sql, params)
        conn.commit()
    finally:
        conn.close()


def _value(sql: str, params=()):
    conn = get_connection()
    try:
        row = conn.execute(sql, params).fetchone()
        return row[0] if row else None
    finally:
        conn.close()


def _puts(cloud) -> list[str]:
    return [key for method, key in cloud.media_requests if method == "PUT"]


def _try_push(cloud, **kwargs) -> None:
    """A sync whose photo fails or waits (reported, or raised)."""
    try:
        _push(cloud.client(), **kwargs)
    except cloud_sync.CloudSyncError:
        pass


def _anchor_only(tmp_path):
    """A measured microscope photo linked to its file-less anchor."""
    cloud = ChildCloud()
    obs_id, image_id, measurement_id = _create_full(tmp_path)
    cloud_sync.set_image_cloud_selected(image_id, False)
    assert _push(cloud.client())["errors"] == []
    [anchor] = cloud.rows("observation_images")
    assert anchor["storage_path"] is None
    assert str(_row("images", image_id)["cloud_id"]) == str(anchor["id"])
    return cloud, obs_id, image_id, measurement_id, anchor


# ── Finding 2: a write never establishes a baseline ──────────────────────────


def test_an_anchor_purpose_write_never_turns_a_disagreement_into_a_send(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, anchor = _anchor_only(tmp_path)
    cloud.edit_elsewhere("observation_images", anchor["id"], metadata_purpose="owner_sync", notes="web notes")
    ImageDB.update_image(image_id, notes="desktop notes")
    _execute("DELETE FROM child_sync_baselines WHERE kind = 'photo' AND cloud_id = ?", (str(anchor["id"]),))

    client = cloud.client()
    ctx = begin_child_pass(client, obs_id, str(anchor["observation_id"]))
    reconcile_child_photos(client, ctx, send=CHILD_SEND_ALL)

    [row] = cloud.rows("observation_images")
    assert row["metadata_purpose"] == "public_microscopy", "the owed purpose went"
    assert row["notes"] == "web notes", "the unreviewed disagreement is never overwritten"
    assert _value("SELECT 1 FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?",
                  (obs_id, state.photo_unit(anchor["id"]))), "it is a review"


# ── Finding 3: one check before every object ─────────────────────────────────


def _uncheck(obs_id, image_id):
    cloud_sync.set_image_cloud_selected(image_id, False)


def _review(obs_id, image_id):
    record_child_review(obs_id, [state.photo_unit(_row("images", image_id)["cloud_id"])], reasons=["test"])


def _narrow(obs_id, image_id):
    _execute("UPDATE observations SET sharing_scope = 'private' WHERE id = ?", (obs_id,))


@pytest.mark.parametrize("change", [_uncheck, _review, _narrow])
@pytest.mark.parametrize("stage", ["full", "thumb", "original"])
def test_no_object_is_sent_after_the_photo_stopped_allowing_it(two_desktops, monkeypatch, tmp_path, stage, change):
    cloud = ChildCloud()
    obs_id = _observation()
    _execute("UPDATE observations SET sharing_scope = 'public' WHERE id = ?", (obs_id,))
    image_id = _image(obs_id, tmp_path)
    if stage == "original":
        monkeypatch.setattr(cloud_sync, "is_full_resolution_original_sync_enabled", lambda: True)
        monkeypatch.setattr(image_push, "resolve_full_original_upload_source",
                            lambda img: {"source_path": img["filepath"], "source_kind": "filepath"})
    changed_at: list[int] = []

    def change_now():
        if not changed_at:
            changed_at.append(len(_puts(cloud)))
            change(obs_id, image_id)

    real_prepare, real_media = cloud_sync._prepare_cloud_image_upload_file, cloud.media

    def prepare(path, *args, **kwargs):     # the encoding of the full object, or of the original
        result = real_prepare(path, *args, **kwargs)
        if stage == "full" or (stage == "original" and len(_puts(cloud)) == 2):
            change_now()
        return result

    def media(method, url, **kwargs):
        response = real_media(method, url, **kwargs)
        if stage == "thumb" and method.upper() == "PUT":
            change_now()
        return response

    monkeypatch.setattr(cloud_sync, "_prepare_cloud_image_upload_file", prepare)
    monkeypatch.setattr(cloud, "media", media)
    _try_push(cloud)

    assert changed_at == [{"full": 0, "thumb": 1, "original": 2}[stage]], "the change landed during that stage"
    assert len(_puts(cloud)) == changed_at[0], "nothing is sent after it"


def test_an_owed_original_is_not_reserved_during_a_privacy_narrowing(two_desktops, tmp_path, monkeypatch):
    cloud = ChildCloud()
    obs_id = _observation()
    _execute("UPDATE observations SET sharing_scope = 'public' WHERE id = ?", (obs_id,))
    image_id = _image(obs_id, tmp_path)
    assert _push(cloud.client())["errors"] == []
    source = _row("images", image_id)["filepath"]
    monkeypatch.setattr(image_push, "resolve_full_original_upload_source",
                        lambda _img: {"source_path": source, "source_kind": "filepath"})
    _narrow(obs_id, image_id)
    state.note_cloud_row(obs_id, cloud.rows("observations")[0])     # what a push read
    cloud.media_requests.clear()

    with pytest.raises(image_push.ChildOpHeld):
        image_push.push_photo_bytes(cloud.client(), _row("observations", obs_id),
                                    str(_row("observations", obs_id)["cloud_id"]), _row("images", image_id),
                                    cloud.rows("observation_images")[0], image_push.OWED_ORIGINAL)

    assert _puts(cloud) == []
    assert not cloud.rows("observation_images")[0].get("original_storage_path"), "no key is bound either"


# ── Finding 4: unwanted bytes of an unfinished promotion are removed ─────────


def _failed_thumbnail(tmp_path, monkeypatch):
    """An anchor promoted, its full object stored, its thumbnail timed out."""
    cloud, obs_id, image_id, measurement_id, anchor = _anchor_only(tmp_path)
    cloud_sync.set_image_cloud_selected(image_id, True)
    real_media = cloud.media

    def media(method, url, **kwargs):
        if method.upper() == "PUT" and "thumb_" in url:
            raise requests.Timeout("the thumbnail timed out")
        return real_media(method, url, **kwargs)

    monkeypatch.setattr(cloud, "media", media)
    _try_push(cloud)
    monkeypatch.setattr(cloud, "media", real_media)
    [row] = cloud.rows("observation_images")
    assert row["storage_path"] and cloud.photo_objects() == {row["storage_path"]}, "the full object is stored"
    return cloud, obs_id, image_id, measurement_id, anchor


@pytest.mark.parametrize("media_push", [True, False])
def test_unchecking_an_anchor_whose_thumbnail_failed_removes_its_bytes(
        two_desktops, tmp_path, monkeypatch, media_push):
    cloud, obs_id, image_id, measurement_id, anchor = _failed_thumbnail(tmp_path, monkeypatch)

    cloud_sync.set_image_cloud_selected(image_id, False)
    assert _push(cloud.client(), images=media_push)["errors"] == []

    [row] = cloud.rows("observation_images")
    assert cloud.photo_objects() == set(), "no byte of the photo stays in the cloud"
    assert (row["id"], row["storage_path"], row.get("deleted_at")) == (anchor["id"], None, None), \
        "the row its measurements need stays, without a file"
    assert _row("spore_measurements", measurement_id)["cloud_id"]
    assert image_id in cloud_sync._cloud_metadata_only_image_ids(obs_id)
    assert not cloud_sync._load_pending_image_promotion_key(obs_id, image_id)

    cloud.media_requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert cloud.media_requests == [], "nothing more to remove or send"


def test_a_failed_removal_of_unwanted_bytes_is_tried_again(two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id, _m, _anchor = _failed_thumbnail(tmp_path, monkeypatch)
    cloud_sync.set_image_cloud_selected(image_id, False)
    real_media = cloud.media

    def media(method, url, **kwargs):
        if method.upper() == "DELETE":
            raise requests.ConnectionError("offline")
        return real_media(method, url, **kwargs)

    monkeypatch.setattr(cloud, "media", media)
    _try_push(cloud)
    monkeypatch.setattr(cloud, "media", real_media)
    [row] = cloud.rows("observation_images")
    assert row["storage_path"], "the row keeps naming the object that is still stored"
    assert _row("observations", obs_id)["sync_status"] != "synced"

    assert _push(cloud.client())["errors"] == []
    assert cloud.photo_objects() == set()
    assert cloud.rows("observation_images")[0]["storage_path"] is None


# ── Finding 5: a linked anchor is validated, never linked again ──────────────


def test_a_linked_anchor_moved_after_the_read_is_not_linked_back(two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id, _m, anchor = _anchor_only(tmp_path)
    target_id = _observation()
    real_payload = anchors._metadata_only_microscope_image_payload

    def move_then_payload(client, obs_cloud_id, row):
        if _row("images", image_id)["observation_id"] == obs_id:
            assert ImageDB.move_images_to_observation([image_id], obs_id, target_id) == 1
        return real_payload(client, obs_cloud_id, row)

    monkeypatch.setattr(anchors, "_metadata_only_microscope_image_payload", move_then_payload)
    anchors._ensure_metadata_only_microscope_image_for_public_spores(
        cloud.client(), obs_id, str(anchor["observation_id"]), _row("images", image_id),
        remote_images=cloud.rows("observation_images"))

    moved = _row("images", image_id)
    assert (moved["observation_id"], moved["cloud_id"]) == (target_id, None), "the old row is never linked again"
    assert _value("SELECT 1 FROM image_tombstones WHERE deleted_cloud_id = ? AND delete_synced_at IS NULL",
                  (str(anchor["id"]),)), "the removal of the old row stays queued"


# ── Finding 8: a bound original key is not an uploaded original ──────────────


def test_an_original_interrupted_after_its_key_was_bound_is_sent_by_the_next_sync(
        two_desktops, tmp_path, monkeypatch):
    cloud = ChildCloud()
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path)
    monkeypatch.setattr(cloud_sync, "is_full_resolution_original_sync_enabled", lambda: True)
    monkeypatch.setattr(image_push, "resolve_full_original_upload_source",
                        lambda img: {"source_path": img["filepath"], "source_kind": "filepath"})
    real_media = cloud.media

    def media(method, url, **kwargs):
        if method.upper() == "PUT" and "/originals/" in url:
            raise _Killed()
        return real_media(method, url, **kwargs)

    monkeypatch.setattr(cloud, "media", media)
    with pytest.raises(_Killed):
        _push(cloud.client())
    monkeypatch.setattr(cloud, "media", real_media)
    [row] = cloud.rows("observation_images")
    key = row["original_storage_path"]
    assert key and key not in cloud.objects, "the key is bound, its object missing"

    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []

    assert key in cloud.objects, "the missing original is sent, to the key the row names"
    assert not [w for w in cloud.writes("observation_images", "PATCH") if "original_storage_path" in w["payload"]]
    cloud.media_requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert cloud.media_requests == [], "confirmed: never sent again"


# ── Items 9 and 13: blockers the triage found ────────────────────────────────


def test_a_downloaded_file_of_a_waiting_photo_is_never_uploaded_as_a_replacement(two_desktops, tmp_path, monkeypatch):
    """Item 9: the photo waits for a held measurement, so its outcome is not
    acknowledged; the installed file's receipt was committed with the switch."""
    cloud, obs_id, image_id, measurement_id, obs_cloud_id = _linked_full(tmp_path)
    old_path = Path(_row("images", image_id)["filepath"])
    served = tmp_path / "served_object"
    shutil.copyfile(old_path, served)
    with open(served, "ab") as handle:
        handle.write(b"the cloud's own encoding")
    old_path.unlink()
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "download_image_file",
                        lambda self, key, target: shutil.copyfile(served, target))
    record_child_review(obs_id, [state.measurement_unit(_row("spore_measurements", measurement_id)["cloud_id"])],
                        reasons=["test"])

    ctx = reconcile_children(cloud.client(), obs_id, obs_cloud_id)

    assert ctx.media_outcomes[image_id] == "wait"
    assert Path(_row("images", image_id)["filepath"]).exists()
    owed, _generation = image_push.bytes_owed(cloud.client(), obs_id, _row("images", image_id),
                                              cloud.rows("observation_images")[0], pending_unlinked=set())
    assert owed is None


def test_a_photo_pulled_before_its_object_is_stored_is_downloaded_by_a_later_pull(two_desktops, tmp_path, monkeypatch):
    """Item 13: the phone created the row and is still uploading its object;
    storing it changes no row, so only the desktop's own retry finds it."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    served = Path(_row("images", image_id)["filepath"])
    row = cloud.insert_legacy_row("observation_images", observation_id=int(obs_cloud_id), image_type="field",
                                  storage_path=f"{USER_ID}/{obs_cloud_id}/phone.webp", sort_order=5, deleted_at=None)
    stored = []

    def download(self, key, target):
        if not stored:
            raise cloud_sync.CloudSyncError("Cloud image file is missing from storage")
        return shutil.copyfile(served, target)

    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "download_image_file", download)
    cloud_sync.pull_all(cloud.client(), materialize_remote_images=True)
    assert _value("SELECT 1 FROM images WHERE cloud_id = ?", (str(row["id"]),)) is None

    stored.append(True)
    cloud_sync.pull_all(cloud.client(), materialize_remote_images=True, full_pull=False)
    assert _value("SELECT observation_id FROM images WHERE cloud_id = ?", (str(row["id"]),)) == obs_id


def test_a_note_edit_does_not_end_the_retry_of_a_missing_object(two_desktops, tmp_path, monkeypatch):
    """Review of this stage, 9: the push settled the edited row and stamped
    the synced time the pull had cleared for its retry."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    served = Path(_row("images", image_id)["filepath"])
    row = cloud.insert_legacy_row("observation_images", observation_id=int(obs_cloud_id), image_type="field",
                                  storage_path=f"{USER_ID}/{obs_cloud_id}/phone.webp", sort_order=5, deleted_at=None)
    # The Worker's own 404 (7): recognized by its status, whatever its text.
    cloud_sync.pull_all(cloud.client(), materialize_remote_images=True)
    assert not _row("observations", obs_id)["synced_at"]

    ObservationDB.update_observation(obs_id, notes="edited meanwhile")
    assert _push(cloud.client())["errors"] == []

    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "download_image_file",
                        lambda self, key, target: shutil.copyfile(served, target))
    cloud_sync.pull_all(cloud.client(), materialize_remote_images=True, full_pull=False)
    assert _value("SELECT observation_id FROM images WHERE cloud_id = ?", (str(row["id"]),)) == obs_id


# ── The Codex review of this stage ───────────────────────────────────────────


def _original_interrupted(tmp_path, monkeypatch, *, stored: bool):
    """An already synced photo whose original's PUT is interrupted, before or
    after the object was stored."""
    cloud = ChildCloud()
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path)
    assert _push(cloud.client())["errors"] == []
    monkeypatch.setattr(cloud_sync, "is_full_resolution_original_sync_enabled", lambda: True)
    monkeypatch.setattr(image_push, "resolve_full_original_upload_source",
                        lambda img: {"source_path": img["filepath"], "source_kind": "filepath"})
    for row in cloud.tables["observation_images"]:
        row.setdefault("original_storage_path", None)       # (the server returns every column)
    ObservationDB.update_observation(obs_id, notes="edited")
    real_media = cloud.media

    def media(method, url, **kwargs):
        if method.upper() == "PUT" and "/originals/" in url:
            if stored:
                real_media(method, url, **kwargs)
            raise _Killed()
        return real_media(method, url, **kwargs)

    monkeypatch.setattr(cloud, "media", media)
    with pytest.raises(_Killed):
        _push(cloud.client())

    def probing(method, url, **kwargs):
        if method.upper() == "GET" and any(url.endswith(key) for key in cloud.objects):
            return _FakeResponse(206, {})
        return real_media(method, url, **kwargs)

    monkeypatch.setattr(cloud, "media", probing)
    return cloud, obs_id, image_id, cloud.rows("observation_images")[0]["original_storage_path"]


def test_an_interrupted_original_of_a_settled_observation_is_visited_again(two_desktops, tmp_path, monkeypatch):
    """Finding 4: no edit follows; the observation is selected by itself."""
    cloud, _obs_id, _image_id, key = _original_interrupted(tmp_path, monkeypatch, stored=False)
    assert key and key not in cloud.objects
    assert _push(cloud.client())["errors"] == []
    assert key in cloud.objects


def test_a_stored_original_is_never_sent_over(two_desktops, tmp_path, monkeypatch):
    """Finding 1: the original landed, only its confirmation was lost; the
    file here may be a lesser copy by now."""
    cloud, obs_id, image_id, key = _original_interrupted(tmp_path, monkeypatch, stored=True)
    assert key in cloud.objects
    cloud.media_requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert key not in _puts(cloud), "the stored original is kept"
    assert not cloud_sync._pending_original_key(obs_id, image_id), "and confirmed"


def test_publishing_waits_for_the_removal_of_an_unchecked_photos_bytes(two_desktops, tmp_path, monkeypatch):
    """Finding 3."""
    from utils.cloud_sync_impl.disclosure import widening_hold

    cloud, obs_id, image_id, _m, _anchor = _failed_thumbnail(tmp_path, monkeypatch)

    def hold():
        conn = get_connection()
        state.note_children_read(obs_id, True)      # (a push read them first)
        try:
            return widening_hold(conn.cursor(), obs_id)
        finally:
            conn.close()

    assert hold() is None, "a wanted photo's unfinished upload holds nothing"
    cloud_sync.set_image_cloud_selected(image_id, False)
    assert "unchecked photo" in hold()
    assert _push(cloud.client(), images=False)["errors"] == []
    assert hold() is None


def test_the_removal_sender_never_cancels_the_removal_a_move_queued(two_desktops, tmp_path, monkeypatch):
    """Finding 5: the photo moves while the sender decides that its anchor
    row is needed."""
    from utils.cloud_sync_impl import image_policy
    from utils.cloud_sync_impl.reconcile_child import push_observation_photo_removals

    cloud, obs_id, image_id, _m, anchor = _anchor_only(tmp_path)
    target_id = _observation()
    assert ImageDB.queue_image_tombstone_for_local_image(image_id)

    def moved_meanwhile(_image_id):
        ImageDB.move_images_to_observation([image_id], obs_id, target_id)
        return True

    monkeypatch.setattr(image_policy, "microscope_image_requires_public_spore_anchor", moved_meanwhile)
    push_observation_photo_removals(cloud.client(), obs_id, str(anchor["observation_id"]))
    assert _value("SELECT 1 FROM image_tombstones WHERE deleted_cloud_id = ?", (str(anchor["id"]),))


def test_the_byte_check_runs_after_the_file_was_hashed(two_desktops, tmp_path, monkeypatch):
    """Finding 6: the last step before the request is sent."""
    from utils.cloud_sync_impl import sync_writer

    cloud = ChildCloud()
    obs_id = _observation()
    image_id = _image(obs_id, tmp_path)
    real_digest = sync_writer.file_digest

    def digest(path):
        if "sporely_cloud_upload_" in str(path):
            _uncheck(obs_id, image_id)
        return real_digest(path)

    monkeypatch.setattr(sync_writer, "file_digest", digest)
    _try_push(cloud)
    assert _puts(cloud) == []
