"""R2b part 2: a downloaded file is installed through a staged install that
returns the generation it installed (V2), and that generation, never the
file read afterwards, is the photo's acknowledgement (R2b round 1 item 5).

The cloud is the shared PostgREST double of ``test_sync_key_child_identity``
(option B). A mock transport: these tests prove the client flow, not live
server behaviour.
"""

from __future__ import annotations

import shutil
from pathlib import Path

from database import observation_sync_state as state
from database.schema import get_connection
from tests.test_sync_key_child_identity import (
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r2a_part2 import _linked_full
from tests.test_sync_r2c_records import _entries
from utils import cloud_sync
from utils.cloud_sync_impl import image_pull, image_push
from utils.cloud_sync_impl.child_reconcile import reconcile_children
from utils.cloud_sync_impl.sync_commit import record_child_review


def _installs() -> list[tuple]:
    conn = get_connection()
    try:
        return conn.execute("SELECT image_id, old_path, new_path FROM sync_pending_file_installs").fetchall()
    finally:
        conn.close()


def _missing_photo(tmp_path, monkeypatch):
    """A linked photo whose local file is gone; the storage double serves
    the bytes it was uploaded from."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    old_path = _row("images", image_id)["filepath"]
    served = tmp_path / "served_object"
    shutil.copyfile(old_path, served)
    Path(old_path).unlink()
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "download_image_file",
                        lambda self, key, target: shutil.copyfile(served, target))
    return cloud, obs_id, image_id, obs_cloud_id, old_path


def test_a_missing_file_is_installed_through_a_staged_install(two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id, obs_cloud_id, old_path = _missing_photo(tmp_path, monkeypatch)

    ctx = reconcile_children(cloud.client(), obs_id, obs_cloud_id)

    new_path = _row("images", image_id)["filepath"]
    assert Path(new_path).exists()
    assert ctx.media_outcomes[image_id] == "installed"
    assert _installs() == [], "the install record ends with its commit"
    installed = state.file_generation_now(new_path)
    acknowledged = _entries(obs_id)[image_id]["image"]["filepath"]
    assert acknowledged["sha256"] == installed["sha256"]


def test_an_install_the_photo_was_reviewed_for_meanwhile_is_refused_and_both_files_kept(
        two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id, obs_cloud_id, old_path = _missing_photo(tmp_path, monkeypatch)
    cloud_photo = str(_row("images", image_id)["cloud_id"])
    real_download = image_pull._download_cloud_photo

    def _download_then_review(*args, **kwargs):
        path = real_download(*args, **kwargs)
        record_child_review(obs_id, [state.photo_unit(cloud_photo)], reasons=["test"])
        return path

    monkeypatch.setattr(image_pull, "_download_cloud_photo", _download_then_review)

    ctx = reconcile_children(cloud.client(), obs_id, obs_cloud_id)

    assert _row("images", image_id)["filepath"] == old_path, "the row is never pointed at the download"
    assert not Path(old_path).exists(), "nothing is written at the row's own path"
    assert ctx.media_outcomes[image_id] == "wait"
    assert any("not installed" in message for message in ctx.held)
    assert _installs() == []
    kept = [p for p in Path(old_path).parent.iterdir() if p.stem.startswith(Path(old_path).stem)]
    assert kept, "the downloaded file is kept"


def test_an_install_is_dropped_when_a_file_appeared_at_the_old_path(two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id, obs_cloud_id, old_path = _missing_photo(tmp_path, monkeypatch)
    new_path = tmp_path / "staged.jpg"
    new_path.write_bytes(b"downloaded")
    conn = get_connection()
    try:
        install_id = state.stage_file_install(conn.cursor(), image_id=image_id, reason="materialize",
                                              old_path=old_path, new_path=str(new_path))
        conn.commit()
        Path(old_path).write_bytes(b"restored by the user")
        assert state.finish_file_install(conn.cursor(), install_id) is None
        conn.commit()
    finally:
        conn.close()
    assert _row("images", image_id)["filepath"] == old_path
    assert new_path.exists() and Path(old_path).exists(), "both files kept"


def test_startup_drops_an_interrupted_install_and_keeps_both_files(two_desktops, tmp_path, monkeypatch):
    """An interrupted install's record holds no binding or review to check
    the switch against: startup drops it (the next pull downloads again)."""
    cloud, obs_id, image_id, obs_cloud_id, old_path = _missing_photo(tmp_path, monkeypatch)
    new_path = tmp_path / "staged.jpg"
    new_path.write_bytes(b"downloaded")
    conn = get_connection()
    try:
        state.stage_file_install(conn.cursor(), image_id=image_id, reason="materialize", old_path=old_path,
                                 new_path=str(new_path))
        conn.commit()               # (the crash: the second commit never ran)
        assert state.drop_interrupted_file_installs(conn.cursor()) == 1
        conn.commit()
    finally:
        conn.close()
    assert _row("images", image_id)["filepath"] == old_path
    assert new_path.exists()
    assert _installs() == []


def test_a_file_restored_by_the_user_during_the_download_is_kept(two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id, obs_cloud_id, old_path = _missing_photo(tmp_path, monkeypatch)
    real_download = image_pull._download_cloud_photo

    def _download_while_restored(*args, **kwargs):
        path = real_download(*args, **kwargs)
        Path(old_path).write_bytes(b"restored by the user")
        return path

    monkeypatch.setattr(image_pull, "_download_cloud_photo", _download_while_restored)

    reconcile_children(cloud.client(), obs_id, obs_cloud_id)

    assert _row("images", image_id)["filepath"] == old_path
    assert Path(old_path).read_bytes() == b"restored by the user"
    assert _installs() == []


def test_an_installed_file_replaced_before_its_acknowledgement_is_still_owed(two_desktops, tmp_path, monkeypatch):
    """R2b round 1 item 5: the acknowledgement is the generation the install
    returned; a file edited after the install is a change the next media
    sync uploads."""
    cloud, obs_id, image_id, obs_cloud_id, _old = _missing_photo(tmp_path, monkeypatch)
    real_finish = image_pull._finish_downloaded_file

    def _finish_then_edit(observation_id, local_image_id, path):
        real_finish(observation_id, local_image_id, path)
        with open(path, "ab") as handle:
            handle.write(b"edited by an external editor")

    monkeypatch.setattr(image_pull, "_finish_downloaded_file", _finish_then_edit)

    reconcile_children(cloud.client(), obs_id, obs_cloud_id)

    new_path = _row("images", image_id)["filepath"]
    acknowledged = _entries(obs_id)[image_id]["image"]["filepath"]
    assert acknowledged["sha256"] != state.file_generation_now(new_path)["sha256"]
    img = dict(_row("images", image_id))
    remote = cloud.rows("observation_images")[0]
    owed, _generation = image_push.bytes_owed(cloud.client(), obs_id, img, remote, pending_unlinked=set())
    assert owed == image_push.OWED_REPLACE


def test_a_file_replaced_outside_the_app_on_a_clean_observation_is_uploaded_by_the_next_media_sync(
        two_desktops, tmp_path):
    """R2b round 1 item 8: the media sync's per-photo file check marks the
    observation; the photo's own byte decision then sends the new file."""
    from tests.test_cloud_sync_baseline_loop import _linked_field_image
    from tests.test_sync_key_child_identity import _push

    cloud, obs_id, image_id, _obs_cloud_id, _image_cloud_id = _linked_field_image(tmp_path)
    cloud.media_requests.clear()
    result = _push(cloud.client())
    assert result["errors"] == []
    assert not [r for r in cloud.media_requests if r[0] == "PUT"], "an unchanged photo sends nothing"
    assert _row("observations", obs_id)["sync_status"] == "synced"

    with open(_row("images", image_id)["filepath"], "ab") as handle:
        handle.write(b"replaced outside the app")
    cloud.media_requests.clear()
    assert _push(cloud.client())["errors"] == []

    puts = [key for method, key in cloud.media_requests if method == "PUT"]
    assert puts, "the replaced file is uploaded"
    acknowledged = _entries(obs_id)[image_id]["image"]["filepath"]
    assert acknowledged["sha256"] == state.file_generation_now(_row("images", image_id)["filepath"])["sha256"]

    cloud.media_requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert not [r for r in cloud.media_requests if r[0] == "PUT"], "acknowledged: no upload loop"


# ── Codex challenge round 1 (R2b part 2) ─────────────────────────────────────


def test_a_pending_sibling_never_makes_acknowledged_photos_owed_again(two_desktops, tmp_path):
    """Round 1 item 11: the pending-image scan marks the observation but
    keeps every acknowledged photo's file receipt."""
    from tests.test_cloud_sync_baseline_loop import _linked_field_image
    from tests.test_sync_key_child_identity import _image
    from utils.cloud_sync_impl.pending_images import _mark_cloud_observations_dirty_for_pending_local_images

    cloud, obs_id, image_id, _obs_cloud_id, _image_cloud_id = _linked_field_image(tmp_path)
    before = _entries(obs_id)[image_id]
    _image(obs_id, tmp_path, name="second.jpg")

    assert _mark_cloud_observations_dirty_for_pending_local_images(include_pending_local_media_uploads=True)

    assert _entries(obs_id)[image_id] == before


def test_a_photo_waiting_for_a_held_measurement_does_not_upload_its_bytes_again(two_desktops, tmp_path):
    """Round 1 item 12: the bytes that went are the photo's file receipt even
    while a held measurement keeps the photo waiting."""
    from tests.test_sync_key_child_identity import _push

    cloud, obs_id, image_id, measurement_id, _obs_cloud_id = _linked_full(tmp_path)
    measurement_cloud = str(_row("spore_measurements", measurement_id)["cloud_id"])
    record_child_review(obs_id, [state.measurement_unit(measurement_cloud)], reasons=["test"])
    with open(_row("images", image_id)["filepath"], "ab") as handle:
        handle.write(b"edited here")

    cloud.media_requests.clear()
    _push(cloud.client())
    assert [k for m, k in cloud.media_requests if m == "PUT"], "the changed bytes went"

    cloud.media_requests.clear()
    _push(cloud.client())
    assert not [k for m, k in cloud.media_requests if m == "PUT"], "never the same bytes again"


def test_an_original_upload_that_sends_nothing_is_a_failure(two_desktops, tmp_path, monkeypatch):
    """Round 1 item 5: an uploader that returns no key (its source vanished)
    is no original; its reserved key is released."""
    import pytest

    from utils.cloud_sync_impl.errors import CloudSyncError

    source = tmp_path / "original.jpg"
    source.write_bytes(b"original")
    monkeypatch.setattr(image_push, "resolve_full_original_upload_source",
                        lambda _img: {"source_path": str(source), "source_kind": "filepath"})
    monkeypatch.setattr(image_push, "require_photo_bytes_allowed", lambda *_a: None)
    patches, removed = [], []

    class _Client:
        user_id = "u1"

        def _build_original_storage_path(self, obs, img, path):
            return "u1/obs/originals/img/original.jpg"

        def set_image_original_storage_path(self, img, key):
            patches.append(("set", key))

        def upload_original_image_file(self, *_a, **_k):
            return None

        def _storage_remove(self, keys):
            removed.extend(keys)

        def _patch(self, path, body, **_k):
            patches.append(("clear", body))

    summary: dict = {}
    with pytest.raises(CloudSyncError):
        image_push._push_original(_Client(), {"id": 1}, "obs", {"id": 7}, {"id": "img"}, {}, [], summary)
    assert ("clear", {"original_storage_path": None}) in patches
    assert summary.get("uploaded") is None and summary.get("failed_uploads") == 1


# ── Codex challenge round 2 (R2b part 2): regressions of the round-1 fixes ───


def test_a_receipt_from_before_the_photo_had_a_cloud_row_never_vouches_for_its_object(two_desktops, tmp_path):
    """Round 2 item 1: an unchecked photo gets a file receipt (no bytes to
    send); checked, created and linked, then its upload fails: the next
    media sync still owes its bytes."""
    from tests.test_cloud_sync_baseline_loop import _linked_field_image
    from tests.test_sync_key_child_identity import _image, _push
    from utils import cloud_sync as cs

    cloud, obs_id, _first, _obs_cloud_id, _c = _linked_field_image(tmp_path)
    image_id = _image(obs_id, tmp_path, name="second.jpg")
    cs.set_image_cloud_selected(image_id, False)
    assert _push(cloud.client())["errors"] == []
    assert _row("images", image_id)["cloud_id"] is None
    assert image_id in _entries(obs_id), "a receipt without a cloud row"

    cs.set_image_cloud_selected(image_id, True)
    cloud.timeout_on_media_put = "before"
    try:
        _push(cloud.client())
    except cs.CloudSyncError:
        pass
    assert _row("images", image_id)["cloud_id"] is not None

    cloud.media_requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert [k for m, k in cloud.media_requests if m == "PUT"], "its bytes are still owed"
