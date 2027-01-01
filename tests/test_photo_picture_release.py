"""A measured microscope photo's picture leaves the cloud, its row stays:
unticked here (``photo_release.release_picture``) or removed on the web
(``photo_release.adopt_released_pictures``).

The cloud is the shared double of ``test_sync_key_child_identity``: these
tests prove the client flow, not live server behaviour.
"""

from __future__ import annotations

import pytest
import requests

from database.models import ImageDB, SettingsDB, list_pending_image_tombstones
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    _FakeResponse,
    _push,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r2a_part2 import _linked_full, _reviews
from utils import cloud_sync
from utils.cloud_sync_impl import photo_release
from utils.cloud_sync_impl.sync_state import _image_releases, _store_image_release


def _photo(cloud) -> dict:
    [row] = cloud.rows("observation_images")
    return row


def _state(image_id) -> str:
    return ImageDB.get_image_cloud_states([image_id])[image_id]["cloud_state"]


def _releases(cloud) -> list[dict]:
    return [r["payload"] for r in cloud.requests if r["path"] == "rpc/release_observation_image_bytes"]


def _removed_only_the_picture(cloud, obs_id, image_id) -> None:
    row = _photo(cloud)
    assert row["storage_path"] is None and row.get("deleted_at") is None
    assert cloud.photo_objects() == set(), "no object is left"
    [measurement] = cloud.rows("spore_measurements")
    assert measurement.get("image_key") is None
    assert list_pending_image_tombstones() == [] and _image_releases(obs_id) == {}
    assert _state(image_id) == "metadata_only"
    assert not cloud_sync.cloud_image_bytes_desired(obs_id, image_id)


def _untick(image_id) -> None:
    assert cloud_sync.set_image_cloud_selected(image_id, False)["action"] == "delete_queued"


def _request_can_no_longer_arrive(obs_id, image_id) -> None:
    release = _image_releases(obs_id)[image_id]
    _store_image_release(obs_id, image_id, {**release, "sent_at": "2026-01-01T00:00:00+00:00"})


def _objects_stay(method, _key):
    return _FakeResponse(500, {"error": "x"}) if method == "DELETE" else None


def test_unticking_a_measured_photo_removes_only_its_picture(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    key = _photo(cloud)["storage_path"]
    assert key and cloud.photo_objects()
    mosaics = len(cloud.derived["spore_measurement_mosaic_tiles"])
    _untick(image_id)

    assert _push(cloud.client(), images=False)["errors"] == []

    _removed_only_the_picture(cloud, obs_id, image_id)
    [release] = _releases(cloud)
    assert release["p_expected_storage_path"] == key and release["p_metadata_purpose"] == "public_microscopy"
    assert len(cloud.derived["spore_measurement_mosaic_tiles"]) == mosaics

    # Settled: nothing more is sent, by any sync.
    puts = len([r for r in cloud.media_requests if r[0] == "PUT"])
    for _ in range(2):
        _pull(cloud.client(), full=True)
        assert _push(cloud.client())["errors"] == []
    _removed_only_the_picture(cloud, obs_id, image_id)
    assert len(_releases(cloud)) == 1 and _reviews(obs_id) == {}
    assert len([r for r in cloud.media_requests if r[0] == "PUT" and "/spore_mosaic" not in r[1]]) <= puts


def test_a_lost_answer_is_finished_by_the_next_sync(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    cloud.lose_release_answer = True
    assert _push(cloud.client())["errors"]
    assert cloud.photo_objects() and _state(image_id) == "delete_pending"

    assert _push(cloud.client())["errors"] == []

    first, second = _releases(cloud)
    assert first == second, "the same attempt, asked for again"
    _removed_only_the_picture(cloud, obs_id, image_id)


def test_objects_that_could_not_be_deleted_are_deleted_by_the_next_sync(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    cloud.fail_media = lambda method, key: _FakeResponse(500, {"error": "x"}) if method == "DELETE" else None
    assert _push(cloud.client())["errors"]
    assert _photo(cloud)["storage_path"] is None and len(list_pending_image_tombstones()) == 1

    cloud.fail_media = None
    assert _push(cloud.client())["errors"] == []
    _removed_only_the_picture(cloud, obs_id, image_id)


def test_a_photo_ticked_again_after_its_picture_went_is_uploaded_to_a_new_key(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    old = _photo(cloud)["storage_path"]
    _untick(image_id)
    cloud.lose_release_answer = True
    assert _push(cloud.client())["errors"]
    assert cloud_sync.set_image_cloud_selected(image_id, True)["action"] == "delete_cancelled"

    assert _push(cloud.client())["errors"] == []

    new = _photo(cloud)["storage_path"]
    assert new and new != old and new in cloud.photo_objects()
    assert old not in cloud.objects, "the retired object is gone"
    assert _state(image_id) == "uploaded" and _image_releases(obs_id) == {}


def test_a_photo_ticked_again_before_its_picture_went_keeps_it(two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    before = _photo(cloud)
    _untick(image_id)
    with monkeypatch.context() as patch:
        patch.setattr(cloud, "_release_image_bytes", lambda payload: _FakeResponse(500, {"message": "x"}))
        try:
            _push(cloud.client())
        except cloud_sync.CloudSyncError:
            pass
    assert _image_releases(obs_id)
    cloud_sync.set_image_cloud_selected(image_id, True)

    assert _push(cloud.client())["errors"] == []

    assert _photo(cloud)["storage_path"] == before["storage_path"] in cloud.photo_objects()
    assert _image_releases(obs_id), "its request may still arrive"
    _request_can_no_longer_arrive(obs_id, image_id)
    assert _push(cloud.client(), images=False)["errors"] == []
    assert _photo(cloud)["storage_path"] == before["storage_path"] in cloud.photo_objects()
    assert _image_releases(obs_id) == {} and _state(image_id) == "uploaded"


def test_a_row_that_changed_meanwhile_is_released_by_the_next_sync(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    cloud.release_status = "row_changed"
    assert _push(cloud.client())["errors"]
    assert _image_releases(obs_id) == {} and len(list_pending_image_tombstones()) == 1

    cloud.release_status = None
    assert _push(cloud.client())["errors"] == []
    _removed_only_the_picture(cloud, obs_id, image_id)


def test_a_picture_the_server_will_not_release_stays_and_the_photo_is_ticked(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    cloud.release_status = "media_key_shared"
    [error] = _push(cloud.client())["errors"]
    assert "cannot be removed" in error

    assert cloud.photo_objects() and _state(image_id) == "uploaded"
    assert cloud_sync.cloud_image_bytes_desired(obs_id, image_id)
    assert _push(cloud.client())["errors"] == [], "said once"


def _delete_on_the_web(cloud) -> None:
    row = _photo(cloud)
    answer = cloud._release_image_bytes({
        "p_release_id": "web", "p_image_id": row["id"], "p_expected_storage_path": row["storage_path"],
        "p_expected_original": row.get("original_storage_path"), "p_metadata_purpose": "public_microscopy"})
    for key in answer.json()["delete_keys"]:
        cloud.objects.pop(key, None)


@pytest.mark.parametrize("first", ["pull", "push", "edit_and_push"])
def test_a_picture_deleted_on_the_web_is_never_uploaded_again(two_desktops, tmp_path, first):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _delete_on_the_web(cloud)
    if first == "pull":
        _pull(cloud.client(), full=True)
        assert _state(image_id) == "metadata_only"
    if first == "edit_and_push":
        ImageDB.update_image(image_id, notes="desktop note")
    if first != "pull":
        cloud_sync.mark_observation_media_dirty(obs_id)

    for _ in range(2):
        assert _push(cloud.client())["errors"] == []
        _pull(cloud.client(), full=True)

    _removed_only_the_picture(cloud, obs_id, image_id)
    assert ImageDB.get_image(image_id) and _reviews(obs_id) == {}
    if first == "edit_and_push":
        assert _photo(cloud)["notes"] == "desktop note"


def test_a_photo_ticked_after_a_web_deletion_is_uploaded_again(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _delete_on_the_web(cloud)
    _pull(cloud.client(), full=True)
    assert cloud_sync.set_image_cloud_selected(image_id, True)["action"] == "upload_queued"
    _pull(cloud.client(), full=True)

    assert _push(cloud.client())["errors"] == []

    assert _photo(cloud)["storage_path"] in cloud.photo_objects() and _state(image_id) == "uploaded"


def test_a_removal_that_arrives_after_the_photo_was_ticked_again_is_finished(two_desktops, tmp_path, monkeypatch):
    """The answer is lost before the server ran the request."""
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    old = _photo(cloud)["storage_path"]
    _untick(image_id)
    late = []

    def lost(payload):
        late.append(payload)
        raise requests.Timeout("read timed out")

    with monkeypatch.context() as patch:
        patch.setattr(cloud, "_release_image_bytes", lost)
        assert _push(cloud.client())["errors"]
    cloud_sync.set_image_cloud_selected(image_id, True)
    assert _push(cloud.client())["errors"] == []
    cloud._release_image_bytes(late[0])
    _pull(cloud.client(), full=True)

    assert _push(cloud.client())["errors"] == []

    new = _photo(cloud)["storage_path"]
    assert new != old and new in cloud.photo_objects() and old not in cloud.objects
    assert _state(image_id) == "uploaded" and _image_releases(obs_id) == {}


def test_a_photo_ticked_again_while_its_row_is_read_keeps_its_picture(two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    read = photo_release._read_row

    def ticked_meanwhile(*args):
        row = read(*args)
        cloud_sync.set_image_cloud_selected(image_id, True)
        return row

    monkeypatch.setattr(photo_release, "_read_row", ticked_meanwhile)
    _push(cloud.client())
    assert _releases(cloud) == [] and _image_releases(obs_id) == {}
    assert _photo(cloud)["storage_path"] in cloud.photo_objects() and _state(image_id) == "uploaded"


def test_an_unfinished_removal_never_answers_for_a_newer_picture(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    old = _photo(cloud)["storage_path"]
    _untick(image_id)
    cloud.fail_media = _objects_stay
    assert _push(cloud.client())["errors"]
    cloud_sync.set_image_cloud_selected(image_id, True)
    _push(cloud.client())
    newer = _photo(cloud)["storage_path"]
    if newer is None:           # (uploaded elsewhere meanwhile)
        newer = f"{old.rsplit('/', 1)[0]}/newer.webp"
        cloud.edit_elsewhere("observation_images", _photo(cloud)["id"], storage_path=newer)
        cloud.objects[newer] = cloud.objects[old]
    assert newer != old
    _untick(image_id)
    cloud.fail_media = None

    assert _push(cloud.client())["errors"] == []

    _removed_only_the_picture(cloud, obs_id, image_id)
    assert newer not in cloud.objects and old not in cloud.objects


def test_the_mosaic_stays_while_the_removal_of_its_photos_picture_is_unfinished(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    before = [dict(t) for t in cloud.derived["spore_measurement_mosaic_tiles"]]
    assert before
    _untick(image_id)
    cloud.lose_release_answer = True
    assert _push(cloud.client())["errors"]
    assert cloud.derived["spore_measurement_mosaic_tiles"] == before


def test_deleting_the_observation_deletes_the_objects_of_an_unfinished_removal(two_desktops, tmp_path):
    cloud, _obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    _untick(image_id)
    cloud.fail_media = _objects_stay
    assert _push(cloud.client())["errors"]
    assert _photo(cloud)["storage_path"] is None and cloud.photo_objects()
    cloud.fail_media = None

    cloud.client().delete_cloud_observation(obs_cloud_id)

    assert cloud.photo_objects() == set()


def test_an_original_uploaded_again_gets_a_new_key():
    """A removed original's key is retired for good."""
    client = cloud_sync.SporelyCloudClient("token", "user-1")
    first, second = (client._build_original_storage_path("7", "9", "a/spore photo.tif") for _ in range(2))
    assert first != second and first.startswith("user-1/7/originals/9/") and first.endswith("/spore_photo.tif")


def test_a_measurement_only_the_cloud_holds_keeps_its_row(two_desktops, tmp_path):
    cloud, obs_id, image_id, measurement_id, _obs = _linked_full(tmp_path)
    conn = get_connection()
    conn.execute("DELETE FROM spore_measurements WHERE id = ?", (measurement_id,))
    conn.commit()
    conn.close()
    _untick(image_id)

    cloud_sync.push_observation_photo_removals(cloud.client(), obs_id, _obs)

    assert _photo(cloud)["storage_path"] is None and _photo(cloud).get("deleted_at") is None
    assert len(cloud.rows("spore_measurements")) == 1 and cloud.photo_objects() == set()


def test_a_photo_deleted_after_its_picture_was_released_leaves_no_object(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    cloud.lose_release_answer = True
    assert _push(cloud.client())["errors"]
    cloud.edit_elsewhere("observation_images", _photo(cloud)["id"], deleted_at="2026-12-25T12:00:00+00:00")

    _push(cloud.client())

    assert cloud.photo_objects() == set() and _image_releases(obs_id) == {}


def test_a_sync_without_media_keeps_the_upload_of_a_photo_ticked_again(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    cloud.lose_release_answer = True
    assert _push(cloud.client())["errors"]
    cloud_sync.set_image_cloud_selected(image_id, True)

    assert _push(cloud.client(), images=False)["errors"] == []
    assert _photo(cloud)["storage_path"] is None and _image_releases(obs_id) == {}
    assert _push(cloud.client())["errors"] == []

    assert _photo(cloud)["storage_path"] in cloud.photo_objects() and _state(image_id) == "uploaded"


def test_a_photo_unticked_before_this_rule_loses_its_picture_when_ticked_and_unticked(two_desktops, tmp_path):
    """Desktop 1.1.0 kept the picture and dropped the queued removal."""
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    ImageDB.clear_image_tombstone_by_deleted_cloud_id(str(_photo(cloud)["id"]))
    assert _push(cloud.client())["errors"] == [] and cloud.photo_objects()

    cloud_sync.set_image_cloud_selected(image_id, True)
    _untick(image_id)
    assert _push(cloud.client())["errors"] == []

    _removed_only_the_picture(cloud, obs_id, image_id)


def test_the_marker_setting_of_an_older_build_is_not_a_release(two_desktops, tmp_path):
    """A real profile holds ``sporely_cloud_image_release_markers``."""
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    SettingsDB.set_setting("sporely_cloud_image_release_markers", "{}")
    _untick(image_id)
    assert _push(cloud.client())["errors"] == []
    _removed_only_the_picture(cloud, obs_id, image_id)


def test_a_measurement_repair_unticks_a_picture_deleted_on_the_web(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _delete_on_the_web(cloud)

    cloud_sync.push_observation_measurements(cloud.client(), obs_id)
    cloud_sync.mark_observation_media_dirty(obs_id)
    assert _push(cloud.client())["errors"] == []

    _removed_only_the_picture(cloud, obs_id, image_id)


def _ticked_again(tmp_path):
    """A measured photo without a picture in the cloud, ticked for upload."""
    cloud, obs_id, image_id, _m, _obs = _linked_full(tmp_path)
    _untick(image_id)
    assert _push(cloud.client())["errors"] == []
    cloud_sync.set_image_cloud_selected(image_id, True)
    return cloud, obs_id, image_id


def test_an_upload_that_was_interrupted_does_not_undo_a_later_web_deletion(two_desktops, tmp_path):
    cloud, obs_id, image_id = _ticked_again(tmp_path)
    cloud.kill_on_media_put = True
    with pytest.raises(BaseException):
        _push(cloud.client())
    assert _photo(cloud)["storage_path"], "the row names the picture already"
    _delete_on_the_web(cloud)

    for _ in range(2):
        assert _push(cloud.client())["errors"] == []

    _removed_only_the_picture(cloud, obs_id, image_id)


def test_a_web_deletion_after_an_interrupted_upload_leaves_nothing_that_holds_the_observation(
        two_desktops, tmp_path, monkeypatch):
    from utils.cloud_sync_impl import image_push
    from utils.cloud_sync_impl.disclosure import _unwanted_promotions

    cloud, obs_id, image_id = _ticked_again(tmp_path)

    def die(*_args):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(image_push, "_clear_pending_image_promotion_key", die)
        with pytest.raises(KeyboardInterrupt):
            _push(cloud.client())
    _delete_on_the_web(cloud)

    _pull(cloud.client(), full=True)

    _removed_only_the_picture(cloud, obs_id, image_id)
    connection = get_connection()
    assert _unwanted_promotions(connection.cursor(), obs_id) == []
    connection.close()


def test_an_upload_the_server_refused_stays_ticked_when_the_answer_of_its_cleanup_is_lost(
        two_desktops, tmp_path, monkeypatch):
    cloud, obs_id, image_id = _ticked_again(tmp_path)
    cloud.fail_media = lambda method, _key: _FakeResponse(400, {"error": "x"}) if method == "PUT" else None
    real = cloud_sync.SporelyCloudClient.release_image_storage_path_reservation

    def lost(self, *args):
        real(self, *args)
        raise requests.ConnectionError("answer lost")

    with monkeypatch.context() as patch:
        patch.setattr(cloud_sync.SporelyCloudClient, "release_image_storage_path_reservation", lost)
        _push(cloud.client())
    assert _photo(cloud)["storage_path"] is None
    cloud.fail_media = None

    _pull(cloud.client(), full=True)
    cloud_sync.mark_observation_media_dirty(obs_id)
    assert _push(cloud.client())["errors"] == []

    assert cloud_sync.cloud_image_bytes_desired(obs_id, image_id)
    assert _photo(cloud)["storage_path"] in cloud.photo_objects()


def test_a_picture_deleted_on_the_web_during_its_retried_upload_is_not_uploaded_again(two_desktops, tmp_path):
    cloud, obs_id, image_id = _ticked_again(tmp_path)

    def deleted_first(method, _key):
        if method == "PUT" and _photo(cloud)["storage_path"]:
            _delete_on_the_web(cloud)
        return _FakeResponse(409, {"error": "media_key_released"}) if method == "PUT" else None

    cloud.fail_media = deleted_first
    _push(cloud.client())
    cloud.fail_media = None

    cloud_sync.mark_observation_media_dirty(obs_id)
    for _ in range(2):
        assert _push(cloud.client())["errors"] == []

    _removed_only_the_picture(cloud, obs_id, image_id)
