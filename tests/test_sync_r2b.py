"""R2b part 1: each photo's media is acknowledged from its own outcome, and
the pull's observation-wide passes over order and EXIF are gone (redesign
§11.4 R2b, §11.8).

The cloud is the shared PostgREST double of ``test_sync_key_child_identity``
(option B). A mock transport: these tests prove the client flow, not live
server behaviour.
"""

from __future__ import annotations

from database.models import ImageDB
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    _image,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r2a_part2 import _linked_full
from tests.test_sync_r2c_records import _entries, _sql
from utils.cloud_sync_impl import media_signature
from utils.cloud_sync_impl.child_reconcile import reconcile_children


def _revision(obs_id: int) -> int:
    conn = get_connection()
    try:
        return int(conn.execute("SELECT sync_edit_seq FROM observations WHERE id = ?", (obs_id,)).fetchone()[0] or 0)
    finally:
        conn.close()


def test_a_pull_acknowledges_the_cloud_values_it_applied(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    cloud_image_id = int(_row("images", image_id)["cloud_id"])
    cloud.edit_elsewhere("observation_images", cloud_image_id, notes="web edit")

    _pull(cloud.client())

    assert _row("images", image_id)["notes"] == "web edit"
    assert _entries(obs_id)[image_id]["image"]["notes"] == "web edit"


def test_a_pull_never_acknowledges_a_local_file_change(two_desktops, tmp_path):
    """A pull acknowledges the metadata it decided, with the file the photo
    was last acknowledged with: a file replaced here waits for its upload."""
    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    acknowledged_file = _entries(obs_id)[image_id]["image"]["filepath"]
    with open(_row("images", image_id)["filepath"], "ab") as handle:
        handle.write(b"edited here")
    cloud.edit_elsewhere("observation_images", int(_row("images", image_id)["cloud_id"]), notes="web edit")

    _pull(cloud.client())

    entry = _entries(obs_id)[image_id]["image"]
    assert entry["notes"] == "web edit"
    assert entry["filepath"] == acknowledged_file, "the replaced file is still a change"


def test_a_local_edit_made_during_the_sync_is_never_acknowledged(two_desktops, tmp_path):
    """The metadata acknowledged is the photo's as it is at the end only while
    no local edit was made since the pass read the observation's revision."""
    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    before = media_signature._local_cloud_media_signature(obs_id)
    revision = _revision(obs_id)
    ImageDB.update_image(image_id, notes="typed during the sync")
    assert _revision(obs_id) != revision

    media_signature.acknowledge_photo_media(obs_id, {image_id: media_signature.PHOTO_METADATA}, before=before,
                                            edit_seq=revision)

    assert _entries(obs_id)[image_id]["image"]["notes"] != "typed during the sync"


def test_a_pull_leaves_a_photo_with_an_unsent_measurement_unacknowledged(two_desktops, tmp_path):
    cloud, obs_id, image_id, measurement_id, obs_cloud_id = _linked_full(tmp_path)
    previous = _entries(obs_id)[image_id]
    _sql("UPDATE spore_measurements SET length_um = length_um + 1 WHERE id = ?", measurement_id)
    cloud.edit_elsewhere("observation_images", int(_row("images", image_id)["cloud_id"]), notes="web edit")

    ctx = reconcile_children(cloud.client(), obs_id, obs_cloud_id, materialize=False)

    assert ctx.media_outcomes.get(image_id) == media_signature.PHOTO_WAIT
    assert _entries(obs_id)[image_id] == previous


def test_nothing_is_acknowledged_for_another_link(two_desktops, tmp_path):
    """R2b challenge round 1 item 10: an unlink or account reset during the
    sync leaves no acknowledgement of the old link's work."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    before = media_signature._local_cloud_media_signature(obs_id)
    _sql("DELETE FROM sync_photo_media_signatures WHERE observation_id = ?", obs_id)
    _sql("UPDATE observations SET sync_link_generation = sync_link_generation + 1 WHERE id = ?", obs_id)

    stored = media_signature.acknowledge_photo_media(
        obs_id, {image_id: media_signature.PHOTO_SENT}, before=before, link=(obs_cloud_id, 0))

    assert stored == 0 and image_id not in _entries(obs_id)


def test_a_selected_linked_microscope_photo_has_bytes_to_send(two_desktops, tmp_path):
    """R2b challenge round 1 item 6: a linked microscope photo is not a
    file-less anchor by its type alone."""
    from utils.cloud_sync_impl import child_reconcile

    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    micro = _image(obs_id, tmp_path, image_type="microscope", name="micro.jpg")
    _sql("UPDATE images SET cloud_id = 'c-micro' WHERE id = ?", micro)
    ctx = child_reconcile.ChildPass(observation_id=obs_id, obs_cloud_id=obs_cloud_id, photos={}, measurements={})
    row = ImageDB.get_image(micro)

    from utils.cloud_sync_impl.image_policy import cloud_image_bytes_desired

    assert child_reconcile._no_bytes_to_send(ctx, row) == (not cloud_image_bytes_desired(obs_id, micro, row))
