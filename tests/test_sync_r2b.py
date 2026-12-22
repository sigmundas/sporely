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


def test_an_inserted_cloud_photo_takes_a_free_gallery_position(two_desktops, tmp_path):
    """The pull's order normalization is gone: a pulled photo keeps the
    cloud's position when it is free, else goes after the local photos;
    nothing already here is reordered."""
    from utils.cloud_sync_impl.image_pull import _free_sort_order

    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    second = _image(obs_id, tmp_path, image_type="field", name="second.jpg")
    _sql("UPDATE images SET sort_order = 0 WHERE id = ?", image_id)
    _sql("UPDATE images SET sort_order = 1 WHERE id = ?", second)

    assert _free_sort_order(obs_id, 0) == 2
    assert _free_sort_order(obs_id, None) == 2
    assert _free_sort_order(obs_id, 5) == 5
    assert _row("images", image_id)["sort_order"] == 0 and _row("images", second)["sort_order"] == 1
