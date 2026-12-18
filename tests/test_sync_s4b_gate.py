"""S4b: child conflicts no longer block the observation's save. A photo or
measurement changed on both sides is a review of that row; the observation's
own fields and every other child row still go (the writer holds the
reviewed row under its own review lock).

The cloud is the in-memory PostgREST double with the D6 version half.
"""

from __future__ import annotations

from database.models import ImageDB
from tests.test_cloud_sync_interleavings import _desktop_edit
from tests.test_sync_key_child_identity import (
    _image,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_s4_child_ops import VersionedCloud, _reviews


def test_a_photo_conflict_no_longer_holds_the_save_or_the_other_photos(two_desktops, tmp_path):
    cloud = VersionedCloud()
    obs_id = _observation(notes="first")
    first = _image(obs_id, tmp_path, image_type="field", name="a.jpg")
    second = _image(obs_id, tmp_path, image_type="field", name="b.jpg")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = _row("observations", obs_id)["cloud_id"]
    first_cloud_id = int(_row("images", first)["cloud_id"])
    second_cloud_id = int(_row("images", second)["cloud_id"])
    cloud.edit_elsewhere("observation_images", first_cloud_id, notes="web note")
    ImageDB.update_image(first, notes="desktop note")
    ImageDB.update_image(second, notes="second note")
    _desktop_edit(obs_id, notes="observation note")

    _push(cloud.client())

    assert f"photo:{first_cloud_id}" in _reviews(obs_id)
    cloud_photos = {row["id"]: row for row in cloud.rows("observation_images")}
    assert cloud_photos[first_cloud_id]["notes"] == "web note", "the reviewed photo is not written"
    assert cloud_photos[second_cloud_id]["notes"] == "second note", "the other photo goes"
    [cloud_obs] = [r for r in cloud.rows("observations") if str(r["id"]) == str(obs_cloud_id)]
    assert cloud_obs["notes"] == "observation note", "the observation's own save goes"
