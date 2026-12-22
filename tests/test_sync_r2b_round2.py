"""R2b part 2, challenge round 2 findings 2, 3, 4, 5 and 8 (redesign §11.8).

The cloud is the shared PostgREST and media Worker double of
``test_sync_key_child_identity`` below the real client: these tests prove
the client flow, not live server behaviour.
"""

from __future__ import annotations


import pytest
import requests

from database import observation_sync_state as state
from database.models import ImageDB
from database.schema import get_connection
from tests.test_sync_key_child_identity import (
    ChildCloud,
    _create_full,
    _image,
    _Killed,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from utils import cloud_sync
from utils.cloud_sync_impl import anchors, image_push
from utils.cloud_sync_impl.child_reconcile import CHILD_SEND_ALL, begin_child_pass, reconcile_child_photos
from utils.cloud_sync_impl.sync_commit import record_child_review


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
