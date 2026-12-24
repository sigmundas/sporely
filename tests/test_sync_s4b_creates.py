"""S4b: every child create (a photo or a measurement INSERT) is an operation
record, authorized under the review lock and the privacy hold before it is
sent once; a lost answer is settled by the row's ``sync_key``, and a lookup
that finds nothing is uncertain: held, reported and sent again only by the
user's "Upload again" (redesign §2 "uncertain outcome").

The cloud is the in-memory PostgREST double of ``test_sync_key_child_identity``.
A mock transport: these tests prove the client flow, not live server behavior.
"""

from __future__ import annotations

import pytest
import requests

from database import observation_sync_state as state
from database.schema import get_connection
from tests.test_sync_key_child_identity import (
    ChildCloud,
    _create_for,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from utils import cloud_sync
from utils.cloud_sync_impl import sync_writer
from utils.cloud_sync_impl.sync_writer import ChildOp, WriteTicketError


class DroppingCloud(ChildCloud):
    """Drops the next INSERT of a table before the server reads it."""

    def __init__(self):
        super().__init__()
        self.drop_next_post: set[str] = set()

    def _post(self, table, payload, **kw):
        if table in self.drop_next_post:
            self.drop_next_post.discard(table)
            raise requests.ConnectionError("connection reset before the request was read")
        return super()._post(table, payload, **kw)


def _ops(obs_id):
    conn = get_connection()
    try:
        return state.observation_child_ops(conn.cursor(), obs_id)
    finally:
        conn.close()


def _observation_of(local_table, local_id):
    if local_table == "images":
        return _row("images", local_id)["observation_id"]
    return _row("images", _row("spore_measurements", local_id)["image_id"])["observation_id"]


TABLES = {"observation_images": "images", "spore_measurements": "spore_measurements"}


@pytest.mark.parametrize("table", list(TABLES))
def test_a_dropped_create_is_uncertain_held_and_never_resent_until_the_user_asks(two_desktops, tmp_path, table):
    cloud = DroppingCloud()
    local_table, local_id = _create_for(table, tmp_path)
    obs_id = _observation_of(local_table, local_id)
    cloud.drop_next_post.add(table)

    first = _push(cloud.client())
    assert cloud.rows(table) == []
    assert any("uncertain" in str(error) for error in first["errors"])
    [op] = _ops(obs_id)
    assert op["op"] == "create" and op["state"] == "uncertain"

    cloud.requests.clear()
    second = _push(cloud.client())
    assert cloud.writes(table, "POST") == [], "never sent again automatically"
    assert any("uncertain" in str(error) for error in second["errors"])
    assert obs_id in cloud_sync.create_uncertain_observation_ids()

    assert cloud_sync.recreate_uncertain_creates([obs_id]) == [obs_id]
    assert _ops(obs_id) == []
    cloud_sync.mark_observation_dirty(obs_id)
    assert _push(cloud.client())["errors"] == []
    [row] = cloud.rows(table)
    assert str(_row(local_table, local_id)["cloud_id"]) == str(row["id"])


@pytest.mark.parametrize("table", list(TABLES))
def test_an_uncertain_create_that_landed_after_all_is_linked_by_its_key(two_desktops, tmp_path, table):
    cloud = DroppingCloud()
    local_table, local_id = _create_for(table, tmp_path)
    obs_id = _observation_of(local_table, local_id)
    cloud.drop_next_post.add(table)
    _push(cloud.client())
    [op] = _ops(obs_id)
    # The INSERT reached the server after all (a delayed delivery).
    super(DroppingCloud, cloud)._post(table, dict(op["sent"]["fields"]))
    cloud_sync.mark_observation_dirty(obs_id)

    assert _push(cloud.client())["errors"] == []

    [row] = cloud.rows(table)
    assert str(_row(local_table, local_id)["cloud_id"]) == str(row["id"])
    assert _ops(obs_id) == []


def test_a_photo_create_waits_for_a_collective_review_of_the_photos(two_desktops, tmp_path):
    cloud = ChildCloud()
    local_table, local_id = _create_for("observation_images", tmp_path)
    obs_id = _observation_of(local_table, local_id)
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), obs_id, ["images"], reasons=["remote_removed_media"])
        conn.commit()
    finally:
        conn.close()
    cloud.requests.clear()

    _push(cloud.client())

    assert cloud.writes("observation_images", "POST") == []
    assert _ops(obs_id) == []


def test_a_create_ticket_carries_exactly_the_recorded_body_and_key():
    op = ChildOp(op_id=1, observation_id=1, kind="photo", unit_key="photo:local:4", op="create",
                 authority="automatic", link_generation=0, expected_row_version=None,
                 sent={"sync_key": "k", "user_id": "u", "notes": "x"}, before={}, sync_key="k")
    base = "https://example.test/rest/v1/observation_images"
    with pytest.raises(WriteTicketError):           # another body
        sync_writer.child_op_ticket(op, account="u", method="POST", url=base,
                                    json_body={"sync_key": "k", "user_id": "u", "notes": "y"})
    with pytest.raises(WriteTicketError):           # another account
        sync_writer.child_op_ticket(op, account="v", method="POST", url=base, json_body=dict(op.sent))
    with pytest.raises(WriteTicketError):           # a filter on an INSERT
        sync_writer.child_op_ticket(op, account="u", method="POST", url=base + "?id=eq.4", json_body=dict(op.sent))


def test_child_creates_are_no_longer_legacy_write_paths():
    assert "photo.create" not in sync_writer.LEGACY_PATHS
    assert "measurement.create" not in sync_writer.LEGACY_PATHS
