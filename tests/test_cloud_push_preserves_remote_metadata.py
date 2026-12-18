"""Desktop edits of web-created rows must not rewrite unrelated cloud metadata.

Regression for Stage 8b run ``w2b-r2-2a-desktop-edit``: the desktop pulled a
web-created observation/image, the user edited the observation, and the
desktop push NULLed the image's upload metadata (``stored_bytes``,
``source_*``, ``stored_*``, ``upload_mode``), filled ``original_filename`` and
``captured_at`` the cloud never held, and turned NULL ``habitat_host_*`` into
``''``.

The image tests run the real ``SporelyCloudClient`` push code; only the HTTP
transport (``_get`` / ``_patch``) is replaced. The observation tests drive the
real sync with the ``save_observation`` double (D3).

Desktop sync redesign S4 (owner decision 2026-12-17): each linked photo gets
one decision (``reconcile_child``). A one-sided cloud edit is never
overwritten (it is applied locally); a photo changed on both sides, even in
different fields, is reviewed on its own row, never merged.
"""

from __future__ import annotations

from tests.test_cloud_sync_remote_only_adoption import env  # noqa: F401  (fixture)
from utils import cloud_sync


USER_ID = "user-123"
UPLOAD_META = ("upload_mode", "source_width", "source_height", "stored_width", "stored_height", "stored_bytes")


def _client(monkeypatch, remote_rows: dict[str, list[dict]] | None = None):
    client = cloud_sync.SporelyCloudClient("token", USER_ID)
    patches: list[tuple[str, dict]] = []

    def fake_get(path):
        for prefix, rows in (remote_rows or {}).items():
            if path.startswith(prefix):
                return [dict(r) for r in rows]
        return []  # column-support probes: column exists

    def fake_patch(path, payload, **_write_kw):
        patches.append((path, dict(payload)))
        for prefix, rows in (remote_rows or {}).items():
            if path.startswith(prefix) and rows:
                return [{**rows[0], **payload}]      # the updated row (representation)
        return None                                  # no representation: the row read

    monkeypatch.setattr(client, "_get", fake_get)
    monkeypatch.setattr(client, "_patch", fake_patch)
    return client, patches


def _web_remote_image() -> dict:
    # Shape of web-created image 357 at the time of the desktop push.
    return {
        "id": "357",
        "updated_at": "2026-10-16T00:00:00+00:00",   # what a photo write expects (S4)
        "observation_id": "366",
        "user_id": USER_ID,
        "deleted_at": None,
        "sort_order": 0,
        "image_type": "field",
        "objective_name": None,
        "captured_at": None,
        "measure_color": None,
        "crop_mode": None,
        "original_filename": None,
        "storage_path": f"{USER_ID}/366/0_abc.webp",
        "upload_mode": "full",
        "source_width": 540,
        "source_height": 960,
        "stored_width": 540,
        "stored_height": 960,
        "stored_bytes": 22946,
    }


def _pulled_local_image(**overrides) -> dict:
    # A local ImageDB row as pull + the edit dialog leave it: no upload-meta
    # columns exist locally; captured_at was injected from the observation
    # datetime; the dialog persisted UI defaults.
    row = {
        "id": 194,
        "observation_id": None,     # the observation linked to the pushed cloud id
        "cloud_id": "357",
        "sort_order": 0,
        "image_type": "field",
        "objective_name": "",
        "captured_at": "2026-10-13 14:30:00",
        "measure_color": "#000000",
        "crop_mode": "ai",
        "filepath": "/tmp/profile/images/img.webp",
        "source_role": "cloud_recovery_cache",
        "file_purpose": None,
    }
    row.update(overrides)
    return row


def test_metadata_patch_of_pulled_image_keeps_web_upload_metadata(monkeypatch):
    _record_injected(194, "2026-10-13 14:30:00")
    client, patches = _client(monkeypatch)
    remote = _web_remote_image()
    _store_baseline("366", [remote])

    cloud_id = client.push_image_metadata(
        _pulled_local_image(), "366", remote["storage_path"], remote_row=remote,
    )

    assert cloud_id == "357"
    image_patches = [(p, b) for p, b in patches if p.startswith("observation_images?")]
    assert len(image_patches) == 1
    path, body = image_patches[0]
    assert path.startswith("observation_images?id=eq.357")
    for key in UPLOAD_META:
        assert key not in body, key
    # Derived from the local recovery copy; the cloud never held them.
    assert "original_filename" not in body
    assert "captured_at" not in body
    # Blank text never replaces a cloud NULL: not an edit, not sent.
    assert "objective_name" not in body


def test_metadata_patch_still_sends_upload_metadata_the_uploader_supplied(monkeypatch):
    client, patches = _client(monkeypatch)
    remote = _web_remote_image()
    _store_baseline("366", [remote])
    img = _pulled_local_image(
        id=500,
        source_role=None,
        upload_mode="reduced",
        stored_bytes=1234,
        original_filename="IMG_1.jpg",
    )

    client.push_image_metadata(img, "366", remote["storage_path"], remote_row=remote)

    body = patches[0][1]
    assert body["upload_mode"] == "reduced"
    assert body["stored_bytes"] == 1234
    # Not supplied by the caller: left at the cloud value.
    assert "source_width" not in body
    # A desktop-owned (non-recovery) image keeps its file facts.
    assert body["original_filename"] == "IMG_1.jpg"
    assert body["captured_at"] is not None


def test_new_image_create_payload_unchanged_for_desktop_rows():
    from utils.cloud_sync_impl.image_payloads import _preserve_unedited_remote_image_values

    # No remote row: nothing to preserve, payload untouched.
    payload = {"objective_name": "", "captured_at": "x", "original_filename": "a.jpg"}
    _preserve_unedited_remote_image_values(payload, {"source_role": "cloud_recovery_cache"}, None)
    assert payload == {"objective_name": "", "captured_at": "x", "original_filename": "a.jpg"}


# D3: a linked observation's fields travel only in ``save_observation``. The
# two observation tests drive the real ``sync_all`` against the real schema
# with the shared in-memory cloud and its save double.


def _write_local_raw(local_id, **fields):
    from database import schema

    conn = schema.get_connection()
    try:
        sets = ", ".join(f"{column} = ?" for column in fields)
        conn.execute(f"UPDATE observations SET {sets} WHERE id = ?", (*fields.values(), local_id))
        conn.commit()
    finally:
        conn.close()


def _observation_saves(cloud) -> list[dict]:
    return [params for name, params in cloud.rpcs if name == "save_observation"]


def test_observation_patch_keeps_cloud_null_for_blank_local_text(env):
    from database import models
    from tests.test_cloud_sync_remote_only_adoption import _sync

    cloud, local_id, cloud_id = env
    blank_columns = ("habitat_host_genus", "habitat_host_species", "notes")
    cloud.edit_from_other_device(cloud_id, open_comment=None, **{column: None for column in blank_columns})
    assert _sync(cloud)["errors"] == []
    cloud.rpcs.clear()
    # The edit dialog persists blank text where the cloud holds NULL.
    models.ObservationDB.update_observation(local_id, open_comment="desktop edit")
    _write_local_raw(local_id, **{column: "" for column in blank_columns})

    assert _sync(cloud)["errors"] == []

    [save] = _observation_saves(cloud)
    assert save["p_changes"]["open_comment"] == "desktop edit"
    for column in blank_columns:
        assert save["p_changes"].get(column) is None, column
    row = cloud.rows[cloud_id]
    assert row["open_comment"] == "desktop edit"
    for column in blank_columns:
        assert row[column] is None, f"{column}: a blank local text is not an edit of a cloud NULL"


def test_observation_patch_still_clears_a_cloud_value_to_blank(env):
    # A real edit (cloud value -> blank) is still sent.
    from database import models
    from tests.test_cloud_sync_remote_only_adoption import _sync

    cloud, local_id, cloud_id = env
    cloud.edit_from_other_device(cloud_id, habitat_host_genus="Betula")
    assert _sync(cloud)["errors"] == []
    assert models.ObservationDB.get_observation(local_id)["habitat_host_genus"] == "Betula"
    cloud.rpcs.clear()
    models.ObservationDB.update_observation(local_id, notes="edit")
    _write_local_raw(local_id, habitat_host_genus="")

    assert _sync(cloud)["errors"] == []

    [save] = _observation_saves(cloud)
    assert save["p_changes"]["habitat_host_genus"] == ""
    assert cloud.rows[cloud_id]["habitat_host_genus"] == ""


def _content_bodies(patches):
    """Image PATCH bodies that carry a content field (``compare.PHOTO_FIELDS``)."""
    from utils.cloud_sync_impl.reconciliation import compare

    return [b for p, b in patches if p.startswith("observation_images?") and set(b) & set(compare.PHOTO_FIELDS)]


def test_metadata_only_drift_ignores_values_the_push_keeps_at_cloud(monkeypatch):
    """A pulled image whose only local differences are the pull-injected
    capture time and blank text is not a change: no content is sent."""
    _record_injected(194, "2026-10-13 14:30:00")
    local_image = _pulled_local_image(crop_mode=None, measure_color=None, synced_at="2026-10-16T00:00:00Z")
    remote_image = _web_remote_image()
    _store_baseline("366", [remote_image])
    client, patches = _client(monkeypatch)

    client.push_image_metadata(local_image, "366", "", remote_row=remote_image)

    assert _content_bodies(patches) == []


def test_metadata_only_drift_still_patches_a_real_local_edit(monkeypatch):
    local_image = _pulled_local_image(
        crop_mode=None, measure_color=None, notes="desktop note", synced_at="2026-10-16T00:00:00Z",
    )
    remote_image = _web_remote_image()
    _store_baseline("366", [remote_image])
    client, patches = _client(monkeypatch)

    client.push_image_metadata(local_image, "366", "", remote_row=remote_image)

    [body] = _content_bodies(patches)
    assert body["notes"] == "desktop note"


def _record_injected(local_image_id: int, value: str) -> None:
    from database.models import SettingsDB

    SettingsDB.set_setting(f"cloud_image_pull_injected_captured_at:{local_image_id}", value)


def test_user_set_capture_time_on_pulled_image_is_pushed(monkeypatch):
    _record_injected(194, "2026-10-13 14:30:00")
    client, patches = _client(monkeypatch)
    remote = _web_remote_image()
    _store_baseline("366", [remote])

    client.push_image_metadata(
        _pulled_local_image(captured_at="2026-10-13 09:15:00"), "366",
        remote["storage_path"], remote_row=remote,
    )

    body = [b for p, b in patches if p.startswith("observation_images?")][0]
    assert body["captured_at"] == cloud_sync._normalize_image_captured_at_for_cloud(
        "2026-10-13 09:15:00", local=True,
    )


def test_recorded_pull_injected_capture_time_is_not_pushed(monkeypatch):
    _record_injected(194, "2026-10-13 14:30:00")
    client, patches = _client(monkeypatch)
    remote = _web_remote_image()
    _store_baseline("366", [remote])

    client.push_image_metadata(
        _pulled_local_image(), "366", remote["storage_path"], remote_row=remote,
    )

    body = [b for p, b in patches if p.startswith("observation_images?")][0]
    assert "captured_at" not in body


def test_user_set_capture_time_is_drift(monkeypatch):
    _record_injected(194, "2026-10-13 14:30:00")
    local_image = _pulled_local_image(
        crop_mode=None, measure_color=None, captured_at="2026-10-13 09:15:00",
        synced_at="2026-10-16T00:00:00Z",
    )
    remote_image = _web_remote_image()
    _store_baseline("366", [remote_image])
    client, patches = _client(monkeypatch)

    client.push_image_metadata(local_image, "366", "", remote_row=remote_image)

    [body] = _content_bodies(patches)
    assert body["captured_at"] == cloud_sync._normalize_image_captured_at_for_cloud(
        "2026-10-13 09:15:00", local=True,
    )


def test_image_text_with_cloud_value_can_be_cleared(monkeypatch):
    client, patches = _client(monkeypatch)
    remote = dict(_web_remote_image(), notes="web note", objective_name="40x")
    _store_baseline("366", [remote])

    client.push_image_metadata(
        _pulled_local_image(notes="", objective_name=""), "366",
        remote["storage_path"], remote_row=remote,
    )

    body = [b for p, b in patches if p.startswith("observation_images?")][0]
    assert body["notes"] == ""
    assert body["objective_name"] == ""


def test_legacy_pulled_copy_without_record_falls_back_to_observation_datetime(monkeypatch):
    """Copies pulled before the record existed: the injected value is the
    observation datetime's wall-clock text, either as pulled (UTC offset
    dropped) or after the editor re-saved it as naive local time."""
    from datetime import datetime, timezone

    from utils.cloud_sync_impl import exif

    monkeypatch.setattr(exif.SettingsDB, "get_setting", staticmethod(lambda key, default=None: default))
    img = _pulled_local_image(id=9001, observation_id=201, captured_at="2026-10-13 14:30:00")

    monkeypatch.setattr(exif, "_load_obs_exif_fallback", lambda _oid, **_k: (None,) * 4 + ("2026-10-13T14:30:00+00:00",))
    assert exif._captured_at_is_pull_injected(img) is True

    naive_local = (
        datetime(2026, 10, 13, 14, 30, tzinfo=timezone.utc).astimezone().replace(tzinfo=None)
        .strftime("%Y-%m-%d %H:%M:%S")
    )
    monkeypatch.setattr(exif, "_load_obs_exif_fallback", lambda _oid, **_k: (None,) * 4 + (naive_local,))
    assert exif._captured_at_is_pull_injected(img) is True

    assert exif._captured_at_is_pull_injected(dict(img, captured_at="2026-10-13 09:15:00")) is False
    # Not a recovery copy: never treated as injected without a record.
    assert exif._captured_at_is_pull_injected(dict(img, source_role=None, file_purpose=None)) is False


# ---------------------------------------------------------------------------
# Cloud-only image edits are applied locally (reconcile_child) before the
# post-push baseline; a photo changed on both sides is reviewed.
# ---------------------------------------------------------------------------

import json  # noqa: E402

from database.schema import get_connection  # noqa: E402
from database import observation_sync_state as state  # noqa: E402
from tests.sync_state_helpers import linked_observation_for  # noqa: E402
from utils.cloud_sync_impl import baseline as baseline_mod  # noqa: E402
from utils.cloud_sync_impl import image_push  # noqa: E402
from utils.cloud_sync_impl import reconcile_child  # noqa: E402


def _insert_local_pulled_image(obs_id: int, image_id: int, cloud_image_id: str, notes, stain=None) -> None:
    conn = get_connection()
    try:
        conn.execute("DELETE FROM images WHERE id = ?", (image_id,))
        conn.execute("DELETE FROM observations WHERE id = ?", (obs_id,))
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, date) VALUES (?, ?, 'synced', '2026-10-13')",
            (obs_id, f"cloud-obs-{obs_id}"),
        )
        conn.execute(
            "INSERT INTO images (id, observation_id, cloud_id, filepath, image_type, sort_order, notes, stain, "
            "synced_at, source_role, file_purpose) VALUES (?, ?, ?, ?, 'field', 0, ?, ?, ?, "
            "'cloud_recovery_cache', 'cache')",
            (image_id, obs_id, cloud_image_id, f"/tmp/{image_id}.webp", notes, stain, "2026-10-16T00:00:00Z"),
        )
        conn.commit()
    finally:
        conn.close()


def _local_image(image_id: int) -> dict:
    conn = get_connection()
    try:
        row = conn.execute("SELECT notes, stain FROM images WHERE id = ?", (image_id,)).fetchone()
        status = conn.execute(
            "SELECT o.sync_status FROM observations o JOIN images i ON i.observation_id = o.id WHERE i.id = ?",
            (image_id,),
        ).fetchone()
    finally:
        conn.close()
    return {"notes": row[0], "stain": row[1], "obs_status": status[0]}


def _cloud_image(cloud_image_id: str, obs_cloud_id: str, **fields) -> dict:
    row = {
        "id": cloud_image_id, "observation_id": obs_cloud_id, "sort_order": 0, "image_type": "field",
        "notes": None, "stain": None, "captured_at": None,
        "storage_path": f"{USER_ID}/{obs_cloud_id}/{cloud_image_id}.webp",
        "updated_at": "2026-10-16T00:00:00+00:00",   # what a photo write expects (S4)
    }
    row.update(fields)
    return row


def _store_baseline(obs_cloud_id: str, images: list[dict]) -> None:
    linked_observation_for(obs_cloud_id)
    baseline_mod._store_cloud_observation_snapshot(
        obs_cloud_id, json.dumps({"schema_version": 2, "observation": {"id": obs_cloud_id}, "images": images, "measurements": []}),
    )


class _SnapshotClient:
    user_id = USER_ID

    def __init__(self, obs_cloud_id, images):
        self._obs = {"id": obs_cloud_id, "user_id": USER_ID}
        self._images = images

    def get_observation(self, _cid):
        return dict(self._obs)

    def pull_image_metadata(self, _cid, include_deleted_for_sync=False):
        return [dict(r) for r in self._images]

    def _observation_images_support_ai_crop(self):
        return False


def _run_post_push_baseline(obs_cloud_id, obs_local_id, remote_images):
    client = _SnapshotClient(obs_cloud_id, remote_images)
    baseline_mod._store_remote_snapshot(
        client, obs_cloud_id, remote_measurements=[],
        before_store_images=lambda rows: reconcile_child.reconcile_cloud_photos(
            client, obs_cloud_id, obs_local_id, rows,
        ),
    )
    return json.loads(baseline_mod._load_cloud_observation_snapshot(obs_cloud_id))


def _photo_reviews(obs_id: int) -> set[str]:
    conn = get_connection()
    try:
        return {u for u in state.review_ids(conn.cursor(), obs_id) if state.is_child_unit(u)}
    finally:
        conn.close()


def test_web_image_edit_reaches_local_row_and_baseline_without_dirtying():
    _insert_local_pulled_image(9101, 9201, "c-9201", notes="old note")
    _store_baseline("cloud-obs-9101", [_cloud_image("c-9201", "cloud-obs-9101", notes="old note")])

    snapshot = _run_post_push_baseline(
        "cloud-obs-9101", 9101, [_cloud_image("c-9201", "cloud-obs-9101", notes="web note")],
    )

    assert _local_image(9201) == {"notes": "web note", "stain": None, "obs_status": "synced"}
    assert snapshot["images"][0]["notes"] == "web note"


def test_concurrent_local_edit_of_same_field_is_not_adopted_and_conflicts(monkeypatch):
    _insert_local_pulled_image(9102, 9202, "c-9202", notes="desktop note")
    base = _cloud_image("c-9202", "cloud-obs-9102", notes="old note")
    _store_baseline("cloud-obs-9102", [base])

    _run_post_push_baseline("cloud-obs-9102", 9102, [_cloud_image("c-9202", "cloud-obs-9102", notes="web note")])
    assert _local_image(9202)["notes"] == "desktop note"
    assert _photo_reviews(9102) == {"photo:c-9202"}

    monkeypatch.setattr(cloud_sync, "_local_tombstoned_cloud_image_ids", lambda *_a, **_k: set())
    report = cloud_sync._analyze_observation_push_conflicts(
        local_obs={"id": 9102, "cloud_id": "cloud-obs-9102"},
        local_images=[dict(cloud_sync.ImageDB.get_images_for_observation(9102)[0])],
        local_measurements_by_cloud_id={},
        remote_obs={"id": "cloud-obs-9102"},
        remote_images=[_cloud_image("c-9202", "cloud-obs-9102", notes="web note")],
        remote_measurements=[],
        baseline_snapshot={"observation": {"id": "cloud-obs-9102"}, "images": [base], "measurements": []},
    )
    assert report.image_conflict_keys == ["cloud:c-9202"]


def test_local_edit_of_other_field_is_reviewed_not_merged(monkeypatch):
    # Owner decision 2026-12-17: a photo changed on both sides, even in
    # different fields, is a review of that photo. Nothing is sent or applied.
    _insert_local_pulled_image(9103, 9203, "c-9203", notes="old note", stain="Melzer")
    _store_baseline("cloud-obs-9103", [_cloud_image("c-9203", "cloud-obs-9103", notes="old note")])
    remote = _cloud_image("c-9203", "cloud-obs-9103", notes="web note")
    client, patches = _client(monkeypatch)
    monkeypatch.setattr(cloud_sync, "_stored_local_media_signature_image_stats", lambda _obs_id: {})
    monkeypatch.setattr(cloud_sync, "_local_image_source_bytes_unchanged", lambda *_args: True)

    skipped = cloud_sync._push_linked_photos_without_new_bytes(client, {"id": 9103}, "cloud-obs-9103", [remote])

    assert skipped == {9203}               # held: its bytes wait with it
    assert [b for p, b in patches if p.startswith("observation_images?id=eq.c-9203")] == []
    assert _photo_reviews(9103) == {"photo:c-9203"}
    _run_post_push_baseline("cloud-obs-9103", 9103, [remote])
    assert _local_image(9203)["notes"] == "old note"


def _reconcile_with_baseline(monkeypatch, local_image: dict, baseline_image: dict, remote_image: dict, obs_cloud_id: str):
    _store_baseline(obs_cloud_id, [baseline_image])
    client, patches = _client(monkeypatch)
    monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation", lambda _obs_id: [dict(local_image)])
    monkeypatch.setattr(cloud_sync, "_stored_local_media_signature_image_stats", lambda _obs_id: {})
    monkeypatch.setattr(cloud_sync, "_local_image_source_bytes_unchanged", lambda *_args: True)
    cloud_sync._push_linked_photos_without_new_bytes(
        client, {"id": linked_observation_for(obs_cloud_id)}, obs_cloud_id, [remote_image])
    return [b for p, b in patches if p.startswith("observation_images?")]


def test_blank_local_text_against_null_baseline_does_not_overwrite_web_edit(monkeypatch):
    local = _pulled_local_image(
        id=9301, observation_id=None, cloud_id="c-9301", captured_at=None, crop_mode=None,
        measure_color=None, notes="", stain="Melzer", synced_at="2026-10-16T00:00:00Z",
    )
    base = _cloud_image("c-9301", "o-9401", notes=None)
    remote = _cloud_image("c-9301", "o-9401", notes="web note")

    bodies = _reconcile_with_baseline(monkeypatch, local, base, remote, "o-9401")

    # The blank note is no edit; the stain is. With the web note that is a
    # change on both sides: reviewed, nothing sent.
    assert bodies == []
    assert _photo_reviews(linked_observation_for("o-9401")) == {"photo:c-9301"}


def test_injected_capture_time_against_null_baseline_does_not_overwrite_web_capture_time(monkeypatch):
    _record_injected(9302, "2026-10-13 14:30:00")
    local = _pulled_local_image(
        id=9302, observation_id=None, cloud_id="c-9302", crop_mode=None, measure_color=None,
        stain="Melzer", synced_at="2026-10-16T00:00:00Z",
    )
    base = _cloud_image("c-9302", "o-9402")
    remote = _cloud_image("c-9302", "o-9402", captured_at="2026-10-01T08:00:00+00:00")

    bodies = _reconcile_with_baseline(monkeypatch, local, base, remote, "o-9402")

    # The injected capture time is no edit; the web capture time is never
    # overwritten (the stain edit makes it a review).
    assert all("captured_at" not in body for body in bodies)


def test_cloud_held_capture_time_record_stops_legacy_fallback(monkeypatch):
    from utils.cloud_sync_impl import exif

    _record_injected(9303, exif._CLOUD_HELD_CAPTURED_AT)
    monkeypatch.setattr(exif, "_load_obs_exif_fallback", lambda _oid, **_k: (None,) * 4 + ("2026-10-13T14:30:00+00:00",))
    img = _pulled_local_image(id=9303, captured_at="2026-10-13 14:30:00")

    assert exif._captured_at_is_pull_injected(img) is False


# ---------------------------------------------------------------------------
# The choke point: push_image_metadata enforces the three-way check itself,
# whichever caller (Refresh, upload/replace, preparation, resolution) sent it.
# ---------------------------------------------------------------------------

import pytest  # noqa: E402

from utils.cloud_sync_impl.reconciliation.values import _normalize_image_captured_at_for_cloud  # noqa: E402


def _db_image(image_id: int) -> dict:
    conn = get_connection()
    try:
        conn.row_factory = __import__("sqlite3").Row
        row = conn.execute("SELECT * FROM images WHERE id = ?", (image_id,)).fetchone()
    finally:
        conn.close()
    return dict(row)


def _set_local(image_id: int, **fields) -> None:
    conn = get_connection()
    try:
        conn.execute(
            f"UPDATE images SET {', '.join(f'{k} = ?' for k in fields)} WHERE id = ?",
            [*fields.values(), image_id],
        )
        conn.commit()
    finally:
        conn.close()


def _image_bodies(patches, cloud_image_id):
    return [b for p, b in patches if p.startswith(f"observation_images?id=eq.{cloud_image_id}")]


def test_refresh_patch_without_remote_row_keeps_web_notes_and_cloud_null(monkeypatch):
    # Codex finding 1: Refresh (cloud_sync.py, sync_images=False) calls
    # push_image_metadata(img, cloud_id, storage_path) with no remote row.
    _insert_local_pulled_image(9501, 9601, "c-9601", notes="old note", stain="")
    base = _cloud_image("c-9601", "cloud-obs-9501", notes="old note")
    _store_baseline("cloud-obs-9501", [base])
    remote = dict(base, notes="web note")
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9601": [remote]})

    client.push_image_metadata(_db_image(9601), "cloud-obs-9501", "")

    for body in _image_bodies(patches, "c-9601"):
        assert "notes" not in body
        assert "stain" not in body  # blank local text never turns cloud NULL into ''


def test_replacing_bytes_keeps_web_notes(monkeypatch):
    # Codex finding 2: the prepared-image path PATCHes the new key with the
    # remote row.
    _insert_local_pulled_image(9502, 9602, "c-9602", notes="old note")
    base = _cloud_image("c-9602", "cloud-obs-9502", notes="old note")
    _store_baseline("cloud-obs-9502", [base])
    remote = dict(base, notes="web note")
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9602": [remote]})
    new_key = f"{USER_ID}/cloud-obs-9502/c-9602-v2.webp"

    client.push_image_metadata(_db_image(9602), "cloud-obs-9502", new_key, remote_row=remote)

    body = _image_bodies(patches, "c-9602")[0]
    assert body["storage_path"] == new_key
    assert "notes" not in body


def test_desktop_edit_is_still_sent_by_the_choke_point(monkeypatch):
    _insert_local_pulled_image(9503, 9603, "c-9603", notes="")
    base = _cloud_image("c-9603", "cloud-obs-9503", notes="old note")
    _store_baseline("cloud-obs-9503", [base])
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9603": [base]})

    client.push_image_metadata(_db_image(9603), "cloud-obs-9503", "")

    # A deliberate clear of a cloud value is sent.
    assert _image_bodies(patches, "c-9603")[0]["notes"] == ""


def test_web_capture_time_survives_two_pushes(monkeypatch):
    # Codex finding 3: web sets captured_at over a NULL baseline; the local
    # value is the pull-injected one.
    _insert_local_pulled_image(9504, 9604, "c-9604", notes=None)
    _set_local(9604, captured_at="2026-10-13 14:30:00")
    _record_injected(9604, "2026-10-13 14:30:00")
    base = _cloud_image("c-9604", "cloud-obs-9504")
    _store_baseline("cloud-obs-9504", [base])
    remote = dict(base, captured_at="2026-10-01T08:00:00+00:00")
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9604": [remote]})

    client.push_image_metadata(_db_image(9604), "cloud-obs-9504", "")
    _run_post_push_baseline("cloud-obs-9504", 9504, [remote])
    client.push_image_metadata(_db_image(9604), "cloud-obs-9504", "")

    for body in _image_bodies(patches, "c-9604"):
        assert _normalize_image_captured_at_for_cloud(body.get("captured_at", remote["captured_at"]), local=False) \
            == _normalize_image_captured_at_for_cloud(remote["captured_at"], local=False)


class _AiCropSnapshotClient(_SnapshotClient):
    def _observation_images_support_ai_crop(self):
        return True


# field: (local baseline value, cloud baseline value, cloud web value)
_ADOPTED_FIELD_CASES = {
    "notes": ("b", "b", "w"),
    "objective_name": ("10x", "10x", "40x"),
    "measure_color": ("#111111", "#111111", "#222222"),
    "mount_medium": ("Water", "Water", "KOH"),
    "stain": ("Melzer", "Melzer", "Congo"),
    "sample_type": ("Fresh", "Fresh", "Dried"),
    "sample_source": ("Hymenium", "hymenium", "spore_print"),
    "contrast": ("BF", "BF", "DIC"),
    "crop_mode": ("full", "full", "ai"),
    "micro_category": ("spores", "spores", "basidia"),
    "captured_at": (None, None, "2026-10-01T08:00:00+00:00"),
    "sort_order": (0, 0, 2),
    "image_type": ("field", "field", "microscope"),
    "scale_microns_per_pixel": (0.5, 0.5, 0.25),
    "resample_scale_factor": (1.0, 1.0, 0.5),
    "gps_source": (0, False, True),
    "ai_crop_x1": (1.0, 1.0, 2.0),
    "ai_crop_y1": (1.0, 1.0, 2.0),
    "ai_crop_x2": (5.0, 5.0, 6.0),
    "ai_crop_y2": (5.0, 5.0, 6.0),
    "ai_crop_source_w": (100, 100, 200),
    "ai_crop_source_h": (100, 100, 200),
    "ai_crop_is_custom": (0, False, True),
}


def test_every_protected_field_has_a_second_push_case():
    from utils.cloud_sync_impl.reconciliation import compare

    assert set(_ADOPTED_FIELD_CASES) == set(compare.PHOTO_FIELDS) - {"calibration_uuid"}


@pytest.mark.parametrize("field", sorted(_ADOPTED_FIELD_CASES))
def test_adopted_field_survives_the_second_push(monkeypatch, field):
    local_value, base_value, web_value = _ADOPTED_FIELD_CASES[field]
    obs_id, image_id, cloud_image_id, obs_cloud = 9700, 9800, "c-9800", "cloud-obs-9700"
    _insert_local_pulled_image(obs_id, image_id, cloud_image_id, notes=None)
    _set_local(image_id, **{field: local_value})
    base = _cloud_image(cloud_image_id, obs_cloud, **{field: base_value})
    _store_baseline(obs_cloud, [base])
    remote = dict(base, **{field: web_value})
    client, patches = _client(monkeypatch, {f"observation_images?id=eq.{cloud_image_id}": [remote]})

    client.push_image_metadata(_db_image(image_id), obs_cloud, "")
    snapshot_client = _AiCropSnapshotClient(obs_cloud, [remote])
    baseline_mod._store_remote_snapshot(
        snapshot_client, obs_cloud, remote_measurements=[],
        before_store_images=lambda rows: reconcile_child.reconcile_cloud_photos(
            snapshot_client, obs_cloud, obs_id, rows,
        ),
    )
    local_after = _db_image(image_id)
    client.push_image_metadata(local_after, obs_cloud, "")

    # The cloud-only value is never sent, before or after it is applied.
    stale = image_push._prepared_item_remote_payload(
        dict(local_after, **{field: local_value}), local_after["filepath"], "",
    )[field]
    remote_cmp = image_push._remote_image_compare_payload(remote)
    for body in _image_bodies(patches, cloud_image_id):
        assert field not in body or body[field] != stale or stale == remote_cmp[field]
    # The local row now holds the cloud value, so the second push is not a
    # desktop edit of it.
    local_cmp = image_push._prepared_item_remote_payload(local_after, local_after["filepath"], "")
    assert local_cmp[field] == remote_cmp[field]
    assert _photo_reviews(obs_id) == set()


def test_fractional_web_capture_time_survives_two_pushes_without_a_noop_patch(monkeypatch):
    _insert_local_pulled_image(9505, 9605, "c-9605", notes=None)
    _set_local(9605, captured_at="2026-10-13 14:30:00")
    _record_injected(9605, "2026-10-13 14:30:00")
    base = _cloud_image("c-9605", "cloud-obs-9505")
    _store_baseline("cloud-obs-9505", [base])
    remote = dict(base, captured_at="2026-10-01T08:00:00.123456+00:00")
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9605": [remote]})

    client.push_image_metadata(_db_image(9605), "cloud-obs-9505", "")
    _run_post_push_baseline("cloud-obs-9505", 9505, [remote])
    local = _db_image(9605)
    assert _normalize_image_captured_at_for_cloud(local["captured_at"], local=True) \
        == "2026-10-01T08:00:00.123456+00:00"
    client.push_image_metadata(local, "cloud-obs-9505", "")

    bodies = _image_bodies(patches, "c-9605")
    assert all("captured_at" not in b for b in bodies)


def test_value_identical_patch_is_not_sent(monkeypatch):
    # Representation-only differences (an offset spelling, an integer id as
    # text, the filter column user_id) send nothing (no-op write rule).
    _insert_local_pulled_image(9515, 9615, "c-9615", notes="n")
    _set_local(9615, captured_at=cloud_sync._cloud_image_captured_at_to_local("2026-10-01T08:00:00+00:00"))
    remote = dict(_cloud_image("c-9615", "cloud-obs-9515", notes="n", captured_at="2026-10-01 08:00:00+00"),
                  storage_exif_safe=True, deleted_at=None, user_id=USER_ID, original_filename="9615.webp")
    _store_baseline("cloud-obs-9515", [remote])
    client, patches = _client(monkeypatch)
    _record_injected(9615, "cloud")

    client.push_image_metadata(_db_image(9615), "cloud-obs-9515", "", remote_row=remote)

    assert _image_bodies(patches, "c-9615") == []


def test_choke_point_skips_patch_when_nothing_changes(monkeypatch):
    _insert_local_pulled_image(9506, 9606, "c-9606", notes="same")
    local = _db_image(9606)
    client, patches = _client(monkeypatch)
    captured = []
    monkeypatch.setattr(client, "_patch", lambda path, payload, **_write_kw: captured.append(payload) or [{}])
    # Echo the first body back as the cloud row: an identical second push sends nothing.
    remote = dict(_cloud_image("c-9606", "cloud-obs-9506", notes="different"))
    _store_baseline("cloud-obs-9506", [remote])
    client.push_image_metadata(local, "cloud-obs-9506", "", remote_row=remote)
    assert len(captured) == 1
    echoed = dict(remote, **captured[0])
    client.push_image_metadata(local, "cloud-obs-9506", "", remote_row=echoed)
    assert len(captured) == 1


def test_storage_exif_safe_is_sent_only_with_an_attached_object(monkeypatch):
    # S4 (Codex round 2): the flag describes the bytes this push uploaded; a
    # metadata write never marks a cloud object it did not upload as safe.
    _insert_local_pulled_image(9508, 9608, "c-9608", notes="same")
    local = _db_image(9608)
    client, _ = _client(monkeypatch)
    captured = []
    monkeypatch.setattr(client, "_patch", lambda path, payload, **_write_kw: (
        captured.append(payload) if path.startswith("observation_images?") else None) or [{}])
    remote = dict(_cloud_image("c-9608", "cloud-obs-9508", notes="same"), storage_exif_safe=False)
    _store_baseline("cloud-obs-9508", [remote])
    client.push_image_metadata(local, "cloud-obs-9508", remote["storage_path"], remote_row=remote)
    assert captured == [], "metadata unchanged, the object unchanged: nothing is written"
    new_key = f"{USER_ID}/cloud-obs-9508/c-9608-v2.webp"
    client.push_image_metadata(local, "cloud-obs-9508", new_key, remote_row=remote)
    assert captured[-1]["storage_path"] == new_key and captured[-1]["storage_exif_safe"] is True


def test_pulled_fractional_capture_time_stays_exact_through_two_pushes(monkeypatch):
    from utils.cloud_sync_impl import image_pull

    _insert_local_pulled_image(9509, 9609, "c-9609", notes="n")
    cloud_value = "2026-10-01T08:00:00.123456+00:00"
    # What ImageDB.add_image stores (whole seconds), then the pull's fix-up.
    _set_local(9609, captured_at=image_pull._cloud_image_captured_at_to_local(cloud_value)[:19])
    image_pull._keep_pulled_capture_time_precision(9609, cloud_value)
    _record_injected(9609, "cloud")
    remote = _cloud_image("c-9609", "cloud-obs-9509", notes="n", captured_at=cloud_value)
    _store_baseline("cloud-obs-9509", [remote])
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9609": [remote]})

    for _ in range(2):
        client.push_image_metadata(_db_image(9609), "cloud-obs-9509", "")
    for body in _image_bodies(patches, "c-9609"):
        assert _normalize_image_captured_at_for_cloud(body.get("captured_at", cloud_value), local=False) \
            == cloud_value

    monkeypatch.setattr(cloud_sync, "_local_tombstoned_cloud_image_ids", lambda *_a, **_k: set())
    report = cloud_sync._analyze_observation_push_conflicts(
        local_obs={"id": 9509, "cloud_id": "cloud-obs-9509"}, local_images=[_db_image(9609)],
        local_measurements_by_cloud_id={}, remote_obs={"id": "cloud-obs-9509"},
        remote_images=[dict(remote)], remote_measurements=[],
        baseline_snapshot={"observation": {"id": "cloud-obs-9509"}, "images": [remote], "measurements": []},
    )
    assert report.image_conflict_keys == []
    assert report.image_conflict_keys == []
    # The local value equals the baseline, so a web edit elsewhere is not a both-sides change.
    local_cmp = image_push._prepared_item_remote_payload(_db_image(9609), "/tmp/9609.webp", "")
    assert local_cmp["captured_at"] == cloud_value


# ---------------------------------------------------------------------------
# Review 6: anchor capture-time precision, calibration, file name; no baseline.
# ---------------------------------------------------------------------------

def test_pulled_metadata_only_anchor_keeps_fractional_capture_time():
    from utils.cloud_sync_impl import image_pull

    _insert_local_pulled_image(9510, 9610, "c-unused", notes=None)
    remote = {
        "id": "c-9610", "observation_id": "cloud-obs-9510", "image_type": "microscope",
        "storage_path": None, "captured_at": "2026-10-01T08:00:00.123456+00:00", "sort_order": 1,
    }
    local_id = image_pull._ensure_local_metadata_only_microscope_anchor(None, 9510, remote)
    local = _db_image(local_id)
    assert _normalize_image_captured_at_for_cloud(local["captured_at"], local=True) == remote["captured_at"]


def test_web_calibration_reassignment_is_kept_and_adopted(monkeypatch):
    uuid_a, uuid_b = "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"
    _insert_local_pulled_image(9511, 9611, "c-9611", notes="n")
    base = _cloud_image("c-9611", "cloud-obs-9511", notes="n", calibration_uuid=uuid_a)
    _store_baseline("cloud-obs-9511", [base])
    remote = dict(base, calibration_uuid=uuid_b)
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9611": [remote]})
    local = dict(_db_image(9611), calibration_uuid=uuid_a)  # local still links A

    client.push_image_metadata(local, "cloud-obs-9511", "")  # Refresh shape
    client.push_image_metadata(local, "cloud-obs-9511", f"{USER_ID}/cloud-obs-9511/v2.webp", remote_row=remote)

    for body in _image_bodies(patches, "c-9611"):
        assert body.get("calibration_uuid", uuid_b) == uuid_b
    decision = reconcile_child.classify_photo(local, remote, base)
    assert decision.action == reconcile_child.APPLY and "calibration_uuid" in decision.fields


def test_existing_cloud_file_name_is_never_replaced(monkeypatch):
    # A pulled file-less anchor has no local file name.
    _insert_local_pulled_image(9512, 9612, "c-9612", notes="old")
    _set_local(9612, filepath="")
    base = _cloud_image("c-9612", "cloud-obs-9512", notes="old", original_filename="web.jpg")
    _store_baseline("cloud-obs-9512", [base])
    _set_local(9612, notes="desktop edit")
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9612": [base]})

    client.push_image_metadata(_db_image(9612), "cloud-obs-9512", "")

    body = _image_bodies(patches, "c-9612")[0]
    assert body["notes"] == "desktop edit"
    assert "original_filename" not in body


def test_no_baseline_differing_image_is_refused_and_reviewed(monkeypatch):
    _insert_local_pulled_image(9513, 9613, "c-9613", notes="old note")
    # What an incomplete pull leaves: an observation-only snapshot.
    _store_baseline("cloud-obs-9513", [])
    remote = _cloud_image("c-9613", "cloud-obs-9513", notes="web note")
    client, patches = _client(monkeypatch, {"observation_images?id=eq.c-9613": [remote]})

    with pytest.raises(cloud_sync.ChildOpHeld):
        client.push_image_metadata(_db_image(9613), "cloud-obs-9513", "")
    assert _image_bodies(patches, "c-9613") == []
    assert _photo_reviews(9513) == {"photo:c-9613"}

    # The push preflight blocks it before any write, through the conflict path.
    monkeypatch.setattr(cloud_sync, "_local_tombstoned_cloud_image_ids", lambda *_a, **_k: set())
    report = cloud_sync._analyze_observation_push_conflicts(
        local_obs={"id": 9513, "cloud_id": "cloud-obs-9513"}, local_images=[_db_image(9613)],
        local_measurements_by_cloud_id={}, remote_obs={"id": "cloud-obs-9513"},
        remote_images=[remote], remote_measurements=[],
        baseline_snapshot={"observation": {"id": "cloud-obs-9513"}, "images": [], "measurements": []},
    )
    assert report.image_conflict_keys == ["cloud:c-9613"]

    # A user's resolution that chose this device's photo writes it (the
    # review it showed does not lock it).
    client._explicit_conflict_resolution = True
    with cloud_sync.resolution_scope(9513), cloud_sync.local_metadata_chosen([9613]):
        client.push_image_metadata(_db_image(9613), "cloud-obs-9513", "")
    assert _image_bodies(patches, "c-9613")[0]["notes"] == "old note"
    client._explicit_conflict_resolution = False

    # Once the review is ended and a baseline exists, the ordinary rule
    # applies: the web note is a cloud-only change, never overwritten.
    conn = get_connection()
    try:
        state.clear_review(conn.cursor(), 9513)
        conn.commit()
    finally:
        conn.close()
    patches.clear()
    _store_baseline("cloud-obs-9513", [dict(remote, notes="old note")])
    client.push_image_metadata(_db_image(9613), "cloud-obs-9513", "")
    assert all("notes" not in body for body in _image_bodies(patches, "c-9613"))


def test_no_baseline_identical_image_is_not_refused(monkeypatch):
    _insert_local_pulled_image(9514, 9614, "c-9614", notes="same")
    _store_baseline("cloud-obs-9514", [])
    remote = _cloud_image("c-9614", "cloud-obs-9514", notes="same")
    client, _ = _client(monkeypatch, {"observation_images?id=eq.c-9614": [remote]})
    client.push_image_metadata(_db_image(9614), "cloud-obs-9514", "")  # no exception
