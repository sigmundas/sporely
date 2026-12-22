"""Regression tests for the cloud-sync pending-image repair path.

These cover the fix for observations that were re-dirtied forever because local
image rows kept ``cloud_id IS NULL``:

* the dirty-scan must only treat rows that cloud sync would actually push as
  pending (publish-excluded / duplicate-path / missing-file rows must not
  re-dirty an observation forever).

A local row that lost its ``cloud_id`` is no longer re-associated by
``desktop_id`` (retired as an identity): its create finds this database's own
cloud row by ``sync_key`` (tests/test_sync_key_child_identity.py).
"""

from __future__ import annotations

from tests.sync_state_helpers import migrate_sync_state  # noqa: E402
import pytest

import json
import sqlite3
from pathlib import Path

from database import models, schema
from utils import cloud_sync
from tests.sync_state_helpers import push_photos  # noqa: E402
from utils.cloud_sync_impl import child_reconcile  # noqa: E402
from tests.sync_state_helpers import inventory_from_reads  # noqa: E402

# (Direct calls of the child writers, outside a push: conftest.)
pytestmark = pytest.mark.usefixtures("direct_child_writes")


def _create_sync_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "sporely.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE observations (
                id INTEGER PRIMARY KEY,
                cloud_id TEXT,
                sync_status TEXT,
                synced_at TEXT,
                date TEXT, mosaic_signature TEXT, spore_data_visibility TEXT
            );
            CREATE TABLE images (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                observation_id INTEGER,
                cloud_id TEXT,
                filepath TEXT,
                original_filepath TEXT,
                source_role TEXT,
                file_purpose TEXT,
                image_type TEXT,
                micro_category TEXT,
                sort_order INTEGER,
                notes TEXT,
                objective_name TEXT,
                scale_microns_per_pixel REAL,
                resample_scale_factor REAL,
                mount_medium TEXT,
                stain TEXT,
                sample_type TEXT,
                contrast TEXT,
                measure_color TEXT,
                crop_mode TEXT,
                gps_source INTEGER,
                ai_crop_x1 REAL,
                ai_crop_y1 REAL,
                ai_crop_x2 REAL,
                ai_crop_y2 REAL,
                ai_crop_source_w INTEGER,
                ai_crop_source_h INTEGER,
                ai_crop_is_custom INTEGER,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                synced_at TEXT
            );
            CREATE TABLE settings (
                key TEXT PRIMARY KEY,
                value TEXT
            );
            """
        )
        migrate_sync_state(conn)
        conn.commit()
    finally:
        conn.close()
    return db_path


def _patch_db_connections(monkeypatch, db_path: Path) -> None:
    monkeypatch.setattr(cloud_sync, "get_connection", lambda: sqlite3.connect(db_path))
    monkeypatch.setattr(models, "get_connection", lambda: sqlite3.connect(db_path))


def _insert_image(db_path: Path, **columns) -> None:
    keys = ", ".join(columns.keys())
    placeholders = ", ".join("?" for _ in columns)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            f"INSERT INTO images ({keys}) VALUES ({placeholders})",
            tuple(columns.values()),
        )
        conn.commit()
    finally:
        conn.close()


def _sync_status(db_path: Path, observation_id: int) -> str | None:
    conn = sqlite3.connect(db_path)
    try:
        row = conn.execute(
            "SELECT sync_status FROM observations WHERE id = ?", (observation_id,)
        ).fetchone()
    finally:
        conn.close()
    return None if row is None else row[0]


def _cloud_id(db_path: Path, image_id: int) -> str | None:
    conn = sqlite3.connect(db_path)
    try:
        row = conn.execute(
            "SELECT cloud_id FROM images WHERE id = ?", (image_id,)
        ).fetchone()
    finally:
        conn.close()
    return None if row is None else row[0]


class _MemorySyncClient(cloud_sync.SporelyCloudClient):
    get_observation_child_inventory = inventory_from_reads
    def __init__(self, remote_images: list[dict] | None = None):
        super().__init__("token", "user-123")
        self.remote_images = [dict(row or {}) for row in (remote_images or [])]
        self.upload_image_calls: list[dict] = []
        self.push_metadata_calls: list[dict] = []
        self.storage_remove_calls: list[list[str]] = []
        self.delete_calls: list[str] = []

    def _observation_images_support_ai_crop(self) -> bool:
        return False

    def _observation_images_support_ai_crop_custom(self) -> bool:
        return False

    def _observation_images_support_upload_metadata(self) -> bool:
        return False

    def _observation_images_support_original_storage_path(self) -> bool:
        return False

    def pull_image_metadata(self, obs_cloud_id: str, include_deleted_for_sync: bool = False) -> list[dict]:
        return [
            dict(row)
            for row in self.remote_images
            if str(row.get("observation_id") or "").strip() == str(obs_cloud_id or "").strip()
        ]

    def pull_measurements_for_images(self, image_cloud_ids) -> list[dict]:
        return []

    def upload_image_file(
        self,
        local_path,
        obs_cloud_id,
        img_cloud_id,
        storage_path=None,
        upload_meta=None,
        result_meta=None,
        *,
        observation_id=None,
        image_id=None,
        recovery_authorized=False,
    ):
        self.upload_image_calls.append(
            {"local_path": str(local_path), "storage_path": str(storage_path or "")}
        )
        return storage_path

    def push_image_metadata(self, img: dict, obs_cloud_id: str, storage_path: str, *, remote_row=None, **_kw) -> str:
        desktop_id = img.get("id")
        # Mirror the real client: upsert by desktop_id, falling back to cloud_id.
        existing = next(
            (
                row
                for row in self.remote_images
                if str(row.get("desktop_id") or "") == str(desktop_id or "")
                and str(desktop_id or "")
            ),
            None,
        )
        if existing is None:
            existing = next(
                (
                    row
                    for row in self.remote_images
                    if str(row.get("id") or "").strip() == str(img.get("cloud_id") or "").strip()
                    and str(img.get("cloud_id") or "").strip()
                ),
                None,
            )
        if existing is None:
            cloud_id = (
                str(img.get("cloud_id") or "").strip()
                or f"cloud-image-{len(self.push_metadata_calls) + 1}"
            )
            existing = {"id": cloud_id}
            self.remote_images.append(existing)
        cloud_id = str(existing.get("id"))
        existing["observation_id"] = obs_cloud_id
        existing["desktop_id"] = desktop_id
        existing["storage_path"] = cloud_sync.normalize_media_key(storage_path)
        self.push_metadata_calls.append({"cloud_id": cloud_id, "storage_path": storage_path})
        return cloud_id

    def _storage_remove(self, storage_paths: list[str], **_write_kw) -> None:
        self.storage_remove_calls.append(list(storage_paths))

    def _delete(self, path: str, **_write_kw) -> None:
        self.delete_calls.append(str(path))


def test_explicit_tombstone_restore_inserts_new_cloud_identity(monkeypatch):
    from tests.sync_state_helpers import stub_child_create_records

    stub_child_create_records(monkeypatch)  # S4b: a payload test, not the create record
    client = cloud_sync.SporelyCloudClient("token", "user-123")
    patches: list[tuple[str, dict]] = []
    posts: list[tuple[str, dict]] = []
    cleared: list[int] = []

    monkeypatch.setattr(client, "_get", lambda path: pytest.fail(f"unexpected lookup: {path}"))
    monkeypatch.setattr(client, "_patch", lambda path, payload, **_write_kw: patches.append((path, dict(payload))))
    monkeypatch.setattr(
        cloud_sync, "committed_parent_cloud_id", lambda table, row: "cloud-observation-704",
    )
    monkeypatch.setattr(
        client,
        "_post",
        lambda path, payload, **_write_kw: posts.append((path, dict(payload))) or [{"id": "cloud-image-new"}],
    )
    monkeypatch.setattr(client, "_observation_images_support_ai_crop", lambda: False)
    monkeypatch.setattr(client, "_observation_images_support_ai_crop_custom", lambda: False)
    monkeypatch.setattr(client, "_observation_images_support_upload_metadata", lambda: False)
    monkeypatch.setattr(client, "_observation_images_support_storage_exif_safe", lambda: False)
    monkeypatch.setattr(client, "_set_observation_media_keys", lambda *args, **kwargs: None)
    monkeypatch.setattr(cloud_sync, "_apply_image_sample_fields_to_push_payload", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        cloud_sync,
        "_explicit_image_restore_source",
        lambda image_id: "cloud-image-4857",
    )
    monkeypatch.setattr(
        cloud_sync,
        "_clear_explicit_image_restore_source",
        lambda image_id: cleared.append(int(image_id)),
    )

    # The restore forked the image: no cloud_id and a fresh key, so it is a
    # new keyed row. The deleted source row is never released or PATCHed.
    fresh_key = "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d"
    cloud_id = client.push_image_metadata(
        {"id": 4997, "observation_id": 704, "sync_key": fresh_key,
         "filepath": "/tmp/P8030011.jpg", "image_type": "field"},
        "cloud-observation-704",
        "user-123/cloud-observation-704/P8030011.webp",
    )

    assert cloud_id == "cloud-image-new"
    assert patches == []
    assert len(posts) == 1
    assert "desktop_id" not in posts[0][1]
    assert posts[0][1]["sync_key"] == fresh_key
    assert posts[0][1]["deleted_at"] is None
    assert cleared == [4997]


def test_explicit_checkbox_change_marks_dirty_without_invalidating_signature(monkeypatch):
    calls: list[tuple[str, int]] = []
    monkeypatch.setattr(
        cloud_sync,
        "_clear_local_cloud_media_signature",
        lambda observation_id: calls.append(("signature", int(observation_id))),
    )
    # B2: a checkbox change is the user's child edit (a new revision and
    # child-pending), recorded in one transaction.
    from utils.cloud_sync_impl import sync_state

    monkeypatch.setattr(
        sync_state,
        "_with_observation_cursor",
        lambda observation_id, write: calls.append((write.__name__, int(observation_id))),
    )

    cloud_sync.mark_observation_media_dirty(704)

    assert calls == [("record_local_child_edit", 704)]


def test_prepared_upload_omission_preserves_all_existing_remote_images(tmp_path, monkeypatch):
    db_path = _create_sync_db(tmp_path)
    first_path = tmp_path / "first.jpg"
    second_path = tmp_path / "second.jpg"
    first_path.write_bytes(b"first-new-bytes")
    second_path.write_bytes(b"second-existing-bytes")
    _insert_image(
        db_path, id=21, observation_id=500, cloud_id="cloud-image-21",
        filepath=str(first_path), source_role="local_canonical", file_purpose="field",
        image_type="field", sort_order=0,
    )
    _insert_image(
        db_path, id=22, observation_id=500, cloud_id="cloud-image-22",
        filepath=str(second_path), source_role="local_canonical", file_purpose="field",
        image_type="field", sort_order=1,
    )
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("INSERT INTO observations (id, cloud_id, sync_status) VALUES (500, 'cloud-obs-500', 'dirty')")
        conn.commit()
    finally:
        conn.close()
    _patch_db_connections(monkeypatch, db_path)
    monkeypatch.setattr(cloud_sync, "is_full_resolution_original_sync_enabled", lambda: False)
    # Neither photo has an acknowledged file generation: both owe their
    # bytes once (to their own keys).

    remote_rows = [
        {
            "id": "cloud-image-21", "desktop_id": 21,
            "observation_id": "cloud-obs-500", "storage_path": "cloud/first.webp",
            "image_type": "field", "sort_order": 0,
        },
        {
            "id": "cloud-image-22", "desktop_id": 22,
            "observation_id": "cloud-obs-500", "storage_path": "cloud/second.webp",
            "image_type": "field", "sort_order": 1,
        },
    ]
    client = _MemorySyncClient(remote_rows)

    def prepare_only_first(observation, image_row, progress_cb=None):
        # The UI could not prepare photo 22: no item for it.
        if int(image_row["id"]) != 21:
            return None, None, []
        return {"image_row": dict(image_row), "upload_path": str(first_path)}, None, []

    child_pass_failed: list[str] = []
    # Photo 22 was not prepared: it fails (stays owed) and nothing of it,
    # nor of any other row, is removed from the cloud.
    assert push_photos(
        client, {"id": 500}, "cloud-obs-500", prepare_photo_cb=prepare_only_first,
        summary_warnings=child_pass_failed,
    ) is False
    assert any("image 22" in message for message in child_pass_failed), child_pass_failed
    assert len(client.upload_image_calls) == 1
    assert client.upload_image_calls[0]["local_path"] == str(first_path)
    assert client.storage_remove_calls == []
    assert client.delete_calls == []
    assert _cloud_id(db_path, 21) == "cloud-image-21"
    assert _cloud_id(db_path, 22) == "cloud-image-22"
    assert [row["storage_path"] for row in client.remote_images] == [
        "cloud/first.webp", "cloud/second.webp",
    ]


def test_dirty_scan_ignores_rows_cloud_sync_never_pushes(tmp_path, monkeypatch):
    """The dirty-scan must exactly match the cloud-sync push predicate.

    Rows the sync intentionally skips MUST NOT re-dirty the observation:

    * unchecked gallery images (the checkbox is the source of truth for
      cloud-byte-upload consent — an unchecked image is intentionally
      metadata-only, so its presence alone must not force a rebuild),
    * duplicate-path rows (deduped away at upload time),
    * missing-file rows (sync skips them).

    Positive control (same observation, different image): a checked
    cloud-null image WITH a unique local file MUST still dirty the
    observation, so the test does not just prove inaction — a
    legitimately-pending image is still detected.
    """
    db_path = _create_sync_db(tmp_path)
    shared = tmp_path / "shared.jpg"
    shared.write_bytes(b"shared")

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, synced_at) VALUES (?, ?, ?, ?)",
            (10, "cloud-obs-10", "synced", "2026-05-01T00:00:00Z"),
        )
        conn.commit()
    finally:
        conn.close()

    # Already synced canonical image (owns the shared.jpg path).
    _insert_image(
        db_path, id=1, observation_id=10, cloud_id="cloud-img-1", filepath=str(shared),
        source_role="local_canonical", file_purpose="field", image_type="field", sort_order=0,
    )
    # Gallery-unchecked image — under the new checkbox contract this is
    # intentionally metadata-only and MUST NOT count as pending cloud media.
    unchecked_file = tmp_path / "unchecked.jpg"
    unchecked_file.write_bytes(b"unchecked")
    _insert_image(
        db_path, id=2, observation_id=10, cloud_id=None, filepath=str(unchecked_file),
        source_role="local_canonical", file_purpose="field", image_type="field", sort_order=1,
    )
    # Duplicate-path NULL row (same file as id=1, deduped away by sync).
    _insert_image(
        db_path, id=3, observation_id=10, cloud_id=None, filepath=str(shared),
        source_role="local_canonical", file_purpose="field", image_type="field", sort_order=2,
    )
    # Missing-file NULL row (sync skips it).
    _insert_image(
        db_path, id=4, observation_id=10, cloud_id=None, filepath=str(tmp_path / "gone.jpg"),
        source_role="local_canonical", file_purpose="field", image_type="field", sort_order=3,
    )

    conn = sqlite3.connect(db_path)
    try:
        # Stage 1: cloud-storage-desired state lives under the dedicated
        # `sporely_cloud_image_storage_excluded_ids_<obs>` setting.
        # `_cloud_explicit_media_upload_selection` reads this and treats
        # every id NOT in the list as gallery-checked. Image 2 is excluded.
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?)",
            ("sporely_cloud_image_storage_excluded_ids_10", json.dumps([2])),
        )
        conn.commit()
    finally:
        conn.close()

    _patch_db_connections(monkeypatch, db_path)

    # ── Negative case: no genuinely-pending image, obs must stay synced ────
    # These tests exercise the dirty-scan itself; run in explicit media-upload
    # mode so the gate does not turn the call into a no-op.
    cloud_sync._mark_cloud_observations_dirty_for_pending_local_images(
        include_pending_local_media_uploads=True,
    )
    assert _sync_status(db_path, 10) == "synced", (
        "Only images 2 (unchecked), 3 (duplicate path), and 4 (missing "
        "file) are cloud_id-null; none should count as pending cloud "
        "media under the gallery-checkbox contract, so the observation "
        "must stay 'synced'."
    )

    # ── Positive control: add a checked, unique-path, cloud_id-null image → dirty ──
    checked_file = tmp_path / "checked-and-pending.jpg"
    checked_file.write_bytes(b"checked-and-pending")
    _insert_image(
        db_path, id=5, observation_id=10, cloud_id=None, filepath=str(checked_file),
        source_role="local_canonical", file_purpose="field", image_type="field", sort_order=4,
    )
    cloud_sync._mark_cloud_observations_dirty_for_pending_local_images(
        include_pending_local_media_uploads=True,
    )
    assert _sync_status(db_path, 10) == "dirty", (
        "Image 5 is checked (not in the excluded list), has a unique "
        "local file, and no cloud_id — the dirty-scan must detect it as "
        "genuinely pending. Without this control the negative-case "
        "assertion above is meaningless."
    )


def test_dirty_scan_redirties_genuinely_pending_image(tmp_path, monkeypatch):
    db_path = _create_sync_db(tmp_path)
    pending = tmp_path / "pending.jpg"
    pending.write_bytes(b"pending")

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, synced_at) VALUES (?, ?, ?, ?)",
            (12, "cloud-obs-12", "synced", "2026-05-01T00:00:00Z"),
        )
        conn.commit()
    finally:
        conn.close()
    _insert_image(
        db_path, id=1, observation_id=12, cloud_id=None, filepath=str(pending),
        source_role="local_canonical", file_purpose="field", image_type="field", sort_order=0,
    )

    _patch_db_connections(monkeypatch, db_path)

    # These tests exercise the dirty-scan itself; run in explicit media-upload
    # mode so the gate does not turn the call into a no-op.
    cloud_sync._mark_cloud_observations_dirty_for_pending_local_images(
        include_pending_local_media_uploads=True,
    )

    assert _sync_status(db_path, 12) == "dirty"


def test_p11_recheck_prepares_and_uploads_only_the_tombstoned_target(
    tmp_path,
    monkeypatch,
):
    """Six checked live siblings must not widen one explicit restore event."""
    db_path = _create_sync_db(tmp_path)
    conn = sqlite3.connect(db_path)
    try:
        schema._ensure_image_tombstones_table(conn.cursor())
        conn.executescript(
            """
            CREATE TABLE spore_measurements (
                id INTEGER PRIMARY KEY, image_id INTEGER, notes TEXT,
                length_um REAL, width_um REAL, measurement_type TEXT,
                p1_x REAL, p1_y REAL, p2_x REAL, p2_y REAL,
                p3_x REAL, p3_y REAL, p4_x REAL, p4_y REAL,
                gallery_rotation INTEGER, measured_at TEXT, cloud_id TEXT
            );
            CREATE TABLE spore_annotations (
                id INTEGER PRIMARY KEY, image_id INTEGER, measurement_id INTEGER
            );
            """
        )
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, synced_at) VALUES (?, ?, ?, ?)",
            (704, "cloud-obs-704", "synced", "2026-08-01T00:00:00Z"),
        )
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?)",
            ("artsobs_publish_excluded_image_ids_704", "[]"),
        )
        conn.commit()
    finally:
        conn.close()

    live_ids = [5102, 5103, 4992, 4993, 4994, 4996]
    remote_rows: list[dict] = []
    for index, image_id in enumerate(live_ids):
        image_path = tmp_path / f"live-{image_id}.jpg"
        image_path.write_bytes(f"live-{image_id}".encode())
        cloud_id = f"cloud-{image_id}"
        _insert_image(
            db_path,
            id=image_id,
            observation_id=704,
            cloud_id=cloud_id,
            filepath=str(image_path),
            original_filepath=str(image_path),
            source_role="local_canonical",
            file_purpose="field",
            image_type="field",
            sort_order=index,
            synced_at="2999-01-01T00:00:00Z",
        )
        remote_rows.append(
            {
                "id": cloud_id,
                "desktop_id": image_id,
                "observation_id": "cloud-obs-704",
                "storage_path": f"users/user-123/cloud-obs-704/{image_id}.webp",
                "image_type": "field",
                "sort_order": index,
                "original_filename": image_path.name,
            }
        )

    target_path = tmp_path / "P8030011.jpg"
    original_path = tmp_path / "original-P8030011.jpg"
    target_path.write_bytes(b"target-working-file")
    original_path.write_bytes(b"target-original-file")
    _insert_image(
        db_path,
        id=4990,
        observation_id=704,
        cloud_id="cloud-4857",
        filepath=str(target_path),
        original_filepath=str(original_path),
        source_role="local_canonical",
        file_purpose="field",
        image_type="field",
        sort_order=99,
        synced_at="2026-08-01T00:00:00Z",
    )
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO image_tombstones (deleted_cloud_id, deleted_at, delete_synced_at, "
            "local_observation_id, filepath, original_filepath) VALUES (?, ?, ?, ?, ?, ?)",
            (
                "cloud-4857",
                "2026-08-01T00:00:00Z",
                "2026-08-01T00:01:00Z",
                704,
                str(target_path),
                str(original_path),
            ),
        )
        conn.execute(
            "INSERT INTO spore_measurements (id, image_id, notes) VALUES (?, ?, ?)",
            (9001, 4990, "measurement"),
        )
        conn.execute(
            "INSERT INTO spore_annotations (id, image_id, measurement_id) VALUES (?, ?, ?)",
            (9002, 4990, 9001),
        )
        conn.commit()
    finally:
        conn.close()

    _patch_db_connections(monkeypatch, db_path)
    # Converged baseline excludes the still-linked tombstoned target.
    cloud_sync._store_local_cloud_media_signature(
        704,
        json.dumps(
            {
                "images": [
                    {
                        "id": image_id,
                        "filepath": cloud_sync._path_stat_signature(
                            str(tmp_path / f"live-{image_id}.jpg")
                        ),
                    }
                    for image_id in live_ids
                ]
            },
            sort_keys=True,
        ),
    )
    cloud_sync.remember_explicit_image_restore_source(4990, "cloud-4857")
    assert models.ImageDB.clear_image_cloud_sync_state(4990) is True
    cloud_sync.mark_observation_media_dirty(704)
    # The next reads use fresh SQLite connections, exercising the same state
    # boundary as closing the app after the click and syncing after restart.
    assert cloud_sync._explicit_image_restore_source(4990) == "cloud-4857"
    assert _cloud_id(db_path, 4990) is None

    encoded_ids: list[int] = []

    def prepare_only_requested(observation, image_row, progress_cb=None):
        encoded_ids.append(int(image_row["id"]))
        return {"image_row": dict(image_row), "upload_path": image_row["filepath"]}, None, []

    client = _MemorySyncClient(remote_rows)
    monkeypatch.setattr(cloud_sync, "is_full_resolution_original_sync_enabled", lambda: False)
    # Each photo's bytes are decided on their own (R2b): the acknowledged,
    # unchanged siblings owe nothing and are never prepared.
    # (The media push's photo pass, with what it reads before the work and
    # the acknowledgement of each photo's media from its own outcome.)
    first_pass = child_reconcile.begin_child_pass(client, 704, "cloud-obs-704")
    first_pass.prepare_photo_cb = prepare_only_requested
    first_pass.media_before = cloud_sync._local_cloud_media_signature(704)
    child_reconcile.reconcile_child_photos(client, first_pass, send=child_reconcile.CHILD_SEND_ALL)
    assert first_pass.settled is True, first_pass.failed + first_pass.held
    child_reconcile.acknowledge_child_media(first_pass)

    assert encoded_ids == [4990]
    assert len(client.upload_image_calls) == 1
    assert client.upload_image_calls[0]["local_path"] == str(target_path)
    for image_id, expected_cloud_id in zip(live_ids, [f"cloud-{value}" for value in live_ids]):
        assert _cloud_id(db_path, image_id) == expected_cloud_id
    assert _cloud_id(db_path, 4990) not in {None, "cloud-4857"}
    conn = sqlite3.connect(db_path)
    try:
        assert conn.execute(
            "SELECT deleted_cloud_id FROM image_tombstones WHERE deleted_cloud_id = ?",
            ("cloud-4857",),
        ).fetchone() == ("cloud-4857",)
        assert conn.execute(
            "SELECT id, notes FROM spore_measurements WHERE image_id = ?",
            (4990,),
        ).fetchone() == (9001, "measurement")
        assert conn.execute(
            "SELECT id, measurement_id FROM spore_annotations WHERE image_id = ?",
            (4990,),
        ).fetchone() == (9002, 9001)
    finally:
        conn.close()
    assert target_path.read_bytes() == b"target-working-file"
    assert original_path.read_bytes() == b"target-original-file"

    encoded_ids.clear()
    client.upload_image_calls.clear()
    assert push_photos(
        client,
        {"id": 704},
        "cloud-obs-704",
        prepare_photo_cb=prepare_only_requested,
    ) is True
    assert encoded_ids == []
    assert client.upload_image_calls == []


def test_actual_upload_when_no_remote_match_exists(tmp_path, monkeypatch, capsys):
    """With no matching remote image, bytes are uploaded and the explicit
    upload log is emitted (actual_upload=True)."""
    db_path = _create_sync_db(tmp_path)
    image_file = tmp_path / "new.jpg"
    image_file.write_bytes(b"new-bytes")

    _insert_image(
        db_path, id=9, observation_id=433, cloud_id=None, filepath=str(image_file),
        source_role="local_canonical", file_purpose="field", image_type="field", sort_order=0,
    )

    conn = sqlite3.connect(db_path)
    try:
        conn.execute("INSERT INTO observations (id, cloud_id, sync_status) VALUES (433, 'cloud-obs-433', 'dirty')")
        conn.commit()
    finally:
        conn.close()
    _patch_db_connections(monkeypatch, db_path)
    monkeypatch.setattr(cloud_sync, "is_full_resolution_original_sync_enabled", lambda: False)
    cloud_sync._set_cloud_image_storage_intent_initialized_ids(433, {9})

    client = _MemorySyncClient([])
    result = push_photos(client, {"id": 433}, "cloud-obs-433")
    output = capsys.readouterr().out

    assert result is True
    assert len(client.upload_image_calls) == 1
    assert _cloud_id(db_path, 9)  # got a fresh cloud id
    assert "uploading cloud image bytes image_id=9" in output
    assert "owed=create" in output


def _set_sync_status(db_path: Path, observation_id: int, status: str) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "UPDATE observations SET sync_status = ? WHERE id = ?",
            (status, observation_id),
        )
        conn.commit()
    finally:
        conn.close()


def _setting(db_path: Path, key: str) -> str | None:
    conn = sqlite3.connect(db_path)
    try:
        row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    finally:
        conn.close()
    return None if row is None else row[0]


def test_repair_scan_finds_nothing_stranded_when_no_microscope_image_is_checked(
    tmp_path, monkeypatch
):
    """Nothing is picked per objective: uninitialized local microscope rows
    all default unchecked, so the repair scan has no backlog to re-dirty."""
    db_path = _create_sync_db(tmp_path)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, synced_at) VALUES (?, ?, ?, ?)",
            (605, "cloud-obs-605", "synced", "2026-05-01T00:00:00Z"),
        )
        conn.commit()
    finally:
        conn.close()
    for image_id, sort_order in ((11, 0), (12, 1)):
        path = tmp_path / f"micro-{image_id}.jpg"
        path.write_bytes(b"micro")
        _insert_image(
            db_path, id=image_id, observation_id=605, cloud_id=None, filepath=str(path),
            source_role="local_canonical", file_purpose="microscope", image_type="microscope",
            sort_order=sort_order,
        )
    _patch_db_connections(monkeypatch, db_path)

    assert cloud_sync._mark_cloud_observations_dirty_for_pending_local_images(
        include_pending_local_media_uploads=True,
    ) is True
    assert _sync_status(db_path, 605) == "synced"
    assert json.loads(
        _setting(db_path, "sporely_cloud_image_storage_excluded_ids_605") or "[]"
    ) == [11, 12]


def test_repair_generation_rescues_stranded_microscope_media_once(tmp_path, monkeypatch):
    """The 604-shaped case: a `synced` observation whose desired microscope
    media never reached the cloud must be re-dirtied by the repair scan, and
    must settle once the upload lands.

    The same fixture pins the opposite direction: the excluded sibling in the
    magnification group must never re-dirty the observation, however often the
    scan runs.
    """
    db_path = _create_sync_db(tmp_path)
    keeper_file = tmp_path / "micro-keeper.jpg"
    keeper_file.write_bytes(b"micro-keeper")
    excluded_file = tmp_path / "micro-excluded.jpg"
    excluded_file.write_bytes(b"micro-excluded")

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, synced_at) VALUES (?, ?, ?, ?)",
            (604, "cloud-obs-604", "synced", "2026-05-01T00:00:00Z"),
        )
        conn.commit()
    finally:
        conn.close()

    # Two microscope rows; the user checked image 1 and left image 2
    # unchecked (nothing is picked by default since 2026-11-15).
    _insert_image(
        db_path, id=1, observation_id=604, cloud_id=None, filepath=str(keeper_file),
        source_role="local_canonical", file_purpose="microscope", image_type="microscope",
        sort_order=0,
    )
    _insert_image(
        db_path, id=2, observation_id=604, cloud_id=None, filepath=str(excluded_file),
        source_role="local_canonical", file_purpose="microscope", image_type="microscope",
        sort_order=1,
    )
    conn = sqlite3.connect(db_path)
    try:
        conn.executemany(
            "INSERT INTO settings (key, value) VALUES (?, ?)",
            [
                ("sporely_cloud_image_storage_intent_ids_604", "[1, 2]"),
                ("sporely_cloud_image_storage_excluded_ids_604", "[2]"),
            ],
        )
        conn.commit()
    finally:
        conn.close()

    _patch_db_connections(monkeypatch, db_path)

    # ── The repair generation's scan finds the stranded desired image ──────
    assert cloud_sync._mark_cloud_observations_dirty_for_pending_local_images(
        include_pending_local_media_uploads=True,
    ) is True
    assert _sync_status(db_path, 604) == "dirty", (
        "Image 1 is the initialized, checked, uploadable microscope image "
        "with cloud_id IS NULL — the repair scan must re-dirty observation 604."
    )
    assert _setting(db_path, "sporely_cloud_image_storage_intent_ids_604") == "[1, 2]"
    assert json.loads(
        _setting(db_path, "sporely_cloud_image_storage_excluded_ids_604") or "[]"
    ) == [2]

    # ── The upload lands: the scan must settle, not re-dirty forever ───────
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("UPDATE images SET cloud_id = ? WHERE id = ?", ("cloud-image-1", 1))
        conn.commit()
    finally:
        conn.close()
    _set_sync_status(db_path, 604, "synced")

    assert cloud_sync._mark_cloud_observations_dirty_for_pending_local_images(
        include_pending_local_media_uploads=True,
    ) is True
    assert _sync_status(db_path, 604) == "synced", (
        "Once the keeper carries a cloud_id, only the excluded local-only "
        "sibling remains cloud_id-null; that must not count as pending."
    )

    # A further scan must also be inert — the excluded row is not a backlog.
    assert cloud_sync._mark_cloud_observations_dirty_for_pending_local_images(
        include_pending_local_media_uploads=True,
    ) is True
    assert _sync_status(db_path, 604) == "synced"
