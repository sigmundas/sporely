import json
from tests.sync_state_helpers import migrate_sync_state  # noqa: E402
import sqlite3

import pytest

from database import models, schema
from utils import cloud_sync
from tests.sync_state_helpers import empty_child_pass  # noqa: E402
from tests.sync_state_helpers import inventory_from_reads  # noqa: E402


def _init_measurement_sync_db(tmp_path):
    db_path = tmp_path / "sporely.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cloud_id TEXT,
            sync_status TEXT,
            synced_at TEXT
        );
        CREATE TABLE images (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            observation_id INTEGER,
            cloud_id TEXT,
            filepath TEXT,
            image_type TEXT,
            sort_order INTEGER,
            created_at TEXT,
            micro_category TEXT,
            notes TEXT,
            scale_microns_per_pixel REAL,
            measure_color TEXT,
            mount_medium TEXT,
            stain TEXT,
            sample_type TEXT,
            contrast TEXT,
            objective_name TEXT,
            resample_scale_factor REAL,
            gps_source INTEGER,
            crop_mode TEXT,
            ai_crop_x1 REAL,
            ai_crop_y1 REAL,
            ai_crop_x2 REAL,
            ai_crop_y2 REAL,
            ai_crop_source_w INTEGER,
            ai_crop_source_h INTEGER,
            ai_crop_is_custom INTEGER
        );
        CREATE TABLE spore_measurements (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            image_id INTEGER,
            cloud_id TEXT,
            desktop_id INTEGER,
            length_um REAL,
            width_um REAL,
            measurement_type TEXT,
            gallery_rotation INTEGER,
            p1_x REAL,
            p1_y REAL,
            p2_x REAL,
            p2_y REAL,
            p3_x REAL,
            p3_y REAL,
            p4_x REAL,
            p4_y REAL,
            measured_at TEXT,
            notes TEXT,
            sync_key TEXT
        );
        """
    )
    schema._ensure_image_tombstones_table(conn.cursor())
    migrate_sync_state(conn)
    conn.commit()
    conn.close()
    return db_path


def _insert_image(db_path, **kwargs):
    conn = sqlite3.connect(db_path)
    try:
        columns = list(kwargs.keys())
        placeholders = ", ".join("?" for _ in columns)
        conn.execute(
            f"INSERT INTO images ({', '.join(columns)}) VALUES ({placeholders})",
            [kwargs[column] for column in columns],
        )
        conn.commit()
    finally:
        conn.close()


def _insert_measurement(db_path, **kwargs):
    conn = sqlite3.connect(db_path)
    try:
        columns = list(kwargs.keys())
        placeholders = ", ".join("?" for _ in columns)
        conn.execute(
            f"INSERT INTO spore_measurements ({', '.join(columns)}) VALUES ({placeholders})",
            [kwargs[column] for column in columns],
        )
        conn.commit()
    finally:
        conn.close()


def _patch_test_db_connections(monkeypatch, db_path):
    monkeypatch.setattr(cloud_sync, "get_connection", lambda: sqlite3.connect(db_path))
    monkeypatch.setattr(models, "get_connection", lambda: sqlite3.connect(db_path))


def test_create_local_from_remote_imports_measurements_from_cloud_anchored_image(monkeypatch, tmp_path):
    db_path = _init_measurement_sync_db(tmp_path)
    call_order = []
    desktop_id_calls = []
    image_file = tmp_path / "derived" / "cloud-image-1.jpg"
    image_file.parent.mkdir(parents=True, exist_ok=True)
    image_file.write_bytes(b"field image")

    class DummyClient:
        def get_observation_child_inventory(self, cloud_id):
            # The new observation's one coherent child read (R2a).
            return {"observation": dict(remote), "complete": True, "images": remote_images,
                    "measurements": remote_measurements}

        def set_measurement_desktop_id(self, cloud_measurement_id, desktop_id):
            desktop_id_calls.append((cloud_measurement_id, desktop_id))

    def fake_create_observation(**kwargs):
        conn = sqlite3.connect(db_path)
        try:
            conn.execute("INSERT INTO observations DEFAULT VALUES")
            local_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
            conn.commit()
            return local_id
        finally:
            conn.close()

    def fake_insert_cloud_photo(client, local_id, remote_image, **_kwargs):
        call_order.append("images")
        _insert_image(
            db_path,
            id=7,
            observation_id=local_id,
            cloud_id="cloud-image-1",
            filepath=str(image_file),
            image_type="field",
            sort_order=0,
            created_at="2026-05-01T10:00:00Z",
            scale_microns_per_pixel=None,
        )
        return 7

    _patch_test_db_connections(monkeypatch, db_path)
    monkeypatch.setattr(cloud_sync.ObservationDB, "create_observation", fake_create_observation)
    monkeypatch.setattr(cloud_sync, "insert_cloud_photo", fake_insert_cloud_photo)
    # (The minimal schema has no media signature columns.)
    monkeypatch.setattr(cloud_sync, "acknowledge_child_media", lambda *a, **k: 0)

    remote = {
        "id": "cloud-obs-1",
        "date": "2026-05-01",
        "interesting_comment": True,
    }
    remote_images = [
        {
            "id": "cloud-image-1",
            "observation_id": "cloud-obs-1",
            "image_type": "field",
            "storage_path": "user/cloud-obs-1/cloud-image-1.jpg",
            "sort_order": 0,
        }
    ]
    remote_measurements = [
        {
            "id": "cloud-measurement-1",
            "desktop_id": None,
            "image_id": "cloud-image-1",
            "length_um": 12.5,
            "width_um": 7.5,
            "measurement_type": "manual",
            "gallery_rotation": 90,
            "p1_x": 1.1,
            "p1_y": 2.2,
            "p2_x": 3.3,
            "p2_y": 4.4,
            "p3_x": 5.5,
            "p3_y": 6.6,
            "p4_x": 7.7,
            "p4_y": 8.8,
            "measured_at": "2026-05-01T12:00:00Z",
            "notes": "cloud note",
        }
    ]

    local_id = cloud_sync._create_local_from_remote(
        remote,
        client=DummyClient(),
        
        
    )

    conn = sqlite3.connect(db_path)
    try:
        observation = conn.execute(
            "SELECT cloud_id, sync_status, synced_at FROM observations WHERE id = ?",
            (local_id,),
        ).fetchone()
        image = conn.execute(
            "SELECT id, cloud_id, filepath, scale_microns_per_pixel FROM images WHERE observation_id = ?",
            (local_id,),
        ).fetchone()
        measurement = conn.execute(
            """
            SELECT image_id, cloud_id, desktop_id, length_um, width_um, measurement_type,
                   gallery_rotation, p1_x, p1_y, p2_x, p2_y, p3_x, p3_y, p4_x, p4_y,
                   measured_at, notes
            FROM spore_measurements
            WHERE image_id = ?
            """,
            (7,),
        ).fetchone()
    finally:
        conn.close()

    assert local_id == 1
    assert call_order == ["images"]
    assert observation[0] == "cloud-obs-1"
    assert observation[1] == "synced"
    assert image == (7, "cloud-image-1", str(image_file), None)
    assert measurement == (
        7,
        "cloud-measurement-1",
        None,
        12.5,
        7.5,
        "manual",
        90,
        1.1,
        2.2,
        3.3,
        4.4,
        5.5,
        6.6,
        7.7,
        8.8,
        "2026-05-01T12:00:00Z",
        None,
    )
    # Pull never writes an identity onto a cloud row (per-record sync keys).
    assert desktop_id_calls == []


def test_clear_observation_dirty_keeps_local_measurement_changes(monkeypatch, tmp_path):
    db_path = _init_measurement_sync_db(tmp_path)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, synced_at) VALUES (?, ?, ?, ?)",
            (1, "cloud-obs-5", "dirty", None),
        )
        conn.commit()
    finally:
        conn.close()

    _insert_image(
        db_path,
        id=15,
        observation_id=1,
        cloud_id="cloud-image-5",
        filepath="/local/image-5.jpg",
        image_type="field",
        sort_order=0,
        created_at="2026-05-05T10:00:00Z",
        scale_microns_per_pixel=0.5,
    )
    _insert_measurement(
        db_path,
        id=35,
        image_id=15,
        cloud_id="cloud-measurement-5",
        desktop_id=35,
        length_um=11.0,
        width_um=5.0,
        measurement_type="manual",
        gallery_rotation=0,
        p1_x=1.0,
        p1_y=2.0,
        p2_x=3.0,
        p2_y=4.0,
        p3_x=5.0,
        p3_y=6.0,
        p4_x=7.0,
        p4_y=8.0,
        measured_at="2026-05-05T12:00:00Z",
        notes="edited locally",
    )

    _patch_test_db_connections(monkeypatch, db_path)
    monkeypatch.setattr(
        cloud_sync,
        "_load_cloud_observation_snapshot",
        lambda cloud_id: json.dumps(
            {
                "observation": {"id": "cloud-obs-5"},
                "images": [
                    {
                        "id": "cloud-image-5",
                        "desktop_id": 15,
                        "sort_order": 0,
                        "image_type": "field",
                    }
                ],
                "measurements": [
                    {
                        "id": "cloud-measurement-5",
                        "desktop_id": 35,
                        "image_id": "cloud-image-5",
                        "length_um": 10.0,
                        "width_um": 5.0,
                        "measurement_type": "manual",
                        "gallery_rotation": 0,
                        "p1_x": 1.0,
                        "p1_y": 2.0,
                        "p2_x": 3.0,
                        "p2_y": 4.0,
                        "p3_x": 5.0,
                        "p3_y": 6.0,
                        "p4_x": 7.0,
                        "p4_y": 8.0,
                        "measured_at": "2026-05-05T12:00:00Z",
                    }
                ],
            },
            sort_keys=True,
        ),
    )
    monkeypatch.setattr(cloud_sync, "_load_local_cloud_media_signature", lambda *args, **kwargs: "sig")
    monkeypatch.setattr(cloud_sync, "_local_cloud_media_signature", lambda *args, **kwargs: "sig")
    monkeypatch.setattr(cloud_sync, "_store_local_media_signature_if_equivalent", lambda *args, **kwargs: None)

    # B2 removed the "no real changes" stamp (deletion item 2); the change
    # check it used still sees the measurement difference.
    local_obs = cloud_sync.ObservationDB.get_observation(1)
    assert cloud_sync._local_has_real_changes_since_snapshot(local_obs, "cloud-obs-5") is True


def test_matching_measurements_are_no_local_change(monkeypatch, tmp_path):
    db_path = _init_measurement_sync_db(tmp_path)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, synced_at) VALUES (?, ?, ?, ?)",
            (1, "cloud-obs-6", "dirty", None),
        )
        conn.commit()
    finally:
        conn.close()

    _insert_image(
        db_path,
        id=16,
        observation_id=1,
        cloud_id="cloud-image-6",
        filepath="/local/image-6.jpg",
        image_type="field",
        sort_order=0,
        created_at="2026-05-06T10:00:00Z",
        scale_microns_per_pixel=0.5,
    )
    _insert_measurement(
        db_path,
        id=36,
        image_id=16,
        cloud_id="cloud-measurement-6",
        desktop_id=36,
        length_um=11.0,
        width_um=5.0,
        measurement_type="manual",
        gallery_rotation=0,
        p1_x=1.0,
        p1_y=2.0,
        p2_x=3.0,
        p2_y=4.0,
        p3_x=5.0,
        p3_y=6.0,
        p4_x=7.0,
        p4_y=8.0,
        measured_at="2026-05-06T12:00:00Z",
    )

    remote_observation = {
        "id": "cloud-obs-6",
    }
    remote_image = {
        "id": "cloud-image-6",
        "observation_id": "cloud-obs-6",
        "image_type": "field",
        "sort_order": 0,
    }
    remote_measurement = {
        "id": "cloud-measurement-6",
        "desktop_id": 36,
        "image_id": "cloud-image-6",
        "length_um": 11.0,
        "width_um": 5.0,
        "measurement_type": "manual",
        "gallery_rotation": 0,
        "p1_x": 1.0,
        "p1_y": 2.0,
        "p2_x": 3.0,
        "p2_y": 4.0,
        "p3_x": 5.0,
        "p3_y": 6.0,
        "p4_x": 7.0,
        "p4_y": 8.0,
        "measured_at": "2026-05-06T12:00:00Z",
    }
    snapshot_json = cloud_sync._cloud_observation_snapshot(
        remote_observation,
        [remote_image],
        [remote_measurement],
    )

    _patch_test_db_connections(monkeypatch, db_path)
    monkeypatch.setattr(cloud_sync, "_load_cloud_observation_snapshot", lambda cloud_id: snapshot_json)
    monkeypatch.setattr(cloud_sync, "_load_local_cloud_media_signature", lambda *args, **kwargs: "sig")
    monkeypatch.setattr(cloud_sync, "_local_cloud_media_signature", lambda *args, **kwargs: "sig")
    monkeypatch.setattr(cloud_sync, "_store_local_media_signature_if_equivalent", lambda *args, **kwargs: None)

    # B2 removed the "no real changes" stamp (deletion item 2); the change
    # check it used reads matching measurements as no change.
    local_obs = cloud_sync.ObservationDB.get_observation(1)
    assert cloud_sync._local_has_real_changes_since_snapshot(local_obs, "cloud-obs-6") is False


def test_measurement_push_diff_fields_normalize_semantic_equivalents():
    local_row = {
        "id": 36,
        "cloud_id": "cloud-measurement-6",
        "image_cloud_id": "cloud-image-6",
        "length_um": "11.0000000001",
        "width_um": "5.0",
        "measurement_type": " Manual ",
        "gallery_rotation": "",
        "p1_x": "1.0",
        "p1_y": "2.0",
        "p2_x": "3.0",
        "p2_y": "4.0",
        "p3_x": "5.0",
        "p3_y": "6.0",
        "p4_x": "7.0",
        "p4_y": "8.0",
        "measured_at": "2026-05-06 12:00:00+00:00",
    }
    remote_row = {
        "id": "cloud-measurement-6",
        "desktop_id": 36,
        "image_id": "cloud-image-6",
        "length_um": 11.0,
        "width_um": "5",
        "measurement_type": "manual",
        "gallery_rotation": 0,
        "p1_x": 1.0,
        "p1_y": 2.0,
        "p2_x": 3.0,
        "p2_y": 4.0,
        "p3_x": 5.0,
        "p3_y": 6.0,
        "p4_x": 7.0,
        "p4_y": 8.0,
        "measured_at": "2026-05-06T12:00:00Z",
    }

    assert cloud_sync._measurement_payloads_match(
        local_row,
        remote_row,
        cloud_image_id="cloud-image-6",
    )
    assert cloud_sync._measurement_push_diff_fields(
        local_row,
        remote_row,
        cloud_image_id="cloud-image-6",
    ) == []


@pytest.mark.parametrize(
    ("field", "local_value", "remote_value"),
    [
        ("length_um", 10.0, 11.0),
        ("width_um", 5.0, 6.0),
        ("p1_x", 1.0, 1.25),
        ("measurement_type", "manual", "automatic"),
        ("measured_at", "2026-05-06T12:00:00Z", "2026-05-06T12:01:00Z"),
    ],
)
def test_measurement_push_diff_fields_reports_real_changes(field, local_value, remote_value):
    local_row = {
        "id": 36,
        "cloud_id": "cloud-measurement-6",
        "image_cloud_id": "cloud-image-6",
        "length_um": 11.0,
        "width_um": 5.0,
        "measurement_type": "manual",
        "gallery_rotation": 0,
        "p1_x": 1.0,
        "p1_y": 2.0,
        "p2_x": 3.0,
        "p2_y": 4.0,
        "p3_x": 5.0,
        "p3_y": 6.0,
        "p4_x": 7.0,
        "p4_y": 8.0,
        "measured_at": "2026-05-06T12:00:00Z",
    }
    remote_row = {
        "id": "cloud-measurement-6",
        "desktop_id": 36,
        "image_id": "cloud-image-6",
        "length_um": 11.0,
        "width_um": 5.0,
        "measurement_type": "manual",
        "gallery_rotation": 0,
        "p1_x": 1.0,
        "p1_y": 2.0,
        "p2_x": 3.0,
        "p2_y": 4.0,
        "p3_x": 5.0,
        "p3_y": 6.0,
        "p4_x": 7.0,
        "p4_y": 8.0,
        "measured_at": "2026-05-06T12:00:00Z",
    }
    local_row[field] = local_value
    remote_row[field] = remote_value

    assert cloud_sync._measurement_push_diff_fields(
        local_row,
        remote_row,
        cloud_image_id="cloud-image-6",
    ) == [field]


def test_push_measurement_never_patches_a_measurement_outside_a_linked_observation(capsys):
    """S4b: a linked measurement is written only by its per-row decision under
    an operation record; one whose observation is not linked locally is held,
    never PATCHed blindly by id (the removed ``measurement.update`` path)."""
    client = cloud_sync.SporelyCloudClient("token", "user-123")
    client._measurement_supports_media_keys = lambda: False

    patched_payloads = []

    def fake_patch(path, payload, **_write_kw):
        patched_payloads.append((path, dict(payload)))

    monkeypatch = pytest.MonkeyPatch()
    try:
        monkeypatch.setattr(client, "_patch", fake_patch)
        meas = {
            "id": 36,
            "cloud_id": "cloud-measurement-6",
            "image_id": 16,
            "length_um": 10.0,
            "width_um": 5.0,
            "measurement_type": "manual",
            "gallery_rotation": 0,
            "p1_x": 1.0,
            "p1_y": 2.0,
            "p2_x": 3.0,
            "p2_y": 4.0,
            "p3_x": 5.0,
            "p3_y": 6.0,
            "p4_x": 7.0,
            "p4_y": 8.0,
            "measured_at": "2026-05-06T12:00:00Z",
        }
        remote_measurement_cache = {
            "cloud:cloud-measurement-6": {
                "id": "cloud-measurement-6",
                "desktop_id": 36,
                "image_id": "cloud-image-6",
                "length_um": 11.0,
                "width_um": 5.0,
                "measurement_type": "manual",
                "gallery_rotation": 0,
                "p1_x": 1.0,
                "p1_y": 2.0,
                "p2_x": 3.0,
                "p2_y": 4.0,
                "p3_x": 5.0,
                "p3_y": 6.0,
                "p4_x": 7.0,
                "p4_y": 8.0,
                "measured_at": "2026-05-06T12:00:00Z",
            }
        }

        with pytest.raises(cloud_sync.ChildOpHeld):
            client.push_measurement(
                meas,
                "cloud-image-6",
                remote_measurement_cache=remote_measurement_cache,
            )
    finally:
        monkeypatch.undo()

    assert patched_payloads == []

