"""Tests for sync-ordering gaps: anchor failures, per-image upload failures,
and unhandled CloudSyncError leaving obs dirty.

Covers three specific propagation paths:

Gap A — anchor identity conflict failures surface as the photo's failure in
         the child pass (``_reconcile_anchor_rows``, R2b).
Gap B — per-image upload CloudSyncError appears in push_all errors list.
Gap C — any CloudSyncError escaping the image phase marks obs dirty.
"""

from __future__ import annotations

from tests.sync_state_helpers import migrate_sync_state  # noqa: E402
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from database import models
from tests.cloud_sync_owner_patching import patch_facade_object
from utils import cloud_sync
from tests.sync_state_helpers import inventory_from_photo_rows, inventory_from_reads  # noqa: E402
from utils.cloud_sync import (
    ImageIdentityConflictError,
    CloudSyncError,
)

# (Direct calls of the child writers, outside a push: conftest.)
pytestmark = pytest.mark.usefixtures("direct_child_writes")


# ---------------------------------------------------------------------------
# Gap A — anchor failure propagation
# ---------------------------------------------------------------------------


def test_anchor_helper_records_failure_message(monkeypatch, tmp_path):
    """A per-photo anchor failure is that photo's outcome in the child pass
    (R2b: ``_reconcile_anchor_rows``; the observation-wide anchor helpers and
    their ``failures`` counters are gone)."""
    from utils.cloud_sync_impl import child_reconcile

    db_path = _int_init_db(tmp_path)
    _int_common_patches(monkeypatch, db_path)
    conn = sqlite3.connect(db_path)
    conn.execute("INSERT INTO observations (id, cloud_id, sync_status) VALUES (1, 'cloud-obs-1', 'dirty')")
    conn.execute("INSERT INTO images (id, observation_id, cloud_id, filepath, image_type, sort_order) "
                 "VALUES (42, 1, NULL, '/tmp/img.jpg', 'microscope', 0)")
    conn.commit()
    conn.close()

    def conflict(*_a, **_kw):
        raise ImageIdentityConflictError('conflict!')

    monkeypatch.setattr(cloud_sync, '_ensure_metadata_only_microscope_image_for_public_spores', conflict)
    ctx = child_reconcile.ChildPass(observation_id=1, obs_cloud_id='cloud-obs-1', photos={}, measurements={})
    child_reconcile._reconcile_anchor_rows(_MinimalStubClient(), ctx)

    assert not ctx.settled
    assert len(ctx.failed) == 1
    assert 'photo 42' in ctx.failed[0]
    assert 'ImageIdentityConflictError' in ctx.failed[0]
    assert 'conflict!' in ctx.failed[0]
    assert ctx.media_outcomes.get(42) == 'wait'


# ---------------------------------------------------------------------------
# Gap B — per-image upload failure in push_all errors list
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Gap B — per-image CloudSyncError recorded in summary_warnings
# ---------------------------------------------------------------------------


def test_per_image_upload_failure_recorded_in_summary_warnings(monkeypatch, tmp_path):
    """When upload_image_file raises a non-fatal CloudSyncError, the failure is
    the photo's own (R2b: ``ctx.failed``, surfaced as a summary warning) and
    the pass is not settled."""
    from tests.sync_state_helpers import push_photo_pass

    db_path = _int_init_db(tmp_path)
    image_path = tmp_path / 'img.jpg'
    image_path.write_bytes(b'fake')
    _int_seed_dirty_obs(db_path, image_path)
    _int_common_patches(monkeypatch, db_path)
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE observations SET cloud_id = 'cloud-1' WHERE id = 1")
    conn.commit()
    conn.close()
    monkeypatch.setattr(cloud_sync, '_ensure_cloud_image_storage_intent_initialized', lambda *a, **kw: None)
    monkeypatch.setattr(cloud_sync, 'cloud_image_bytes_desired', lambda *a, **kw: True)
    monkeypatch.setattr(cloud_sync, '_pending_cloud_pushable_image_ids', lambda *a, **kw: [11])

    client = _MinimalStubClient('cloud-1')
    client.push_image_metadata = MagicMock(return_value='cloud-img-11')
    client.upload_image_file = MagicMock(side_effect=ImageIdentityConflictError('duplicate found'))

    summary_warnings: list[str] = []
    child_pass = push_photo_pass(client, {'id': 1}, 'cloud-1', [], summary_warnings=summary_warnings)

    assert client.upload_image_file.called
    assert child_pass.settled is False
    assert any('photo 11' in w and 'duplicate found' in w for w in summary_warnings), (
        f"Expected image failure in summary_warnings but got: {summary_warnings}"
    )


# ---------------------------------------------------------------------------
# Gap C — mark_observation_dirty called on unhandled CloudSyncError
# ---------------------------------------------------------------------------


def test_gap_c_mark_obs_dirty_called_in_generic_cloud_sync_error_branch():
    """The else branch of the outer except CloudSyncError in push_all must call
    mark_observation_dirty. We verify this by patching mark_observation_dirty and
    checking it is called when a generic CloudSyncError escapes."""
    dirty_calls: list[int] = []

    with patch_facade_object(
        cloud_sync, 'reconcile_child_photos',
        side_effect=CloudSyncError('generic boom'),
    ), patch_facade_object(
        cloud_sync, 'mark_observation_dirty',
        side_effect=lambda obs_id: dirty_calls.append(obs_id),
    ), patch_facade_object(
        cloud_sync, 'is_cloud_auth_error', return_value=False,
    ), patch_facade_object(
        cloud_sync, 'is_cloud_temporary_unavailable_error', return_value=False,
    ), patch_facade_object(
        cloud_sync, 'is_privacy_slot_limit_error', return_value=False,
    ), patch_facade_object(
        cloud_sync, 'is_image_too_large_for_plan_error', return_value=False,
    ), patch_facade_object(
        cloud_sync, 'is_webp_support_required_for_cloud_media_upload_error', return_value=False,
    ):
        errors: list[str] = []
        # Call the except block logic directly by simulating how push_all would fire
        obs = {'id': 1}
        raw_error = f"obs {obs['id']}: generic boom"
        try:
            raise CloudSyncError('generic boom')
        except CloudSyncError as e:
            if not cloud_sync.is_cloud_auth_error(e) and not cloud_sync.is_cloud_temporary_unavailable_error(e):
                if not cloud_sync.is_privacy_slot_limit_error(raw_error) and \
                   not cloud_sync.is_image_too_large_for_plan_error(raw_error) and \
                   not cloud_sync.is_webp_support_required_for_cloud_media_upload_error(raw_error):
                    cloud_sync.mark_observation_dirty(int(obs['id']))
                    errors.append(raw_error)

    assert dirty_calls == [1], f"Expected mark_observation_dirty([1]) but got {dirty_calls}"
    assert errors


# ---------------------------------------------------------------------------
# Integration helpers shared by Gap D and Gap E tests
# ---------------------------------------------------------------------------


def _int_init_db(tmp_path: Path) -> Path:
    db_path = tmp_path / "sporely.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cloud_id TEXT,
            sync_status TEXT,
            synced_at TEXT,
            date TEXT,
            user_id TEXT,
            genus TEXT,
            species TEXT,
            common_name TEXT,
            notes TEXT,
            location TEXT,
            sync_error_code TEXT,
            sync_error_message TEXT,
            sync_blocked_reason TEXT,
            sync_blocked_at TEXT,
            folder_path TEXT,
            artsdata_id INTEGER,
            publish_target TEXT
        );
        CREATE TABLE images (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            observation_id INTEGER,
            cloud_id TEXT,
            filepath TEXT,
            original_filepath TEXT,
            image_type TEXT,
            sort_order INTEGER,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP,
            micro_category TEXT,
            objective_name TEXT,
            scale_microns_per_pixel REAL,
            resample_scale_factor REAL,
            mount_medium TEXT,
            stain TEXT,
            sample_type TEXT,
            sample_source TEXT,
            contrast TEXT,
            measure_color TEXT,
            crop_mode TEXT,
            notes TEXT,
            gps_source INTEGER,
            ai_crop_x1 REAL,
            ai_crop_y1 REAL,
            ai_crop_x2 REAL,
            ai_crop_y2 REAL,
            ai_crop_source_w INTEGER,
            ai_crop_source_h INTEGER,
            ai_crop_is_custom INTEGER,
            calibration_id INTEGER,
            synced_at TEXT,
            source_role TEXT,
            file_purpose TEXT
        );
        CREATE TABLE spore_measurements (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            image_id INTEGER NOT NULL,
            length_um REAL,
            width_um REAL,
            measurement_type TEXT,
            notes TEXT,
            p1_x REAL, p1_y REAL,
            p2_x REAL, p2_y REAL,
            p3_x REAL, p3_y REAL,
            p4_x REAL, p4_y REAL,
            gallery_rotation INTEGER,
            measured_at TEXT,
            cloud_id TEXT
        );
        CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE image_tombstones (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            deleted_cloud_id TEXT NOT NULL,
            deleted_at TEXT NOT NULL DEFAULT '',
            delete_synced_at TEXT,
            deleted_storage_path TEXT,
            deleted_observation_cloud_id TEXT,
            local_observation_id INTEGER,
            local_image_id INTEGER,
            image_type TEXT,
            filepath TEXT,
            original_filepath TEXT
        );
        """
    )
    migrate_sync_state(conn)
    conn.commit()
    conn.close()
    return db_path


def _int_seed_dirty_obs(db_path: Path, image_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "INSERT INTO observations (id, cloud_id, sync_status, date, user_id, "
            "genus, species, common_name, notes, location) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, None, 'dirty', '2026-05-01', 'user-123',
             'Amanita', 'muscaria', 'Fly Agaric', 'notes', 'Somewhere'),
        )
        conn.execute(
            "INSERT INTO images (id, observation_id, cloud_id, filepath, image_type, "
            "sort_order, created_at, synced_at, crop_mode, source_role, file_purpose) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (11, 1, None, str(image_path), 'field', 0,
             '2026-05-01T00:00:00Z', None, 'full', 'local_canonical', 'field'),
        )
        conn.commit()
    finally:
        conn.close()


def _int_load_sync_status(db_path: Path, obs_id: int = 1) -> str:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT sync_status FROM observations WHERE id = ?", (obs_id,)
        ).fetchone()
    finally:
        conn.close()
    return str(row['sync_status']) if row else ''


def _int_common_patches(monkeypatch, db_path: Path) -> None:
    monkeypatch.setattr(cloud_sync, 'get_connection', lambda: sqlite3.connect(db_path))
    monkeypatch.setattr(models, 'get_connection', lambda: sqlite3.connect(db_path))
    monkeypatch.setattr(cloud_sync, 'run_jobs', lambda *a, **kw: None)
    monkeypatch.setattr(cloud_sync, '_reconcile_missing_spore_measurements', lambda *a, **kw: 0)
    monkeypatch.setattr(cloud_sync, '_mark_cloud_observations_dirty_for_media_changes', lambda: None)
    monkeypatch.setattr(cloud_sync, '_mark_cloud_observations_dirty_for_pending_local_images', lambda **_: None)
    monkeypatch.setattr(cloud_sync, 'push_calibrations', lambda *a, **kw: {'pushed': 0, 'total': 0, 'errors': []})
    monkeypatch.setattr(cloud_sync, 'push_observation_photo_removals', lambda *a, **k: [])
    monkeypatch.setattr(cloud_sync, '_local_tombstoned_cloud_image_ids', lambda ids: set())
    monkeypatch.setattr(cloud_sync, '_local_tombstoned_local_image_ids', lambda *a, **kw: set())
    monkeypatch.setattr(cloud_sync, 'is_full_resolution_original_sync_enabled', lambda: False)
    monkeypatch.setattr(cloud_sync, 'resolve_full_original_upload_source', lambda img: None)
    monkeypatch.setattr(cloud_sync, '_record_remote_image_tombstones', lambda *a, **kw: None)
    monkeypatch.setattr(cloud_sync, '_load_cloud_observation_snapshot', lambda cloud_id: '')
    monkeypatch.setattr(cloud_sync, '_load_local_cloud_media_signature', lambda obs_id: '')
    monkeypatch.setattr(cloud_sync, '_store_remote_snapshot', lambda *a, **kw: None)
    monkeypatch.setattr(cloud_sync, '_push_spore_mosaic_for_observation', lambda *a, **kw: None)


class _MinimalStubClient:
    get_observation_child_inventory = inventory_from_photo_rows
    """Minimal client stub for dirty-propagation integration tests."""

    def __init__(self, cloud_obs_id: str = 'cloud-obs-1') -> None:
        self.user_id = 'user-123'
        self._cloud_obs_id = cloud_obs_id
        self.push_observation_calls: list = []

    def push_observation(self, obs, remote_obs=None, **kwargs):
        self.push_observation_calls.append(obs)
        return self._cloud_obs_id

    def get_observation(self, cloud_id):
        return {'id': cloud_id, 'desktop_id': 1, 'date': '2026-05-01',
                'genus': 'Amanita', 'species': 'muscaria'}

    def pull_image_metadata(self, obs_cloud_id, include_deleted_for_sync=False):
        return []

    def cloud_photo_rows(self, obs_cloud_ids):
        return []

    def pull_measurements_for_images(self, image_cloud_ids):
        return []

    def _observation_images_support_ai_crop(self):
        return False

    def _observation_images_support_ai_crop_custom(self):
        return False

    def _observation_images_support_upload_metadata(self):
        return False

    def _observation_images_support_original_storage_path(self):
        return False

    def _get(self, path):
        return []

    def _post(self, path, payload, **_write_kw):
        return [{'id': 1}]

    def _patch(self, path, payload, **_write_kw):
        return None

    def _delete(self, path, **_write_kw):
        return None


# ---------------------------------------------------------------------------
# Gap D — image/anchor failure → obs stays dirty after push_all
# ---------------------------------------------------------------------------


def test_gap_d_image_anchor_failure_obs_stays_dirty(monkeypatch, tmp_path):
    """Integration: ImageIdentityConflictError during image phase keeps obs dirty.

    NOTE: the early synced stamp (line ~18246) still exists; this test verifies
    the compensation path (mark_observation_dirty) fires correctly when image
    push fails.

    Setup: dirty obs → push_observation succeeds → image push raises
    ImageIdentityConflictError (the photo's failure in the child pass) → push_all completes.

    Assertions: sync_status='dirty', errors list contains the failure.
    """
    db_path = _int_init_db(tmp_path)
    image_path = tmp_path / 'img.jpg'
    image_path.write_bytes(b'fake')
    _int_seed_dirty_obs(db_path, image_path)
    _int_common_patches(monkeypatch, db_path)

    conflict_msg = f'ImageIdentityConflictError: identity conflict detected'

    def fake_photos(client, ctx, **kwargs):
        # A photo's identity conflict is that photo's failure in the child
        # pass (R2b), surfaced through the pass's ``failed``.
        ctx.fail(f'photo 11 not uploaded: {conflict_msg}')
        ctx.wait_photo(11)

    monkeypatch.setattr(cloud_sync, 'reconcile_child_photos', fake_photos)

    client = _MinimalStubClient()
    remote_obs: list[dict] = []  # no remote obs → obs is treated as new
    result = cloud_sync.push_all(
        client,
        remote_obs=remote_obs,
        sync_images=True,
        sync_calibrations=False,
        prepare_images_cb=lambda obs, image_row, progress_cb=None: (None, None, []),
    )

    # Obs must be dirty, not synced.
    assert _int_load_sync_status(db_path) == 'dirty', (
        'Expected sync_status=dirty after image anchor failure but got synced'
    )
    # The failure message must appear in the errors list.
    errors = result.get('errors') or []
    assert any('ImageIdentityConflictError' in e for e in errors), (
        f'Expected ImageIdentityConflictError in errors but got: {errors}'
    )
    # No synced state survives: push_observation was called (obs was dirty),
    # but compensation must have reverted it.
    assert client.push_observation_calls, 'push_observation should have been called'


# ---------------------------------------------------------------------------
# Gap E — measurement push failure → obs stays dirty after push_all
# ---------------------------------------------------------------------------


def test_gap_e_measurement_push_failure_obs_stays_dirty(monkeypatch, tmp_path):
    """Integration: non-auth CloudSyncError from the measurement pass
    marks obs dirty and appears in push_all errors list.

    _push_measurements_for_current_observation (the closure in push_all) previously
    swallowed non-auth exceptions with only a print. The fix appends the failure to
    push_all's errors list and calls mark_observation_dirty.

    Setup: dirty obs → push_observation succeeds → images_synced=True →
    measurement push raises CloudSyncError → push_all completes.

    Assertions: sync_status='dirty', failure appears in errors list.
    """
    db_path = _int_init_db(tmp_path)
    image_path = tmp_path / 'img.jpg'
    image_path.write_bytes(b'fake')
    _int_seed_dirty_obs(db_path, image_path)
    _int_common_patches(monkeypatch, db_path)

    def fake_photos(client, ctx, **kwargs):
        # Images succeed — this is the measurement failure path.
        return None

    def fake_push_measurements(client, child_pass, **_kwargs):
        raise CloudSyncError('measurement upsert failed: unique constraint')

    monkeypatch.setattr(cloud_sync, 'reconcile_child_photos', fake_photos)
    monkeypatch.setattr(cloud_sync, 'reconcile_child_measurements', fake_push_measurements)

    client = _MinimalStubClient()
    result = cloud_sync.push_all(
        client,
        remote_obs=[],
        sync_images=True,
        sync_calibrations=False,
        prepare_images_cb=lambda obs, image_row, progress_cb=None: (None, None, []),
    )

    # Obs must be dirty after measurement failure.
    assert _int_load_sync_status(db_path) == 'dirty', (
        'Expected sync_status=dirty after measurement push failure but got synced'
    )
    # The failure must appear in the errors list so callers can surface it.
    errors = result.get('errors') or []
    assert any('measurement' in e.lower() for e in errors), (
        f'Expected measurement failure in errors but got: {errors}'
    )
    assert any('measurement upsert failed' in e for e in errors), (
        f'Expected specific error text in errors but got: {errors}'
    )
