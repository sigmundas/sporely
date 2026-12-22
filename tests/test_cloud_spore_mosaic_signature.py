"""Tests for the sync-time mosaic signature.

The signature is a compact hash over the set of local inputs that
determine both the rendered mosaic bytes and the remote tile manifest.
It lets normal sync skip the expensive Pillow / WebP / R2 / tile-rewrite
work when nothing that matters has changed.

These tests focus on:

* `_local_spore_mosaic_signature` — determinism + input coverage.
* `_push_spore_mosaic_for_observation` — signature skip vs rebuild
  decisions, plus signature persistence on success only.
* `sync_all`-level metadata-anchor wiring (public vs private, error
  isolation).
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from utils import cloud_sync
from utils.cloud_spore_mosaic import MOSAIC_PIPELINE_VERSION


# ── DB fixture ──────────────────────────────────────────────────────────────


def _init_signature_db(tmp_path: Path) -> Path:
    """Minimal schema with just the columns the pusher touches. Mirrors the
    other pusher tests but adds `mosaic_signature` so the pusher can
    persist and read it back."""
    db_path = tmp_path / "sporely_sig.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cloud_id TEXT,
            spore_data_visibility TEXT,
            mosaic_signature TEXT
        );
        CREATE TABLE images (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            observation_id INTEGER,
            filepath TEXT,
            cloud_id TEXT,
            image_type TEXT,
            scale_microns_per_pixel REAL,
            resample_scale_factor REAL
        );
        CREATE TABLE spore_measurements (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            image_id INTEGER,
            cloud_id TEXT,
            length_um REAL,
            width_um REAL,
            measurement_type TEXT,
            gallery_rotation INTEGER,
            p1_x REAL, p1_y REAL,
            p2_x REAL, p2_y REAL,
            p3_x REAL, p3_y REAL,
            p4_x REAL, p4_y REAL
        );
        """
    )
    conn.commit()
    conn.close()
    return db_path


def _insert_obs(db_path: Path, **kw) -> int:
    kw.setdefault('spore_data_visibility', 'public')
    conn = sqlite3.connect(db_path)
    try:
        cols = list(kw.keys())
        cur = conn.execute(
            f"INSERT INTO observations ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
            [kw[c] for c in cols],
        )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


def _insert_image(db_path: Path, **kw) -> int:
    conn = sqlite3.connect(db_path)
    try:
        cols = list(kw.keys())
        cur = conn.execute(
            f"INSERT INTO images ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
            [kw[c] for c in cols],
        )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


def _insert_meas(db_path: Path, **kw) -> int:
    conn = sqlite3.connect(db_path)
    try:
        cols = list(kw.keys())
        cur = conn.execute(
            f"INSERT INTO spore_measurements ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
            [kw[c] for c in cols],
        )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


def _read_signature(db_path: Path, obs_id: int) -> str | None:
    conn = sqlite3.connect(db_path)
    try:
        row = conn.execute(
            'SELECT mosaic_signature FROM observations WHERE id = ?',
            (obs_id,),
        ).fetchone()
    finally:
        conn.close()
    return None if row is None else row[0]


@pytest.fixture
def db(tmp_path, monkeypatch):
    db_path = _init_signature_db(tmp_path)
    monkeypatch.setattr(cloud_sync, 'get_connection', lambda: sqlite3.connect(db_path))
    # Prevent get_images_dir()-> user dir hits during signature resolution.
    monkeypatch.setattr(cloud_sync, 'get_images_dir', lambda: tmp_path)
    return db_path


# ── Signature helper ────────────────────────────────────────────────────────


def _touch(path: Path, content: bytes = b"pixels") -> Path:
    path.write_bytes(content)
    return path


def _row(*, mid=1, image_id=10, image_cloud_id='c-img',
         cloud_id='c-m', filepath='src.jpg',
         p1_x=10.0, p1_y=20.0, p2_x=30.0, p2_y=20.0,
         p3_x=20.0, p3_y=10.0, p4_x=20.0, p4_y=30.0,
         length_um=10.0, width_um=4.0,
         measurement_type='manual', gallery_rotation=0,
         scale_microns_per_pixel=0.5,
         resample_scale_factor=1.0) -> dict:
    return {
        'id': mid,
        'image_id': image_id,
        'cloud_id': cloud_id,
        'image_cloud_id': image_cloud_id,
        'image_filepath': filepath,
        'p1_x': p1_x, 'p1_y': p1_y,
        'p2_x': p2_x, 'p2_y': p2_y,
        'p3_x': p3_x, 'p3_y': p3_y,
        'p4_x': p4_x, 'p4_y': p4_y,
        'length_um': length_um,
        'width_um': width_um,
        'measurement_type': measurement_type,
        'gallery_rotation': gallery_rotation,
        'scale_microns_per_pixel': scale_microns_per_pixel,
        'resample_scale_factor': resample_scale_factor,
    }


def _obs(**kw) -> dict:
    return {'spore_data_visibility': kw.get('spore_data_visibility', 'public')}


def test_signature_deterministic_across_calls(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    rows = [_row(filepath=str(src))]
    obs = _obs()
    a = cloud_sync._local_spore_mosaic_signature(1, rows, obs)
    b = cloud_sync._local_spore_mosaic_signature(1, rows, obs)
    assert a == b
    assert len(a) == 40  # sha1 hex


def test_signature_changes_when_measurement_added(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    grown = cloud_sync._local_spore_mosaic_signature(
        1,
        [_row(filepath=str(src)), _row(mid=2, cloud_id='c-m-2', filepath=str(src))],
        obs,
    )
    assert base != grown


def test_signature_changes_when_measurement_removed(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    two = cloud_sync._local_spore_mosaic_signature(
        1,
        [_row(filepath=str(src)), _row(mid=2, cloud_id='c-m-2', filepath=str(src))],
        obs,
    )
    one = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    assert two != one


@pytest.mark.parametrize('field', ['p1_x', 'p1_y', 'p2_x', 'p2_y', 'p3_x', 'p3_y', 'p4_x', 'p4_y'])
def test_signature_changes_when_polygon_endpoint_changes(tmp_path, db, field):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    changed = _row(filepath=str(src))
    changed[field] = changed[field] + 1.0
    changed_sig = cloud_sync._local_spore_mosaic_signature(1, [changed], obs)
    assert base != changed_sig


@pytest.mark.parametrize('field,new', [
    ('length_um', 99.9),
    ('width_um', 88.8),
    ('measurement_type', 'spore'),
    ('gallery_rotation', 90),
])
def test_signature_changes_when_scalar_measurement_field_changes(tmp_path, db, field, new):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    changed = _row(filepath=str(src))
    changed[field] = new
    changed_sig = cloud_sync._local_spore_mosaic_signature(1, [changed], obs)
    assert base != changed_sig


def test_signature_changes_when_measurement_cloud_id_changes(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    changed = cloud_sync._local_spore_mosaic_signature(
        1, [_row(filepath=str(src), cloud_id='c-m-XXX')], obs,
    )
    assert base != changed


def test_signature_changes_when_image_cloud_id_changes(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    changed = cloud_sync._local_spore_mosaic_signature(
        1, [_row(filepath=str(src), image_cloud_id='c-img-XXX')], obs,
    )
    assert base != changed


def test_signature_changes_when_source_path_changes(tmp_path, db):
    a = _touch(tmp_path / 'a.jpg', b'aa')
    b = _touch(tmp_path / 'b.jpg', b'bb')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(a))], obs)
    changed = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(b))], obs)
    assert base != changed


def test_signature_changes_when_source_mtime_changes(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    import os, time
    time.sleep(0.01)
    os.utime(src, (time.time() + 60, time.time() + 60))
    changed = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    assert base != changed


def test_signature_changes_when_source_size_changes(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg', b'aa')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    src.write_bytes(b'aaaaaaaaaaa')
    changed = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    assert base != changed


def test_signature_changes_when_scale_microns_per_pixel_changes(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(
        1, [_row(filepath=str(src), scale_microns_per_pixel=0.5)], obs,
    )
    changed = cloud_sync._local_spore_mosaic_signature(
        1, [_row(filepath=str(src), scale_microns_per_pixel=0.25)], obs,
    )
    assert base != changed


def test_signature_changes_when_resample_scale_factor_changes(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(
        1, [_row(filepath=str(src), resample_scale_factor=1.0)], obs,
    )
    changed = cloud_sync._local_spore_mosaic_signature(
        1, [_row(filepath=str(src), resample_scale_factor=2.0)], obs,
    )
    assert base != changed


def test_signature_changes_when_spore_data_visibility_changes(tmp_path, db):
    src = _touch(tmp_path / 'a.jpg')
    base = cloud_sync._local_spore_mosaic_signature(
        1, [_row(filepath=str(src))], {'spore_data_visibility': 'public'},
    )
    changed = cloud_sync._local_spore_mosaic_signature(
        1, [_row(filepath=str(src))], {'spore_data_visibility': 'private'},
    )
    assert base != changed


def test_signature_changes_when_pipeline_version_bumps(tmp_path, db, monkeypatch):
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    base = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    monkeypatch.setattr('utils.cloud_spore_mosaic.MOSAIC_PIPELINE_VERSION', MOSAIC_PIPELINE_VERSION + 1)
    bumped = cloud_sync._local_spore_mosaic_signature(1, [_row(filepath=str(src))], obs)
    assert base != bumped


def test_signature_input_order_does_not_matter(tmp_path, db):
    """Signature is sorted by local id — passing rows in reverse order
    still produces the same digest as the pusher's ORDER BY m.id result."""
    src = _touch(tmp_path / 'a.jpg')
    obs = _obs()
    rows_asc = [
        _row(mid=1, cloud_id='c-1', filepath=str(src)),
        _row(mid=2, cloud_id='c-2', filepath=str(src)),
    ]
    rows_desc = list(reversed(rows_asc))
    assert (
        cloud_sync._local_spore_mosaic_signature(1, rows_asc, obs)
        == cloud_sync._local_spore_mosaic_signature(1, rows_desc, obs)
    )
