"""Observation local media signature: computation, comparison and refresh.

A local media signature never proves remote upload completeness.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S4 of the cloud-sync extraction, except that ``_local_cloud_media_signature``
sets ``sqlite3.Row`` instead of ``__import__('sqlite3').Row`` (the same object):
owners may not use dynamic import machinery.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from database.schema import get_connection

from utils.cloud_sync_impl.common import _safe_int
from utils.cloud_sync_impl.reconciliation.measurements import _measurement_compare_payload
from utils.cloud_sync_impl.reconciliation.values import (
    _normalize_image_captured_at_for_cloud,
    _normalize_snapshot_value,
)
from utils.cloud_sync_impl.sync_state import (
    _CLOUD_LOCAL_MEDIA_RENDER_VERSION,
    _store_local_cloud_media_signature,
    mark_observation_child_pending,
)
from utils.cloud_sync_impl.tombstones import _local_tombstoned_cloud_image_ids


_LOCAL_MEDIA_SIGNATURE_OPTIONAL_IMAGE_KEYS = (
    # Image capture time joined the cloud contract after local signatures were
    # already in use. Missing legacy values are equivalent to explicit NULL.
    'captured_at',
    'ai_crop_x1',
    'ai_crop_y1',
    'ai_crop_x2',
    'ai_crop_y2',
    'ai_crop_source_w',
    'ai_crop_source_h',
    'ai_crop_is_custom',
    # calibration_uuid was added to the signature so retroactive recalibration
    # (which only reassigns the image's calibration link) is picked up as a
    # metadata-only change. Older stored signatures don't have it — normalize
    # missing to None to keep those comparisons stable.
    'calibration_uuid',
)


def _parsed_local_media_signature(signature: str | None) -> dict:
    text = str(signature or '').strip()
    if not text:
        return {}
    try:
        payload = json.loads(text)
    except Exception:
        return {}
    return payload if isinstance(payload, dict) else {}


def _normalized_local_media_signature_payload(
    payload: dict | None,
    *,
    include_measurements: bool = True,
) -> dict:
    normalized = dict(payload or {})
    # These legacy fields affected external publishing or its selection UI,
    # never the clean cloud bytes. Drop them so old stored signatures remain
    # comparable without forcing a one-time WebP regeneration.
    normalized.pop('cloud_media_signature', None)
    normalized.pop('excluded_image_ids_raw', None)
    normalized.pop('gallery_settings_raw', None)
    images = []
    for row in list(normalized.get('images') or []):
        if not isinstance(row, dict):
            continue
        image_payload = dict(row)
        image_payload.pop('sort_order', None)
        for key in _LOCAL_MEDIA_SIGNATURE_OPTIONAL_IMAGE_KEYS:
            image_payload.setdefault(key, None)
        # (The file's ``mtime_ns`` stays: a replacement of the same size is
        # a change; R2c round 2 item 7. Its acknowledged digest is evidence
        # for the byte decision, not part of what is compared here.)
        for file_key in _FILE_KEYS:
            if isinstance(image_payload.get(file_key), dict):
                image_payload[file_key] = {key: value for key, value in image_payload[file_key].items()
                                           if key != 'sha256'}
        images.append(image_payload)
    normalized['images'] = sorted(
        images,
        key=lambda row: (
            str(row.get('id') or ''),
            str(row.get('original_filename') or ''),
            str(row.get('image_type') or ''),
        ),
    )
    if not include_measurements:
        normalized.pop('measurements', None)
    else:
        normalized['measurements'] = [
            _measurement_signature_content(row)
            for row in list(normalized.get('measurements') or [])
            if isinstance(row, dict)
        ]
    return normalized


# Signatures stored before sync keys carry a NULL identity entry under this
# name in each measurement; it never described content.
_LEGACY_MEASUREMENT_SIGNATURE_IDENTITY_KEY = 'desktop_id'


def _measurement_signature_content(row: dict) -> dict:
    """A signature measurement entry without identity keys (content only)."""
    content = dict(row)
    content.pop(_LEGACY_MEASUREMENT_SIGNATURE_IDENTITY_KEY, None)
    content.pop('sync_key', None)
    return content


def _measurement_signature_entry(row: dict) -> dict:
    entry = {
        **_measurement_compare_payload(row, local=False),
        'notes': _normalize_snapshot_value(row.get('notes')),
    }
    return _measurement_signature_content(entry)


def _local_media_signatures_match(
    stored_signature: str | None,
    current_signature: str | None,
    *,
    include_measurements: bool = True,
) -> bool:
    stored_text = str(stored_signature or '').strip()
    current_text = str(current_signature or '').strip()
    if not stored_text or not current_text:
        return stored_text == current_text
    if stored_text == current_text:
        return True
    stored_payload = _parsed_local_media_signature(stored_text)
    current_payload = _parsed_local_media_signature(current_text)
    if not stored_payload or not current_payload:
        return False
    return _normalized_local_media_signature_payload(
        stored_payload,
        include_measurements=include_measurements,
    ) == _normalized_local_media_signature_payload(
        current_payload,
        include_measurements=include_measurements,
    )


def _store_local_media_signature_if_equivalent(
    observation_id: int | str,
    stored_signature: str | None,
    current_signature: str | None,
) -> None:
    current_text = str(current_signature or '').strip()
    if not current_text:
        return
    stored_text = str(stored_signature or '').strip()
    if stored_text == current_text:
        return
    if _local_media_signatures_match(stored_text, current_text):
        _store_local_cloud_media_signature(observation_id, current_text)


#: What one photo's own work this sync came to (``acknowledge_photo_media``):
#: ``sent``      its bytes and metadata went (or it has none to send): its file
#:               as read *before* the work (a file replaced meanwhile reads as
#:               a change next time);
#: ``installed`` this sync put its file in place from the cloud;
#: ``metadata``  only its metadata was decided (applied, unchanged or sent): with
#:               the file it was last acknowledged with (a local file change
#:               waits for its upload);
#: ``pending``   its bytes are another operation's this sync (the byte upload);
#: ``wait``      held, reviewed, failed or left unsent: nothing is acknowledged.
#: ``wait`` is final for the sync.
PHOTO_SENT, PHOTO_INSTALLED, PHOTO_METADATA, PHOTO_WAIT = ('sent', 'installed', 'metadata', 'wait')
_FILE_KEYS = ('filepath', 'original_filepath')


def acknowledge_photo_media(observation_id: int | str, outcomes: dict, *, before: str | None,
                            files: dict | None = None, byte_receipts: dict | None = None,
                            edit_seq: int | None = None, link: tuple | None = None) -> int:
    """Acknowledge each photo's media entry from its own outcome this sync
    (redesign §11.4 R2b), never from the observation's state at the end of a
    pass. ``outcomes``: local photo id -> ``PHOTO_*``. ``files``: local photo
    id -> the file generation the photo's own work read before sending its
    bytes (``sent``) or installed (``installed``); that generation is the
    file acknowledged, never the file read afterwards. ``before``: the
    observation's media signature read before the work; ``edit_seq``: its
    local revision read then. The metadata acknowledged is the photo's as it
    is now (cloud values this sync applied included) only while no local
    edit was made since (the revision is unchanged, checked again in the
    writing transaction); otherwise as read before. A ``metadata`` photo
    keeps the file acknowledged earlier. Returns the entries stored. A
    ``sent`` photo whose file changed meanwhile owes the next media sync.
    ``link``: ``(cloud id, link generation)`` the work was done under; an
    unlink, relink or account reset since stores nothing. ``byte_receipts``:
    photos whose bytes went this sync, with the generation sent; a photo
    that waits for something else (a held measurement) keeps its other
    entry as acknowledged before and takes only that file receipt."""
    from database import observation_sync_state as state
    from utils.cloud_sync_impl.sync_state import _with_state_cursor

    obs_id = _safe_int(observation_id)
    wanted = {int(k): v for k, v in (outcomes or {}).items()
              if v in (PHOTO_SENT, PHOTO_INSTALLED, PHOTO_METADATA) and _safe_int(k) > 0}
    if obs_id <= 0 or not (wanted or byte_receipts):
        return 0
    generations = {int(k): dict(v) for k, v in (files or {}).items() if isinstance(v, dict)}

    def _revision(cursor):
        row = cursor.execute('SELECT sync_edit_seq FROM observations WHERE id = ?', (obs_id,)).fetchone()
        return int(row[0] or 0) if row else None

    def _linked(cursor):
        if link is None:
            return True
        row = cursor.execute('SELECT cloud_id, sync_link_generation FROM observations WHERE id = ?',
                             (obs_id,)).fetchone()
        return bool(row) and (str(row[0] or '').strip(), int(row[1] or 0)) == (str(link[0] or '').strip(),
                                                                               int(link[1] or 0))

    revision = _with_state_cursor(False, _revision)
    earlier = state._signature_entries(before) if str(before or '').strip() else {}
    current = state._signature_entries(_local_cloud_media_signature(obs_id))
    replaced = False

    def write(cursor):
        nonlocal replaced
        cursor.execute('BEGIN IMMEDIATE')
        if not _linked(cursor):
            return 0                # the work was another link's
        fresh = edit_seq is not None and revision == int(edit_seq) and _revision(cursor) == revision
        stored = 0
        for image_id, outcome in sorted(wanted.items()):
            now = current.get(image_id)
            entry = now if fresh else earlier.get(image_id)
            if entry is None:
                continue            # nothing read proves what was sent or installed
            now_files = dict((now or {}).get('image') or {})
            if outcome == PHOTO_METADATA:
                files_of = (state.photo_media_entry(cursor, image_id) or {}).get('image')
                if not isinstance(files_of, dict):
                    continue        # no file acknowledged earlier
                acknowledged = {key: files_of.get(key) for key in _FILE_KEYS}
            elif image_id in generations:
                acknowledged = {'filepath': generations[image_id],
                                'original_filepath': now_files.get('original_filepath')}
            else:
                continue            # no file read before the work or installed by it
            if outcome == PHOTO_SENT and not _same_stat(acknowledged.get('filepath'), now_files.get('filepath')):
                replaced = True     # replaced after its bytes were read: the next media sync owes it
            state.store_photo_media_entry(cursor, obs_id, image_id,
                                          {**entry, 'image': {**dict(entry.get('image') or {}), **acknowledged}})
            stored += 1
        for image_id, generation in sorted((byte_receipts or {}).items()):
            if int(image_id) in wanted or not isinstance(generation, dict):
                continue
            previous = state.photo_media_entry(cursor, int(image_id))
            if previous is None and int(image_id) in earlier:
                # First receipt: the file only; its measurements are not
                # acknowledged before their own decision succeeds.
                previous = {**earlier[int(image_id)], 'measurements': []}
            if previous is None:
                continue
            state.store_photo_media_entry(cursor, obs_id, int(image_id), {
                **previous, 'image': {**dict(previous.get('image') or {}), 'filepath': dict(generation)}})
        return stored

    stored = _with_state_cursor(True, write)
    if replaced:
        mark_observation_child_pending(obs_id)
    return int(stored or 0)


def _same_stat(left, right) -> bool:
    left, right = dict(left or {}), dict(right or {})
    return all(left.get(key) == right.get(key) for key in ('path', 'size', 'mtime_ns'))


def _path_stat_signature(path_value: str | None) -> dict:
    path_text = str(path_value or '').strip()
    if not path_text:
        return {'path': '', 'exists': False}
    path = Path(path_text)
    try:
        stat = path.stat()
        return {
            'path': path_text,
            'exists': True,
            'size': int(stat.st_size),
            'mtime_ns': int(getattr(stat, 'st_mtime_ns', int(stat.st_mtime * 1_000_000_000))),
        }
    except Exception:
        return {'path': path_text, 'exists': path.exists()}


def _local_cloud_media_signature(
    observation_id: int | str,
    *,
    include_measurements: bool = True,
) -> str:
    obs_id = _safe_int(observation_id)
    if obs_id <= 0:
        return ''
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    try:
        try:
            image_columns = {
                str(info["name"])
                for info in cursor.execute("PRAGMA table_info(images)").fetchall()
            }
        except Exception:
            image_columns = set()
        try:
            calibration_table_exists = cursor.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='calibrations'"
            ).fetchone() is not None
        except Exception:
            calibration_table_exists = False
        has_image_calibration_id = 'calibration_id' in image_columns
        calibration_id_column_sql = (
            "images.calibration_id" if has_image_calibration_id else "NULL AS calibration_id"
        )
        calibration_uuid_column_sql = (
            "calibrations.calibration_uuid AS calibration_uuid"
            if calibration_table_exists and has_image_calibration_id
            else "NULL AS calibration_uuid"
        )
        # `sample_source` is a Stage-2 addition; on databases that haven't
        # applied `database/schema.py` migration yet (test schemas, older
        # installs) the column may not exist. Fall back to NULL so the SELECT
        # doesn't blow up, matching the calibration_id treatment above.
        sample_source_column_sql = (
            "images.sample_source" if 'sample_source' in image_columns
            else "NULL AS sample_source"
        )
        captured_at_column_sql = (
            "images.captured_at" if 'captured_at' in image_columns
            else "NULL AS captured_at"
        )
        calibration_join_sql = (
            "LEFT JOIN calibrations ON calibrations.id = images.calibration_id"
            if calibration_table_exists and has_image_calibration_id
            else ""
        )
        cursor.execute(
            f'''
            SELECT
                images.id,
                images.filepath,
                images.original_filepath,
                images.sort_order,
                images.image_type,
                images.micro_category,
                {captured_at_column_sql},
                images.objective_name,
                images.scale_microns_per_pixel,
                images.resample_scale_factor,
                images.mount_medium,
                images.stain,
                images.sample_type,
                {sample_source_column_sql},
                images.contrast,
                images.measure_color,
                images.crop_mode,
                images.notes,
                images.gps_source,
                images.ai_crop_x1,
                images.ai_crop_y1,
                images.ai_crop_x2,
                images.ai_crop_y2,
                images.ai_crop_source_w,
                images.ai_crop_source_h,
                images.ai_crop_is_custom,
                {calibration_id_column_sql},
                {calibration_uuid_column_sql}
            FROM images
            {calibration_join_sql}
            WHERE images.observation_id = ?
            ORDER BY
                CASE WHEN images.sort_order IS NULL THEN 1 ELSE 0 END,
                images.sort_order,
                images.image_type,
                images.micro_category,
                images.created_at,
                images.id
            ''',
            (obs_id,),
        )
        image_rows = [dict(row) for row in cursor.fetchall()]
        tombstoned_cloud_ids = _local_tombstoned_cloud_image_ids(
            [str(row.get('cloud_id') or '').strip() for row in image_rows if str(row.get('cloud_id') or '').strip()]
        )
        if tombstoned_cloud_ids:
            image_rows = [
                row
                for row in image_rows
                if str(row.get('cloud_id') or '').strip() not in tombstoned_cloud_ids
            ]
        measurement_rows: list[dict] = []
        if include_measurements:
            cursor.execute(
                '''
                SELECT
                    m.id,
                    m.image_id,
                    m.length_um,
                    m.width_um,
                    m.measurement_type,
                    m.notes,
                    m.p1_x,
                    m.p1_y,
                    m.p2_x,
                    m.p2_y,
                    m.p3_x,
                    m.p3_y,
                    m.p4_x,
                    m.p4_y,
                    m.gallery_rotation
                FROM spore_measurements m
                JOIN images i ON i.id = m.image_id
                WHERE i.observation_id = ?
                ORDER BY m.id
                ''',
                (obs_id,),
            )
            measurement_rows = [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()

    payload = {
        'render_version': _CLOUD_LOCAL_MEDIA_RENDER_VERSION,
        'cloud_image_size_mode': 'full',
        'images': [
            {
                'id': _safe_int(row.get('id')),
                'filepath': _path_stat_signature(row.get('filepath')),
                'original_filepath': _path_stat_signature(row.get('original_filepath')),
                'sort_order': _normalize_snapshot_value(row.get('sort_order')),
                'image_type': _normalize_snapshot_value(row.get('image_type')),
                'micro_category': _normalize_snapshot_value(row.get('micro_category')),
                'captured_at': _normalize_image_captured_at_for_cloud(
                    row.get('captured_at'), local=True
                ),
                'objective_name': _normalize_snapshot_value(row.get('objective_name')),
                'scale_microns_per_pixel': _normalize_snapshot_value(row.get('scale_microns_per_pixel')),
                'resample_scale_factor': _normalize_snapshot_value(row.get('resample_scale_factor')),
                'mount_medium': _normalize_snapshot_value(row.get('mount_medium')),
                'stain': _normalize_snapshot_value(row.get('stain')),
                'sample_type': _normalize_snapshot_value(row.get('sample_type')),
                'sample_source': _normalize_snapshot_value(row.get('sample_source')),
                'contrast': _normalize_snapshot_value(row.get('contrast')),
                'measure_color': _normalize_snapshot_value(row.get('measure_color')),
                'crop_mode': _normalize_snapshot_value(row.get('crop_mode')),
                'notes': _normalize_snapshot_value(row.get('notes')),
                'gps_source': _normalize_snapshot_value(row.get('gps_source')),
                'ai_crop_x1': _normalize_snapshot_value(row.get('ai_crop_x1')),
                'ai_crop_y1': _normalize_snapshot_value(row.get('ai_crop_y1')),
                'ai_crop_x2': _normalize_snapshot_value(row.get('ai_crop_x2')),
                'ai_crop_y2': _normalize_snapshot_value(row.get('ai_crop_y2')),
                'ai_crop_source_w': _normalize_snapshot_value(row.get('ai_crop_source_w')),
                'ai_crop_source_h': _normalize_snapshot_value(row.get('ai_crop_source_h')),
                'calibration_uuid': _normalize_snapshot_value(row.get('calibration_uuid')),
            }
            for row in image_rows
        ],
    }
    if include_measurements:
        payload['measurements'] = [
            _measurement_signature_entry(row) for row in measurement_rows
        ]
    return json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def _local_cloud_image_media_signature(observation_id: int | str) -> str:
    return _local_cloud_media_signature(observation_id, include_measurements=False)
