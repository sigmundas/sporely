"""Photo bytes on the pull side: insert-local of a cloud photo (with its
bytes, or a file-less microscope anchor), the download of a linked photo's
missing file, the pulled gallery order, and materialization state.

A photo's metadata is never applied here: that is its row's one decision
(``child_reconcile``, redesign §11.4 R2a). Replacing an existing working
file is R2b's staged install.
"""

from __future__ import annotations

import shutil
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from database.models import ImageDB, ObservationDB
from database.schema import get_connection, get_images_dir
from utils.heic_converter import guess_local_image_mime_type
from utils.thumbnail_generator import generate_all_sizes

from utils.cloud_sync_impl.baseline import (
    _load_cloud_observation_snapshot,
    _parse_cloud_observation_snapshot,
)
from utils.cloud_sync_impl.calibrations import _local_calibration_id_for_image
from utils.cloud_sync_impl.common import _normalize_cloud_media_key, _safe_int
from utils.cloud_sync_impl.errors import CloudSyncError
from utils.cloud_sync_impl.exif import (
    _inject_obs_exif_into_field_image,
    _load_obs_exif_fallback,
    _record_pull_injected_captured_at,
)
from utils.cloud_sync_impl.image_files import (
    _detected_image_extension,
    _file_content_signature,
    _rename_to_detected_image_extension,
)
from utils.cloud_sync_impl.image_policy import (
    _is_local_metadata_only_microscope_anchor,
    _is_metadata_only_microscope_cloud_image,
    should_pull_cloud_image_to_desktop,
)
from utils.cloud_sync_impl.local_files import _resolve_existing_local_image_asset_path
from utils.cloud_sync_impl.preflight import _load_local_measurement_lookup
from utils.cloud_sync_impl.pull_identity import (
    KEY_FREE,
    classify_remote_sync_key,
    pull_key_skip_message,
    remote_sync_key,
)
from utils.cloud_sync_impl.reconciliation.location_provenance import INGEST_METHOD_FIELD
from utils.cloud_sync_impl.progress import (
    _cloud_sync_current_profiler,
    _cloud_sync_current_summary,
    _cloud_sync_perf_counter,
    _increment_sync_summary,
)
from utils.cloud_sync_impl.reconciliation.values import _cloud_image_captured_at_to_local
from utils.cloud_sync_impl.remote_reads import _group_remote_measurements_by_observation
from utils.cloud_sync_impl.sample_source import _cloud_to_desktop_sample_source
from utils.cloud_sync_impl.sync_state import _store_cloud_image_file_signature
from utils.cloud_sync_impl.tombstones import _local_tombstoned_cloud_image_ids


def _keep_pulled_capture_time_precision(local_image_id, remote_captured_at) -> None:
    """``ImageDB.add_image`` stores whole seconds; a pulled cloud capture time
    with fractional seconds is written back exactly, so the local row equals
    the baseline and a later push does not send the truncated value."""
    local_value = _cloud_image_captured_at_to_local(remote_captured_at)
    if local_value and '.' in local_value and local_image_id:
        _update_image_columns_without_touching_observation(int(local_image_id), {'captured_at': local_value})


def _update_image_columns_without_touching_observation(
    image_id: int,
    updates: dict[str, object | None],
) -> None:
    if image_id <= 0 or not updates:
        return
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute("PRAGMA table_info(images)")
        image_columns = {
            str(row[1] or '').strip()
            for row in cursor.fetchall()
            if str(row[1] or '').strip()
        }
        assignments: list[str] = []
        values: list[object | None] = []
        for column_name, column_value in updates.items():
            if column_name not in image_columns:
                continue
            assignments.append(f"{column_name} = ?")
            values.append(column_value)
        if not assignments:
            return
        values.append(int(image_id))
        cursor.execute(
            f"UPDATE images SET {', '.join(assignments)} WHERE id = ?",
            values,
        )
        conn.commit()
    finally:
        conn.close()


def _adopt_remote_ingest_method(
    local_image_id: int,
    remote_image: dict | None,
    local_image: dict | None = None,
) -> None:
    """Store the cloud row's ``ingest_method`` locally, as received.

    Preserve-only: the desktop never PATCHes it, so adopting it is a local
    column write with no cloud write, media upload or dirty marking. A row
    read without the column (absent key) leaves the local value unchanged.
    """
    row = remote_image or {}
    if INGEST_METHOD_FIELD not in row:
        return
    value = row.get(INGEST_METHOD_FIELD)
    if local_image is not None and local_image.get(INGEST_METHOD_FIELD) == value:
        return
    _update_image_columns_without_touching_observation(
        int(local_image_id or 0), {INGEST_METHOD_FIELD: value},
    )


def _cloud_pulled_image_order_key(image_row: dict) -> tuple[int, int, str, int]:
    image_type = str(image_row.get('image_type') or '').strip().lower()
    if image_type == 'field':
        type_rank = 0
    elif image_type == 'microscope':
        type_rank = 1
    else:
        type_rank = 2
    sort_order = _safe_int(image_row.get('sort_order'))
    sort_rank = sort_order if sort_order is not None else 10**9
    created_at = str(image_row.get('created_at') or '').strip()
    image_id = _safe_int(image_row.get('id')) or 0
    return (type_rank, sort_rank, created_at, image_id)


def _normalize_cloud_pulled_image_order(local_id: int) -> None:
    try:
        obs_id = int(local_id)
    except (TypeError, ValueError):
        return
    if obs_id <= 0:
        return

    image_rows = [dict(row or {}) for row in ImageDB.get_images_for_observation(obs_id) or []]
    if len(image_rows) < 2:
        return

    # Only normalize the mixed cloud-pulled cases. Local manual galleries keep
    # their existing order unless we have imported cloud recovery cache rows.
    has_cloud_cache_row = any(
        str(row.get('source_role') or '').strip().lower() == 'cloud_recovery_cache'
        for row in image_rows
    )
    if not has_cloud_cache_row:
        return

    image_types = {str(row.get('image_type') or '').strip().lower() for row in image_rows}
    if 'field' not in image_types or 'microscope' not in image_types:
        return

    ordered_rows = sorted(image_rows, key=_cloud_pulled_image_order_key)
    ordered_ids = [_safe_int(row.get('id')) for row in ordered_rows]
    ordered_ids = [image_id for image_id in ordered_ids if image_id is not None]
    current_ids = [_safe_int(row.get('id')) for row in image_rows]
    current_ids = [image_id for image_id in current_ids if image_id is not None]
    if ordered_ids == current_ids:
        return
    from database.observation_sync_state import observation_child_ops

    conn = get_connection()
    try:
        held = {str(record['unit_key']) for record in observation_child_ops(conn.cursor(), int(obs_id)) if record}
        conn.commit()
    finally:
        conn.close()
    if held:
        current_order = {_safe_int(row.get('id')): row.get('sort_order') for row in image_rows}
        for index, row in enumerate(ordered_rows):
            if f"photo:{str(row.get('cloud_id') or '').strip()}" in held \
                    and current_order.get(_safe_int(row.get('id'))) != index:
                # A photo with an unsettled write keeps its position until a
                # sync settles it (its order may be what that write sent).
                return

    for index, image_id in enumerate(ordered_ids):
        _update_image_columns_without_touching_observation(int(image_id), {'sort_order': index})


def _remote_ai_crop_box(image_row: dict | None) -> tuple[float, float, float, float] | None:
    row = dict(image_row or {})
    values = []
    for key in ('ai_crop_x1', 'ai_crop_y1', 'ai_crop_x2', 'ai_crop_y2'):
        value = row.get(key)
        if value is None:
            return None
        try:
            values.append(float(value))
        except (TypeError, ValueError):
            return None
    return tuple(values) if len(values) == 4 else None


def _remote_ai_crop_source_size(image_row: dict | None) -> tuple[int, int] | None:
    row = dict(image_row or {})
    width = row.get('ai_crop_source_w')
    height = row.get('ai_crop_source_h')
    if width is None or height is None:
        return None
    try:
        return int(width), int(height)
    except (TypeError, ValueError):
        return None


def _remote_ai_crop_is_custom(image_row: dict | None) -> bool | None:
    row = dict(image_row or {})
    value = row.get('ai_crop_is_custom')
    if value is None:
        return None
    return bool(value)


def _load_local_image_lookup(observation_id: int) -> tuple[dict[str, dict], dict[int, dict]]:
    local_images = ImageDB.get_images_for_observation(int(observation_id))
    by_cloud_id: dict[str, dict] = {}
    by_local_id: dict[int, dict] = {}
    for image_row in local_images or []:
        local_image_id = _safe_int(image_row.get('id'))
        if local_image_id > 0:
            by_local_id[local_image_id] = dict(image_row or {})
        cloud_image_id = str(image_row.get('cloud_id') or '').strip()
        if cloud_image_id:
            by_cloud_id[cloud_image_id] = dict(image_row or {})
    return by_cloud_id, by_local_id


def _is_missing_cloud_image_error(exc: Exception | str | None) -> bool:
    text = str(exc or '').strip().lower()
    if not text:
        return False
    return (
        'cloud image file is missing from storage' in text
        or 'nosuchkey' in text
    )


def _cloud_missing_image_warning(local_id: int, remote_image: dict) -> str:
    cloud_image_id = str(remote_image.get('id') or '').strip() or '?'
    filename = Path(str(remote_image.get('original_filename') or '')).name or f'cloud image {cloud_image_id}'
    return (
        f'obs {int(local_id)}: skipped missing cloud image {cloud_image_id}'
        f' ({filename})'
    )


def _profile_generate_all_sizes(image_path: str, image_id: int):
    profiler = _cloud_sync_current_profiler()
    start = _cloud_sync_perf_counter()
    try:
        return generate_all_sizes(image_path, image_id)
    finally:
        if profiler is not None:
            try:
                profiler.record_generate_all_sizes(max(0.0, (_cloud_sync_perf_counter() - start) * 1000.0))
            except Exception:
                pass


def _promote_temp_imported_image_if_needed(
    local_image_id: int,
    observation_id: int,
    temp_dir: Path,
) -> Path | None:
    """Copy a temp-backed imported image into a durable images path.

    Some sync tests and older rows do not have an observation folder_path yet,
    which means ``ImageDB.add_image(..., copy_to_folder=True)`` can leave the
    image pointing at the temp download path. That path is cleaned up at the
    end of the import, so the row would look missing on the next reconciliation
    pass. If the stored filepath still lives under the temp dir, copy it to a
    stable observation-owned location and update the row.
    """
    if local_image_id <= 0:
        return None
    try:
        temp_root = Path(temp_dir).resolve()
        image_row = ImageDB.get_image(int(local_image_id)) or {}
    except Exception:
        return None
    current_path_text = str(image_row.get('filepath') or '').strip()
    if not current_path_text:
        return None
    try:
        current_path = Path(current_path_text).resolve()
    except Exception:
        return None
    try:
        if not current_path.is_relative_to(temp_root):
            return current_path
    except Exception:
        if str(current_path).startswith(str(temp_root)):
            pass
        else:
            return current_path

    fallback_dir = Path(get_images_dir()) / f'observation_{int(observation_id)}'
    fallback_dir.mkdir(parents=True, exist_ok=True)
    target_path = fallback_dir / current_path.name
    counter = 1
    while target_path.exists():
        target_path = fallback_dir / f"{current_path.stem}_{counter}{current_path.suffix}"
        counter += 1
    shutil.copy2(current_path, target_path)
    try:
        ImageDB.update_image(int(local_image_id), filepath=str(target_path), sync_owned=True)
    except Exception:
        return None
    return target_path


def _ensure_local_metadata_only_microscope_anchor(
    client,
    local_observation_id: int,
    remote_image: dict,
) -> int | None:
    """Insert-local of a file-less microscope anchor (a cloud row without
    bytes): a valid measurement anchor that never enters the byte download.
    A linked anchor's metadata is its row's decision
    (``child_reconcile``), never applied here."""
    remote_row = dict(remote_image or {})
    if not _is_metadata_only_microscope_cloud_image(remote_row):
        return None
    cloud_image_id = str(remote_row.get('id') or '').strip()
    if not cloud_image_id:
        return None
    key_outcome, key_holder = classify_remote_sync_key('images', remote_row)
    if key_outcome != KEY_FREE:
        # Never a second local row for a key this database holds.
        warning = pull_key_skip_message('image', remote_row, key_outcome, key_holder)
        print(f'[cloud_sync] Warning: obs {int(local_observation_id)}: {warning}')
        return None
    remote_captured_at = _cloud_image_captured_at_to_local(remote_row.get('captured_at'))
    created_local_image_id = ImageDB.add_image(
        observation_id=int(local_observation_id),
        filepath='',
        image_type='microscope',
        scale=remote_row.get('scale_microns_per_pixel'),
        notes=remote_row.get('notes'),
        micro_category=remote_row.get('micro_category'),
        objective_name=remote_row.get('objective_name'),
        measure_color=remote_row.get('measure_color'),
        mount_medium=remote_row.get('mount_medium'),
        stain=remote_row.get('stain'),
        sample_type=remote_row.get('sample_type'),
        sample_source=_cloud_to_desktop_sample_source(remote_row.get('sample_source')),
        contrast=remote_row.get('contrast'),
        sort_order=remote_row.get('sort_order'),
        crop_mode=remote_row.get('crop_mode'),
        gps_source=remote_row.get('gps_source'),
        resample_scale_factor=remote_row.get('resample_scale_factor'),
        calibration_id=_local_calibration_id_for_image(remote_row),
        ai_crop_box=_remote_ai_crop_box(remote_row),
        ai_crop_source_size=_remote_ai_crop_source_size(remote_row),
        ai_crop_is_custom=_remote_ai_crop_is_custom(remote_row),
        captured_at=remote_captured_at,
        copy_to_folder=False,
        mark_observation_dirty=False,
        source_role='cloud_recovery_cache',
        file_purpose='cache',
        original_mime_type=None,
        working_mime_type=None,
        # Pull stores the cloud key, which may be NULL, and never mints one.
        sync_key=remote_sync_key(remote_row),
    )
    local_image_id = _safe_int(created_local_image_id)
    if local_image_id <= 0:
        return None
    _keep_pulled_capture_time_precision(local_image_id, remote_row.get('captured_at'))
    _adopt_remote_ingest_method(local_image_id, remote_row)
    _update_image_columns_without_touching_observation(
        local_image_id, {'cloud_id': cloud_image_id, 'synced_at': datetime.now(timezone.utc).isoformat()},
    )
    return local_image_id


def _download_cloud_photo(client, local_observation_id: int, remote_image: dict, temp_dir: Path) -> Path | None:
    """Download one cloud photo's object into ``temp_dir`` (a field photo
    gets the observation's EXIF fallback). ``None``: the object is missing
    from storage (reported, not an error)."""
    storage_path = _normalize_cloud_media_key(remote_image.get('storage_path'))
    cloud_image_id = str(remote_image.get('id') or '').strip()
    filename = Path(str(remote_image.get('original_filename') or '')).name or f'{cloud_image_id or "cloud"}.jpg'
    download_path = Path(temp_dir) / filename
    try:
        client.download_image_file(storage_path, download_path)
    except CloudSyncError as exc:
        if _is_missing_cloud_image_error(exc):
            print(f'[cloud_sync] Warning: {_cloud_missing_image_warning(local_observation_id, remote_image)}')
            return None
        raise
    download_path = _rename_to_detected_image_extension(download_path)
    if str(remote_image.get('image_type') or 'field').strip().lower() == 'field':
        lat, lon, altitude, gps_acc, datetime_str = _load_obs_exif_fallback(
            int(local_observation_id), fallback_datetime=remote_image.get('captured_at'),
        )
        def _or(key, fallback):
            return remote_image.get(key) if remote_image.get(key) is not None else fallback
        _inject_obs_exif_into_field_image(
            download_path, _or('gps_latitude', lat), _or('gps_longitude', lon), _or('gps_altitude', altitude),
            datetime_str, camera_model=remote_image.get('camera_model'), iso=remote_image.get('iso'),
            exposure_time=remote_image.get('exposure_time'), f_number=remote_image.get('f_number'),
            gps_accuracy=_or('gps_accuracy', gps_acc),
        )
    return download_path


def insert_cloud_photo(client, local_observation_id: int, remote_image: dict) -> int | None:
    """Insert-local of one cloud photo with its bytes (the pull and Download
    from Cloud). Returns the new local id; ``None`` when nothing was
    inserted (no storage key, the object missing from storage, or a key
    this database already holds)."""
    cloud_image_id = str(remote_image.get('id') or '').strip()
    if _is_metadata_only_microscope_cloud_image(remote_image):
        return _ensure_local_metadata_only_microscope_anchor(client, int(local_observation_id), remote_image)
    key_outcome, key_holder = classify_remote_sync_key('images', remote_image)
    if key_outcome != KEY_FREE:
        print(f"[cloud_sync] Warning: obs {local_observation_id}: "
              f"{pull_key_skip_message('image', remote_image, key_outcome, key_holder)}")
        return None
    if not _normalize_cloud_media_key(remote_image.get('storage_path')):
        print(f'[cloud_sync] Warning: obs {local_observation_id}: skipped cloud image {cloud_image_id} '
              f'because it is missing storage path')
        return None
    temp_dir = Path(tempfile.mkdtemp(prefix=f'sporely_cloud_pull_{local_observation_id}_'))
    try:
        download_path = _download_cloud_photo(client, int(local_observation_id), remote_image, temp_dir)
        if download_path is None:
            return None
        local_image_id = _safe_int(ImageDB.add_image(
            observation_id=int(local_observation_id),
            filepath=str(download_path),
            image_type=str(remote_image.get('image_type') or 'field'),
            scale=remote_image.get('scale_microns_per_pixel'),
            notes=remote_image.get('notes'),
            micro_category=remote_image.get('micro_category'),
            objective_name=remote_image.get('objective_name'),
            measure_color=remote_image.get('measure_color'),
            mount_medium=remote_image.get('mount_medium'),
            stain=remote_image.get('stain'),
            sample_type=remote_image.get('sample_type'),
            sample_source=_cloud_to_desktop_sample_source(remote_image.get('sample_source')),
            contrast=remote_image.get('contrast'),
            crop_mode=remote_image.get('crop_mode'),
            sort_order=remote_image.get('sort_order'),
            gps_source=remote_image.get('gps_source'),
            resample_scale_factor=remote_image.get('resample_scale_factor'),
            calibration_id=_local_calibration_id_for_image(remote_image),
            ai_crop_box=_remote_ai_crop_box(remote_image),
            ai_crop_source_size=_remote_ai_crop_source_size(remote_image),
            ai_crop_is_custom=_remote_ai_crop_is_custom(remote_image),
            captured_at=_cloud_image_captured_at_to_local(remote_image.get('captured_at')),
            copy_to_folder=True,
            mark_observation_dirty=False,
            source_role='cloud_recovery_cache',
            file_purpose='cache',
            original_mime_type=None,
            working_mime_type=guess_local_image_mime_type(download_path),
            # Pull stores the cloud key, which may be NULL, and never mints one.
            sync_key=remote_sync_key(remote_image),
        ))
        if local_image_id <= 0:
            return None
        _adopt_remote_ingest_method(local_image_id, remote_image)
        _keep_pulled_capture_time_precision(local_image_id, remote_image.get('captured_at'))
        _record_pull_injected_captured_at(local_image_id, remote_image.get('captured_at'))
        download_path = _promote_temp_imported_image_if_needed(
            local_image_id, int(local_observation_id), temp_dir) or download_path
        _update_image_columns_without_touching_observation(
            local_image_id, {'cloud_id': cloud_image_id, 'synced_at': datetime.now(timezone.utc).isoformat()},
        )
        _finish_downloaded_file(int(local_observation_id), local_image_id, download_path)
        return local_image_id
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def restore_missing_photo_file(client, local_observation_id: int, local_image: dict, remote_image: dict) -> bool:
    """Download the object of a linked photo whose local file is missing.
    Never over an existing file (V2: a working file is never overwritten in
    place; replacements are R2b's staged installs), and never its metadata
    (the row's own decision). ``False`` when the object is missing from
    storage."""
    existing = str(local_image.get('filepath') or '').strip()
    if _resolve_existing_local_image_asset_path(existing) is not None:
        return True
    image_id = _safe_int(local_image.get('id'))
    temp_dir = Path(tempfile.mkdtemp(prefix=f'sporely_cloud_image_{image_id}_'))
    try:
        download_path = _download_cloud_photo(client, int(local_observation_id), remote_image, temp_dir)
        if download_path is None:
            return False
        if existing:
            target = Path(existing)
        else:
            observation = ObservationDB.get_observation(int(local_observation_id)) or {}
            folder = str(observation.get('folder_path') or '').strip()
            target = (Path(folder) if folder else Path(get_images_dir()) / f'observation_{int(local_observation_id)}') \
                / download_path.name
        detected = _detected_image_extension(download_path)
        if detected and target.suffix.lower() != detected:
            target = target.with_suffix(detected)
        counter = 1
        while target.exists():
            target = target.with_name(f'{target.stem}_{counter}{target.suffix}')
            counter += 1
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(download_path, target)
        ImageDB.update_image(image_id, filepath=str(target), sync_owned=True)
        _finish_downloaded_file(int(local_observation_id), image_id, target)
        return True
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def _finish_downloaded_file(local_observation_id: int, image_id: int, path) -> None:
    try:
        _profile_generate_all_sizes(str(path), int(image_id))
    except Exception:
        pass
    try:
        file_sig = _file_content_signature(str(path))
        if file_sig:
            _store_cloud_image_file_signature(int(local_observation_id), int(image_id), file_sig)
    except Exception:
        pass
    _increment_sync_summary(_cloud_sync_current_summary(), 'remote_media_materializations')


def local_photo_file_missing(local_image: dict, remote_image: dict | None = None) -> bool:
    """A linked photo whose bytes are not on this device (a file-less
    anchor on both sides is complete)."""
    if remote_image is not None and _is_metadata_only_microscope_cloud_image(remote_image) \
            and _is_local_metadata_only_microscope_anchor(local_image):
        return False
    if _is_local_metadata_only_microscope_anchor(local_image) and remote_image is None:
        return False
    return _resolve_existing_local_image_asset_path(local_image.get('filepath')) is None


def cloud_media_materialization_state_for_observation(local_observation_id: int | str) -> dict:
    """Inspect whether a cloud-linked observation still needs media materialized locally."""
    summary = {
        'status': 'skipped',
        'reason': None,
        'local_observation_id': _safe_int(local_observation_id),
        'cloud_observation_id': None,
        'snapshot_available': False,
        'snapshot_has_media': False,
        'remote_images_considered': 0,
        'remote_measurements_considered': 0,
        'local_images_total': 0,
        'local_images_ready': 0,
        'local_images_missing_files': 0,
        'local_measurements_total': 0,
        'local_measurements_linked': 0,
        'local_measurements_missing': 0,
        'needs_materialization': False,
        'can_auto_start': False,
        'warnings': [],
    }

    local_id = _safe_int(local_observation_id)
    if local_id <= 0:
        summary['reason'] = 'invalid_local_observation_id'
        return summary

    local_obs = ObservationDB.get_observation(local_id)
    if not local_obs:
        summary['reason'] = 'local_observation_not_found'
        return summary

    cloud_id = str(local_obs.get('cloud_id') or '').strip()
    summary['cloud_observation_id'] = cloud_id or None
    if not cloud_id:
        summary['reason'] = 'no_cloud_snapshot'
        return summary

    local_images_by_cloud_id, local_images_by_id = _load_local_image_lookup(local_id)
    local_measurements_by_cloud_id, local_measurements_by_id = _load_local_measurement_lookup(local_id)
    local_image_rows = list(local_images_by_id.values()) or list(local_images_by_cloud_id.values())
    summary['local_images_total'] = len(local_image_rows)
    summary['local_measurements_total'] = len(local_measurements_by_id)

    snapshot_data = _parse_cloud_observation_snapshot(_load_cloud_observation_snapshot(cloud_id))
    snapshot_has_media = 'images' in snapshot_data and 'measurements' in snapshot_data
    summary['snapshot_available'] = bool(snapshot_data)
    summary['snapshot_has_media'] = snapshot_has_media

    if snapshot_has_media:
        remote_images_raw = [dict(row or {}) for row in (snapshot_data.get('images') or [])]
        remote_measurements_source = [dict(row or {}) for row in (snapshot_data.get('measurements') or [])]
        active_remote_images = [
            row
            for row in remote_images_raw
            if should_pull_cloud_image_to_desktop(row)
            and not str(row.get('deleted_at') or '').strip()
            and str(row.get('id') or '').strip()
        ]
        active_remote_images.sort(
            key=lambda row: (int(row.get('sort_order') or 0), str(row.get('id') or ''))
        )
        summary['remote_images_considered'] = len(active_remote_images)

        remote_measurements_by_obs = _group_remote_measurements_by_observation(
            remote_images_raw,
            remote_measurements_source,
        )
        remote_measurements = [dict(row or {}) for row in remote_measurements_by_obs.get(cloud_id, [])]
        summary['remote_measurements_considered'] = len(remote_measurements)

        tombstoned_remote_image_ids = _local_tombstoned_cloud_image_ids(
            [str(row.get('id') or '').strip() for row in active_remote_images]
        )
        active_remote_image_ids = {
            str(row.get('id') or '').strip()
            for row in active_remote_images
            if str(row.get('id') or '').strip() and str(row.get('id') or '').strip() not in tombstoned_remote_image_ids
        }

        for remote_image in active_remote_images:
            cloud_image_id = str(remote_image.get('id') or '').strip()
            if not cloud_image_id or cloud_image_id in tombstoned_remote_image_ids:
                continue
            local_image = local_images_by_cloud_id.get(cloud_image_id)
            existing_asset_path = _resolve_existing_local_image_asset_path(
                str((local_image or {}).get('filepath') or '')
            )
            if (
                existing_asset_path is None
                and _is_metadata_only_microscope_cloud_image(remote_image)
                and _is_local_metadata_only_microscope_anchor(local_image)
            ):
                summary['local_images_ready'] += 1
            elif existing_asset_path is None:
                summary['local_images_missing_files'] += 1
            else:
                summary['local_images_ready'] += 1

        for remote_row in remote_measurements:
            remote_measurement_id = str(remote_row.get('id') or '').strip()
            if not remote_measurement_id:
                continue
            local_measurement = local_measurements_by_cloud_id.get(remote_measurement_id)
            remote_image_id = str(remote_row.get('image_id') or '').strip()
            if remote_image_id not in active_remote_image_ids:
                continue
            if local_measurement is None:
                summary['local_measurements_missing'] += 1
            else:
                summary['local_measurements_linked'] += 1

        summary['needs_materialization'] = bool(
            summary['remote_images_considered'] and (
                summary['local_images_missing_files'] > 0
                or summary['local_measurements_missing'] > 0
                or summary['local_images_ready'] < summary['remote_images_considered']
            )
        )
        summary['can_auto_start'] = bool(summary['needs_materialization'])
        summary['status'] = 'needs_materialization' if summary['needs_materialization'] else 'already_materialized'
        summary['reason'] = 'missing_local_media' if summary['needs_materialization'] else 'already_materialized'
        return summary

    # No stored snapshot media. Keep the UI conservative: if there are already
    # local files, treat the observation as materialized; otherwise let the UI
    # offer a manual retry path without auto-starting a live fetch.
    for local_image in local_image_rows:
        existing_asset_path = _resolve_existing_local_image_asset_path(
            str((local_image or {}).get('filepath') or '')
        )
        if existing_asset_path is None:
            summary['local_images_missing_files'] += 1
        else:
            summary['local_images_ready'] += 1

    if summary['local_images_total'] > 0 and summary['local_images_missing_files'] == 0:
        summary['status'] = 'already_materialized'
        summary['reason'] = 'snapshot_missing_media_but_local_images_exist'
    else:
        summary['status'] = 'needs_materialization'
        summary['reason'] = 'snapshot_missing_media'
        summary['needs_materialization'] = bool(summary['local_images_total'] == 0 or summary['local_images_missing_files'] > 0)
        summary['can_auto_start'] = False
    return summary
