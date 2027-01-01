"""One photo's push: its byte decision and its byte operation.

The child reconciler (``child_reconcile``) decides each photo's bytes with
its row (``bytes_owed``: a create, a key attachment, a replaced object, or
only the original) and sends them here (``push_photo_bytes``): that photo's
preparation, row create or key reservation, upload, attachment and
original. The file generation the decision read (path, size, time, sha256)
is the photo's media acknowledgement when its operation went (redesign
§11.4 R2b). The payload helpers shape and compare a photo row.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests

from database.observation_sync_state import child_write_allowed
from database.schema import get_connection
from utils.original_sync_policy import (
    FULL_RESOLUTION_ORIGINAL_UPLOAD_MAX_BYTES,
    is_full_resolution_original_sync_enabled,
    is_full_resolution_original_upload_too_large,
    resolve_full_original_upload_source,
)
from utils.r2_storage import CloudflareWorkerError

from utils.cloud_sync_impl.child_identity import (
    clear_child_create_pending,
    clear_legacy_marker,
    is_legacy_link,
    mark_child_create_pending,
    take_adopted_child,
)
from utils.cloud_sync_impl.anchors import (
    _reserve_anchor_promotion_key,
    _rollback_anchor_promotion,
)
from utils.cloud_sync_impl.common import (
    _format_size,
    _normalize_cloud_media_key,
    _safe_int,
)
from utils.cloud_sync_impl.sync_writer import ChildOpHeld, WriteNoAnswerError
from utils.cloud_sync_impl.errors import (
    CloudImageBytesNotDesiredError,
    CloudSyncError,
)
from utils.cloud_sync_impl.image_files import (
    _build_worker_storage_path,
)
import utils.cloud_sync_impl.reconciliation.compare as compare
from utils.cloud_sync_impl.image_payloads import (
    _remote_image_payload,
)
from utils.cloud_sync_impl.image_policy import (
    _is_generated_cloud_image,
    cloud_image_bytes_desired,
)
from utils.cloud_sync_impl.media_signature import _path_stat_signature
from utils.cloud_sync_impl.preflight import _image_calibration_uuid
from utils.cloud_sync_impl.progress import (
    _cloud_sync_current_profiler,
    _cloud_sync_current_summary,
    _increment_sync_summary,
)
from utils.cloud_sync_impl.reconciliation.values import (
    _normalize_image_captured_at_for_cloud,
    _normalize_snapshot_value,
)
from utils.cloud_sync_impl.sample_source import (
    _cloud_to_desktop_sample_source,
    _split_legacy_sample_type_into_source,
)
from utils.cloud_sync_impl.sync_state import (
    mark_observation_child_pending,
    _clear_pending_image_promotion_key,
    _load_pending_image_promotion_key,
    _pending_original_key,
    _set_cloud_image_metadata_only_state,
    _set_pending_original_key,
)


def _upload_outcome_uncertain(error: BaseException) -> bool:
    """Whether bytes may have landed: a timeout, a lost connection or a worker 5xx.

    A definite refusal (a worker 4xx, a local preparation error, the byte
    gate) means nothing was stored, and a row created by this attempt may be
    rolled back.
    """
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, (requests.Timeout, requests.ConnectionError, WriteNoAnswerError)):
            return True
        if isinstance(current, CloudflareWorkerError):
            status = current.status_code
            return status is None or int(status) >= 500
        current = current.__cause__ or current.__context__
    return False


def should_push_local_image_to_cloud(image_row: dict | None) -> bool:
    row = dict(image_row or {})
    if _is_generated_cloud_image(row):
        return False
    source_role = str(row.get('source_role') or '').strip().lower()
    file_purpose = str(row.get('file_purpose') or '').strip().lower()
    if source_role == 'cloud_recovery_cache' or file_purpose == 'cache':
        # Cloud-imported rows are cached locally, but they are still the
        # canonical syncable image rows and must remain publishable so the
        # cloud copy can be preserved or restored.
        return True
    return True


def _prepared_item_remote_payload(
    image_row: dict,
    upload_path: str,
    storage_path: str,
    *,
    include_ai_crop: bool = True,
    include_upload_meta: bool = True,
) -> dict:
    normalized_key = _normalize_cloud_media_key(storage_path)
    payload = {
        'id': _normalize_snapshot_value(image_row.get('cloud_id')),
        'sort_order': _normalize_snapshot_value(image_row.get('sort_order')),
        'image_type': _normalize_snapshot_value(image_row.get('image_type')),
        'micro_category': _normalize_snapshot_value(image_row.get('micro_category')),
        'captured_at': _normalize_image_captured_at_for_cloud(
            image_row.get('captured_at'), local=True
        ),
        'calibration_uuid': _normalize_snapshot_value(_image_calibration_uuid(image_row)),
        'objective_name': _normalize_snapshot_value(image_row.get('objective_name')),
        'scale_microns_per_pixel': _normalize_snapshot_value(image_row.get('scale_microns_per_pixel')),
        'resample_scale_factor': _normalize_snapshot_value(image_row.get('resample_scale_factor')),
        'mount_medium': _normalize_snapshot_value(image_row.get('mount_medium')),
        'stain': _normalize_snapshot_value(image_row.get('stain')),
        'sample_type': _normalize_snapshot_value(image_row.get('sample_type')),
        # Compared against the same field on the remote payload — both sides
        # normalize to the desktop-canonical Title_Case form so lowercase
        # cloud values (`spore_print`) match Title_Case local values
        # (`Spore_print`) without triggering a false diff.
        'sample_source': _normalize_snapshot_value(
            _cloud_to_desktop_sample_source(image_row.get('sample_source'))
        ),
        'contrast': _normalize_snapshot_value(image_row.get('contrast')),
        'measure_color': _normalize_snapshot_value(image_row.get('measure_color')),
        'crop_mode': _normalize_snapshot_value(image_row.get('crop_mode')),
        'notes': _normalize_snapshot_value(image_row.get('notes')),
        'gps_source': _normalize_snapshot_value(
            None if image_row.get('gps_source') is None else bool(image_row.get('gps_source'))
        ),
        'storage_path': _normalize_snapshot_value(normalized_key or None),
        'original_filename': _normalize_snapshot_value(Path(str(upload_path or '').strip()).name or None),
    }
    if include_ai_crop:
        payload.update({
            'ai_crop_x1': _normalize_snapshot_value(image_row.get('ai_crop_x1')),
            'ai_crop_y1': _normalize_snapshot_value(image_row.get('ai_crop_y1')),
            'ai_crop_x2': _normalize_snapshot_value(image_row.get('ai_crop_x2')),
            'ai_crop_y2': _normalize_snapshot_value(image_row.get('ai_crop_y2')),
            'ai_crop_source_w': _normalize_snapshot_value(image_row.get('ai_crop_source_w')),
            'ai_crop_source_h': _normalize_snapshot_value(image_row.get('ai_crop_source_h')),
            'ai_crop_is_custom': _normalize_snapshot_value(image_row.get('ai_crop_is_custom')),
        })
    if include_upload_meta:
        payload.update({
            'upload_mode': _normalize_snapshot_value(image_row.get('upload_mode')),
            'source_width': _normalize_snapshot_value(image_row.get('source_width')),
            'source_height': _normalize_snapshot_value(image_row.get('source_height')),
            'stored_width': _normalize_snapshot_value(image_row.get('stored_width')),
            'stored_height': _normalize_snapshot_value(image_row.get('stored_height')),
            'stored_bytes': _normalize_snapshot_value(image_row.get('stored_bytes')),
        })
    return payload


def _remote_image_compare_payload(
    remote_image: dict | None,
    *,
    include_ai_crop: bool = True,
    include_upload_meta: bool = True,
) -> dict:
    """``_remote_image_payload`` without ``sync_key``, for push comparisons.

    ``sync_key`` is identity, not content: it is never sent on a PATCH, and a
    legacy cloud row has none, so comparing it would re-PATCH on every sync.
    """
    payload = _remote_image_payload(
        remote_image,
        include_ai_crop=include_ai_crop,
        include_upload_meta=include_upload_meta,
    )
    payload.pop('sync_key', None)
    return payload


# What a create sends but adoption cannot compare: the server id, the random
# reserved key and filename, and the fields that describe uploaded bytes.
_IMAGE_CREATE_COMPARE_EXCLUDED_KEYS = frozenset({
    'id', 'storage_path', 'original_filename',
    'upload_mode', 'source_width', 'source_height',
    'stored_width', 'stored_height', 'stored_bytes',
})


def _image_create_content_matches(client, img: dict, remote: dict) -> bool:
    """Whether ``remote`` holds the metadata a create of ``img`` uploads.

    Fails closed on every descriptive difference. The reserved
    ``storage_path`` is not compared: adoption reuses the remote row's key.
    """
    include_ai_crop = client._observation_images_support_ai_crop()
    expected = _prepared_item_remote_payload(
        img, str(img.get('filepath') or ''), '',
        include_ai_crop=include_ai_crop, include_upload_meta=False,
    )
    actual = _remote_image_compare_payload(
        remote, include_ai_crop=include_ai_crop, include_upload_meta=False,
    )
    # The create sends the sample fields normalized (``'Not_set'`` becomes
    # NULL; a legacy ``sample_type='Spore_print'`` moves to ``sample_source``),
    # so compare what it uploaded rather than the raw local columns.
    condition, source = _split_legacy_sample_type_into_source(
        img.get('sample_type'), img.get('sample_source'),
    )
    expected['sample_type'] = _normalize_snapshot_value(condition)
    expected['sample_source'] = _normalize_snapshot_value(_cloud_to_desktop_sample_source(source))
    if source and not client._observation_images_support_sample_source():
        # An older cloud without the column receives no sample_source.
        expected.pop('sample_source', None)
        actual.pop('sample_source', None)
    if not _image_calibration_uuid(img):
        expected.pop('calibration_uuid', None)
        actual.pop('calibration_uuid', None)
    if include_ai_crop and not client._observation_images_support_ai_crop_custom():
        expected.pop('ai_crop_is_custom', None)
        actual.pop('ai_crop_is_custom', None)
    for key in _IMAGE_CREATE_COMPARE_EXCLUDED_KEYS:
        expected.pop(key, None)
        actual.pop(key, None)
    return set(expected) == set(actual) and not compare.differing(compare.PHOTO, expected, expected, actual)




# ── Each photo's bytes: one operation per photo (redesign §11.4 R2b) ─────────

#: What a photo's bytes owe (``bytes_owed``): a row create with its upload, a
#: key attached to a cloud row that has none (an anchor promoted), the object
#: replaced under the row's key, or only the full-resolution original.
OWED_CREATE, OWED_ATTACH, OWED_REPLACE, OWED_ORIGINAL = 'create', 'attach', 'replace', 'original'
#: The keys of a file generation that identify its content.
GENERATION_STAT_KEYS = ('path', 'size', 'mtime_ns')


def file_generation(path_value, *, known: dict | None = None) -> dict | None:
    """The file's generation: its path, size, modification time and sha256
    (``None`` when it is missing). The digest of ``known`` (a generation
    acknowledged earlier) is reused while path, size and time are its own."""
    from utils.cloud_sync_impl.sync_writer import file_digest

    stat = _path_stat_signature(path_value)
    if not stat.get('exists') or stat.get('size') is None:
        return None
    generation = {key: stat.get(key) for key in GENERATION_STAT_KEYS}
    generation['exists'] = True
    known = dict(known or {})
    if known.get('sha256') and all(known.get(key) == generation[key] for key in GENERATION_STAT_KEYS):
        generation['sha256'] = known['sha256']
        return generation
    try:
        generation['sha256'] = file_digest(str(path_value))
    except OSError:
        return None
    return generation


def same_generation(acknowledged: dict | None, current: dict | None) -> bool:
    """Whether ``current`` is the file ``acknowledged`` names: the same path,
    size and time, or the same content (a digest acknowledged with it). A
    missing acknowledgement is never a match (no ``synced_at`` stands in);
    an ``unread`` one (the file could not be read when the photo was linked to
    a row with another object) is the first file read after it."""
    if not isinstance(acknowledged, dict) or not isinstance(current, dict):
        return False
    if acknowledged.get('unread'):
        return True
    if not acknowledged.get('exists', True) or not current.get('exists', True):
        return False
    if all(acknowledged.get(key) == current.get(key) for key in GENERATION_STAT_KEYS):
        return True
    return bool(acknowledged.get('sha256')) and acknowledged.get('sha256') == current.get('sha256')


def acknowledged_file(image_id: int) -> dict | None:
    """The photo's acknowledged file generation (wherever it was acknowledged)."""
    from database import observation_sync_state as state

    conn = get_connection()
    try:
        files = state.photo_media_signature_files(conn.cursor(), [int(image_id)])
        conn.commit()
    finally:
        conn.close()
    return files.get(int(image_id))


def _original_owed(client, observation_id: int, img: dict, remote: dict | None) -> bool:
    """The full-resolution original is owed while original sync is on, the
    photo has an eligible source within the size limit and its cloud row
    names no original, or names one whose upload was never confirmed here
    (a crash after the key was bound), so a failed original is owed again
    by every later visit of the photo."""
    if remote is None or 'original_storage_path' not in remote:
        return False
    named = _normalize_cloud_media_key(remote.get('original_storage_path'))
    if named and named != _pending_original_key(observation_id, _safe_int(img.get('id'))):
        return False
    if not is_full_resolution_original_sync_enabled():
        return False
    if not client._observation_images_support_original_storage_path():
        return False
    source = resolve_full_original_upload_source(img)
    if source is None:
        return False
    return not is_full_resolution_original_upload_too_large(str(source.get('source_path') or ''))


def bytes_owed(client, observation_id: int, img: dict, remote: dict | None, *,
               pending_unlinked: set[int]) -> tuple[str | None, dict | None]:
    """One photo's byte decision: ``(what is owed, the file generation read)``.

    Nothing is owed for a generated row, a recovery copy (its bytes are the
    cloud's), a photo whose cloud bytes are not wanted, or one without its
    file. An unlinked photo is created when the pending-upload rule selects
    it (``pending_unlinked``). A linked photo owes its key when its row has
    none, its object when its file is not the generation acknowledged here
    (no acknowledgement is no match), an unconfirmed key reservation when one
    is recorded, and else only a missing original."""
    local_id = _safe_int(img.get('id'))
    if local_id <= 0 or not should_push_local_image_to_cloud(img):
        return None, None
    role = str(img.get('source_role') or '').strip().lower()
    purpose = str(img.get('file_purpose') or '').strip().lower()
    if role == 'cloud_recovery_cache' or purpose == 'cache':
        return None, None
    # (The file the preparation reads: the working file, else its original.)
    filepath = str(img.get('filepath') or img.get('original_filepath') or '').strip()
    if not str(img.get('cloud_id') or '').strip():
        if local_id not in pending_unlinked:
            return None, None
        generation = file_generation(filepath)
        return (OWED_CREATE if generation else None), generation
    if not cloud_image_bytes_desired(observation_id, local_id, img):
        return None, None
    acknowledged = acknowledged_file(local_id)
    generation = file_generation(filepath, known=acknowledged)
    if generation is None or remote is None:
        return None, generation
    storage_path = _normalize_cloud_media_key(remote.get('storage_path'))
    if not storage_path:
        return OWED_ATTACH, generation
    if _load_pending_image_promotion_key(observation_id, local_id) == storage_path:
        return OWED_ATTACH, generation         # a promotion whose reserved key never got its bytes: resumed
    if not same_generation(acknowledged, generation):
        return OWED_REPLACE, generation
    if _original_owed(client, observation_id, img, remote):
        return OWED_ORIGINAL, generation
    return None, generation


def _prepare_photo(obs: dict, img: dict, prepare_photo_cb, progress) -> tuple[dict | None, object, list[str]]:
    """This photo's upload file (the UI's per-photo preparation, or the
    working file as it is)."""
    if not callable(prepare_photo_cb):
        return {'image_row': img, 'upload_path': img.get('filepath')}, None, []
    item, cleanup, warnings = prepare_photo_cb(obs, img, progress)
    return item, cleanup, list(warnings or [])


def push_photo_bytes(client, obs: dict, obs_cloud_id: str, img: dict, remote: dict | None, owed: str, *,
                     prepare_photo_cb=None, progress=None, warnings: list[str] | None = None,
                     original_summary: dict | None = None) -> None:
    """Send one photo's bytes: its preparation, its row create or key
    reservation, its object, its attachment and its original. Raises
    ``CloudSyncError`` when the photo's bytes did not go (the caller makes
    it wait); nothing here touches another photo. A failed upload keeps the
    row it created and its key: the next sync's create finds the row by its
    ``sync_key`` and uploads to that key.

    ``prepare_photo_cb(observation, image_row, progress_cb)`` returns
    ``(item, cleanup, warnings)`` for this one photo (``item`` ``None``: not
    prepared)."""
    obs_id = _safe_int(obs.get('id'))
    local_image_id = _safe_int(img.get('id'))
    warnings = warnings if isinstance(warnings, list) else []
    _increment_sync_summary(_cloud_sync_current_summary(), 'images_checked')
    if owed == OWED_ORIGINAL:
        _push_original(client, obs, obs_cloud_id, img, remote, {}, warnings, original_summary)
        return
    item, cleanup, prep_warnings = _prepare_photo(obs, img, prepare_photo_cb, progress)
    for warning in prep_warnings:
        print(f'[cloud_sync] Observation {obs_id}: {warning}')
        warnings.append(warning)
    try:
        if not item:
            raise CloudSyncError(f'image {local_image_id}: not prepared for cloud upload')
        upload_meta = dict(item.get('cloud_upload_meta') or {})
        img = {**dict(item.get('image_row') or img), **upload_meta}
        upload_path = str(item.get('upload_path') or img.get('filepath') or '').strip()
        if not upload_path:
            raise CloudSyncError(f'image {local_image_id}: no upload file')
        remote = dict(remote or {}) or None
        img_cloud_id = str((remote or {}).get('id') or '').strip()
        storage_path = _normalize_cloud_media_key((remote or {}).get('storage_path')) or _build_worker_storage_path(
            client.user_id, obs_cloud_id, img, upload_path)
        adopted = None
        promotion_key = ''
        if callable(progress):
            progress(f'Uploading cloud image {local_image_id}…')
        print(f'[cloud_sync] Observation {obs_id}: uploading cloud image bytes image_id={local_image_id} '
              f'cloud_image_id={img_cloud_id or "new"} owed={owed} storage_path={storage_path}')
        # (Before the row is created or its key reserved; the uploader asks
        # again before each object.)
        require_photo_bytes_allowed(obs_id, local_image_id, img_cloud_id)
        if owed == OWED_CREATE:
            img_cloud_id = client.push_image_metadata(img, obs_cloud_id, storage_path)
            adopted = take_adopted_child(client, 'observation_images', img_cloud_id)
            if adopted is not None:
                # This database's own row, linked without a write: its bytes
                # go to the row's reserved key (one object, never a new key).
                remote = adopted
                storage_path = _normalize_cloud_media_key(adopted.get('storage_path'))
            # Linked as soon as the row exists: a failed upload leaves a
            # linked photo whose unacknowledged file is owed again (to the
            # same key), and whose removal is an ordinary linked-row removal.
            _commit_photo_link(obs_id, local_image_id, img_cloud_id)
        elif owed == OWED_ATTACH:
            pending = _load_pending_image_promotion_key(obs_id, local_image_id)
            if pending and pending == _normalize_cloud_media_key((remote or {}).get('storage_path')):
                promotion_key = pending      # resumed: already reserved by an earlier attempt
            else:
                promotion_key = _reserve_anchor_promotion_key(client, obs_id, local_image_id, img_cloud_id,
                                                              storage_path)
            remote = {**dict(remote or {}), 'storage_path': promotion_key}
            # The row names a picture from here on: found without one later,
            # it was removed elsewhere (``adopt_released_pictures``).
            _set_cloud_image_metadata_only_state(obs_id, local_image_id, False)
        uploaded = False
        if adopted is None or (storage_path and not is_legacy_link(adopted)):
            # (A legacy recovery link, or a row adopted without a key, is
            # another database's row: its media are never written.)
            mark_child_create_pending(obs_id)
            try:
                key = client.upload_image_file(
                    upload_path, obs_cloud_id, img_cloud_id, storage_path=storage_path, upload_meta=upload_meta,
                    observation_id=obs_id, image_id=local_image_id,
                )
            except Exception as exc:
                if promotion_key and not _upload_outcome_uncertain(exc):
                    _rollback_anchor_promotion(client, obs_id, local_image_id, img_cloud_id, promotion_key)
                elif _upload_outcome_uncertain(exc):
                    mark_observation_child_pending(obs_id)
                raise
            if key is None:
                if promotion_key:
                    _rollback_anchor_promotion(client, obs_id, local_image_id, img_cloud_id, promotion_key)
                raise CloudSyncError(f'image {local_image_id}: its local file is missing; nothing uploaded')
            storage_path = _normalize_cloud_media_key(key or storage_path)
            uploaded = True
        if adopted is None:
            if remote and remote.get('original_filename'):
                img['original_filename'] = str(remote.get('original_filename') or '').strip()
            img['cloud_id'] = img_cloud_id      # confirmed by the verified id, never by a second create
            client.push_image_metadata(img, obs_cloud_id, storage_path, remote_row=remote,
                                       **({'attached': True} if uploaded else {}))
        _commit_photo_link(obs_id, local_image_id, img_cloud_id)
        if storage_path or str(img.get('image_type') or '').strip().lower() == 'microscope':
            _set_cloud_image_metadata_only_state(obs_id, local_image_id, not storage_path)
        if promotion_key:
            # Cleared last: until this device counts the photo as uploaded,
            # its key names bytes that unchecking it must still remove.
            _clear_pending_image_promotion_key(obs_id, local_image_id)
        if adopted is not None:
            if not storage_path:
                # Its bytes are an ordinary linked-row change for the next
                # push, never a write during adoption.
                mark_observation_child_pending(obs_id)
                raise CloudSyncError(f'image {local_image_id}: linked to its cloud row without bytes; '
                                     f'its upload is owed')
            if is_legacy_link(adopted):
                return              # another database's row: no original either
        original_key = (remote or {}).get('original_storage_path')
        if _original_owed(client, obs_id, img, {'original_storage_path': original_key}):
            _push_original(client, obs, obs_cloud_id, img, {**(remote or {}), 'id': img_cloud_id}, upload_meta,
                           warnings, original_summary)
        elif not _normalize_cloud_media_key(original_key):
            _record_original_skip(img, warnings, original_summary)
    finally:
        for warning in warnings:
            print(f'[cloud_sync] Observation {obs_id}: image {local_image_id}: {warning}')
        if callable(cleanup):
            try:
                cleanup()
            except Exception:
                pass


def require_photo_bytes_allowed(observation_id: int, image_id: int, cloud_id: str) -> None:
    """The one check of a photo's byte work, read again right before a row
    is created or a key reserved and before every object sent to the Worker
    (``SporelyCloudClient._photo_upload_worker``; encoding can take long):
    its cloud bytes are still wanted (``CloudImageBytesNotDesiredError``; a
    caller without the photo's identity is refused the same way), its row
    and the observation's binding are unchanged, no review locks it and no
    privacy narrowing waits (``ChildOpHeld``)."""
    from database import observation_sync_state as state
    from utils.cloud_sync_impl.disclosure import privacy_hold
    from utils.cloud_sync_impl.sync_commit import AUTOMATIC, review_lock

    observation_id, image_id = _safe_int(observation_id), _safe_int(image_id)
    if observation_id <= 0 or image_id <= 0:
        raise CloudImageBytesNotDesiredError(
            f'cloud image bytes require observation_id and image_id (obs={observation_id} image={image_id})')
    if not cloud_image_bytes_desired(observation_id, image_id):
        raise CloudImageBytesNotDesiredError(f'cloud image bytes not desired: obs={observation_id} image={image_id}')
    unit = state.photo_unit(cloud_id) if cloud_id else state.photo_unit(local_id=image_id)
    conn = get_connection()
    try:
        cursor = conn.cursor()
        row = cursor.execute('SELECT observation_id, cloud_id FROM images WHERE id = ?', (int(image_id),)).fetchone()
        reason = None
        if row is None or int(row[0] or 0) != int(observation_id) or not child_write_allowed(cursor, observation_id):
            reason = 'binding'
        elif str(row[1] or '').strip() != str(cloud_id or '').strip():
            reason = 'binding'
        elif review_lock(cursor, int(observation_id), [unit], AUTOMATIC):
            reason = 'review'
        elif privacy_hold(cursor, int(observation_id)):
            reason = 'privacy'
        conn.commit()
    finally:
        conn.close()
    if reason:
        raise ChildOpHeld(f'photo {image_id}: its bytes wait ({reason} changed since the decision)', reason=reason,
                          units=[unit])


def _commit_photo_link(observation_id: int, image_id: int, cloud_id: str) -> None:
    """The link and the cleared create markers commit together, only after
    the row's bytes (if any) were sent: a crash before this repeats the same
    create, which adopts."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        if not child_write_allowed(conn.cursor(), observation_id):
            # Unlinked, reset or edited since this push read the observation.
            conn.rollback()
            raise CloudSyncError(f'obs {observation_id}: changed during the image upload; left pending')
        previously_linked = bool(str((conn.execute('SELECT cloud_id FROM images WHERE id = ?', (image_id,))
                                      .fetchone() or [''])[0] or '').strip())
        linked = conn.execute(
            "UPDATE images SET cloud_id = ?, synced_at = ? WHERE id = ? AND observation_id = ? "
            "AND (TRIM(COALESCE(cloud_id, '')) = '' OR cloud_id = ?)",
            (cloud_id, datetime.now(timezone.utc).isoformat(), image_id, observation_id, cloud_id)).rowcount
        if not linked:
            # Moved to another observation, or linked elsewhere, meanwhile.
            conn.rollback()
            raise CloudSyncError(f'image {image_id}: moved or relinked during its upload; not linked')
        from database import observation_sync_state as state

        if not previously_linked:
            # A receipt from before the photo had a cloud row (a photo with no
            # bytes to send) never vouches for that row's object.
            state.forget_photo_media_signatures(conn.cursor(), image_ids=[image_id])
        clear_legacy_marker(conn, 'images', image_id)
        clear_child_create_pending(conn, observation_id)
        conn.commit()
    finally:
        conn.close()


def _record_original_skip(img: dict, warnings: list[str], original_summary: dict | None) -> None:
    """Why an uploaded photo sends no original (the sync summary counts it)."""
    source = resolve_full_original_upload_source(img)
    if not is_full_resolution_original_sync_enabled():
        metric = 'skipped_ineligible' if source is None else 'skipped_disabled'
    elif source is None:
        metric = 'skipped_ineligible'
    else:
        metric = 'skipped_too_large'
        source_path = str(source.get('source_path') or '').strip()
        try:
            size = int(Path(source_path).stat().st_size)
        except Exception:
            size = 0
        warnings.append(f"skipped original upload for image {img.get('id')} because "
                        f"{source.get('source_kind') or 'filepath'} is too large ({_format_size(size)} > "
                        f"{_format_size(FULL_RESOLUTION_ORIGINAL_UPLOAD_MAX_BYTES)})")
    profiler = _cloud_sync_current_profiler()
    if profiler is not None:
        try:
            getattr(profiler, f'record_original_upload_{metric}')()
        except Exception:
            pass
    if isinstance(original_summary, dict):
        original_summary[metric] = _safe_int(original_summary.get(metric)) + 1


def _object_is_stored(client, key: str) -> bool:
    """Whether storage holds the object of a key a row names (raises when it
    does not say). For a bound, unconfirmed original key: the source here may
    be a lesser copy by now, so a stored original is never written again."""
    try:
        status = client._get_media_worker().probe_object_status(key)
    except requests.RequestException as exc:
        raise CloudSyncError(f'object {key}: could not be checked in storage: {exc}') from exc
    if status not in (200, 206, 404):
        raise CloudSyncError(f'object {key}: could not be checked in storage (HTTP {status})')
    return status != 404


def _confirm_original(observation_id: int, image_id: int) -> None:
    _set_pending_original_key(observation_id, image_id, '')
    conn = get_connection()
    try:
        clear_child_create_pending(conn, observation_id)
        conn.commit()
    finally:
        conn.close()


def _push_original(client, obs: dict, obs_cloud_id: str, img: dict, remote: dict, upload_meta: dict,
                   warnings: list[str], original_summary: dict | None) -> None:
    """The photo's full-resolution original, its own outcome: a failure
    raises (the photo's row is decided; its original stays owed while the
    row names none, or names the key recorded here as unconfirmed, so the
    next visit sends it again)."""
    img_cloud_id = str(remote.get('id') or '')
    obs_id = _safe_int(obs.get('id'))
    local_image_id = _safe_int(img.get('id'))
    profiler = _cloud_sync_current_profiler()

    def _count(metric: str) -> None:
        if isinstance(original_summary, dict):
            original_summary[metric] = _safe_int(original_summary.get(metric)) + 1

    source = resolve_full_original_upload_source(img) or {}
    source_path = str(source.get('source_path') or '').strip()
    source_kind = str(source.get('source_kind') or '').strip() or 'filepath'
    try:
        source_size = int(Path(source_path).stat().st_size)
    except Exception:
        source_size = 0
    original_meta = {**dict(upload_meta or {}), 'source_role': source.get('source_role'),
                     'source_kind': source_kind, 'upload_mode': 'full', 'upload_variant': 'original'}
    require_photo_bytes_allowed(obs_id, local_image_id, img_cloud_id)
    # (A key the row already names is this device's own unconfirmed one.)
    key = _normalize_cloud_media_key(remote.get('original_storage_path'))
    if key and _object_is_stored(client, key):
        _confirm_original(obs_id, local_image_id)       # it landed, only its answer was lost: never sent over
        return
    # A crash from here on re-dirties the observation (it may be settled).
    mark_child_create_pending(obs_id)
    try:
        if not key:
            # Bound before the private upload so the Worker can verify the
            # image identity against this exact key; recorded here as
            # unconfirmed before that, until the object is stored.
            key = client._build_original_storage_path(obs_cloud_id, img_cloud_id, source_path)
            _set_pending_original_key(obs_id, local_image_id, key)
            client.set_image_original_storage_path(img_cloud_id, key)
        uploaded = client.upload_original_image_file(
            source_path, obs_cloud_id, img_cloud_id, storage_path=key, upload_meta=original_meta,
            observation_id=obs_id, image_id=local_image_id,
        )
        if not _normalize_cloud_media_key(uploaded):
            raise CloudSyncError(f'image {local_image_id}: its original source is missing; nothing uploaded')
        _confirm_original(obs_id, local_image_id)
    except ChildOpHeld:
        raise                       # not sent: its key waits, still owed
    except CloudSyncError as exc:
        if not _upload_outcome_uncertain(exc):
            # Refused: no object stays behind the key, and the row stops
            # naming it (unanswered, or not cleaned up, it stays owed).
            try:
                client._storage_remove([key])
                client._patch(f'observation_images?id=eq.{img_cloud_id}&user_id=eq.{client.user_id}'
                              f'&original_storage_path=eq.{quote(key, safe="")}',
                              {'original_storage_path': None}, write='photo.storage_keys')
                _set_pending_original_key(obs_id, local_image_id, '')
            except CloudSyncError as cleanup:
                warnings.append(f'original of image {local_image_id} not cleaned up: {cleanup}')
        if profiler is not None:
            try:
                profiler.record_original_upload_failed()
            except Exception:
                pass
        _count('failed_uploads')
        message = f'original upload failed for image {local_image_id} from {source_kind}: {exc}'
        warnings.append(message)
        raise CloudSyncError(message) from exc
    if _normalize_cloud_media_key(uploaded):
        if profiler is not None:
            try:
                profiler.record_original_upload_success(source_size)
            except Exception:
                pass
        _count('uploaded')
        print(f'[cloud_sync] Observation {obs_id}: original upload source for image {local_image_id} was {source_kind}')
