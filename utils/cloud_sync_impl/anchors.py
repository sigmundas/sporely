"""Remote side of metadata-only microscope anchors: ensure, owner-sync
parents, retirement, tombstone cancellation and anchor promotion helpers.

The local pull-side anchor insert stays with image pull and materialization.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S5 of the cloud-sync extraction.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from database.models import ImageDB
from database.schema import get_connection
from utils.r2_storage import media_variant_key

import utils.cloud_sync_impl.reconciliation.compare as compare
from utils.cloud_sync_impl.capabilities import (
    METADATA_PURPOSE_OWNER_SYNC,
    METADATA_PURPOSE_PUBLIC_MICROSCOPY,
    _owner_sync_parents_supported,
    _remote_metadata_purpose,
)
from utils.cloud_sync_impl.common import _normalize_cloud_media_key, _safe_int
from utils.cloud_sync_impl.child_identity import (
    clear_child_create_pending,
    clear_legacy_marker,
    create_child_row,
    is_legacy_link,
    mark_child_create_pending,
)
from utils.cloud_sync_impl.errors import (
    ChildAdoptionConflictError,
    CloudSyncError,
)
from utils.cloud_sync_impl.image_policy import (
    cloud_image_bytes_desired,
    microscope_image_requires_owner_sync_anchor,
    microscope_image_requires_public_spore_anchor,
)
from utils.cloud_sync_impl.preflight import _image_calibration_uuid
from utils.cloud_sync_impl.progress import _cloud_sync_current_summary, _increment_sync_summary
from utils.cloud_sync_impl.sync_state import (
    _clear_pending_image_promotion_key,
    _cloud_metadata_only_image_ids,
    _load_pending_image_promotion_key,
    _set_cloud_image_metadata_only_state,
    _store_pending_image_promotion_key,
)


def _reserve_anchor_promotion_key(
    client: 'SporelyCloudClient',
    observation_id: int | str,
    local_image_id: int,
    cloud_image_id: str,
    storage_path: str,
) -> str:
    """Reserve the Worker key on an existing metadata-only anchor row.

    First step of the linked-anchor → byte-backed promotion: the local image
    already has a valid ``cloud_id``, the remote row is owned and live, but
    its ``storage_path`` is NULL. Promotion keeps that cloud identity and
    binds the intended byte key to it — it never creates a second
    ``observation_images`` row.

    The local pending marker is written BEFORE the remote PATCH so an
    interruption anywhere leaves a recoverable trail:

    * crash before the PATCH → the remote row is still a clean NULL anchor;
      the marker is stale but harmless (the next attempt overwrites it).
    * crash after the PATCH → the remote row carries the reserved key with
      no bytes behind it; the marker forces the next sync to treat that
      non-NULL storage_path as unconfirmed and upload the bytes anyway.

    Raises ``CloudSyncError`` when the conditional reservation matched no
    row (the row is no longer a bare anchor — concurrent writer, or remote
    state diverged from the cached rows). The observation stays dirty and
    the next sync re-reads remote state before deciding again.
    """
    normalized_key = _normalize_cloud_media_key(storage_path)
    # The observation is already stamped synced, and the image is linked, so
    # no dirty scan would find an interrupted promotion: this marker makes the
    # next push re-dirty the observation (cleared by the image's link commit).
    mark_child_create_pending(observation_id)
    _store_pending_image_promotion_key(observation_id, local_image_id, normalized_key)
    if not client.reserve_image_storage_path_for_promotion(cloud_image_id, normalized_key):
        _clear_pending_image_promotion_key(observation_id, local_image_id)
        raise CloudSyncError(
            f'anchor promotion for cloud image {cloud_image_id}: reservation '
            f'matched no row (storage_path no longer NULL or row not owned); '
            f'will retry with fresh remote state on the next sync'
        )
    return normalized_key


def _rollback_anchor_promotion(
    client: 'SporelyCloudClient',
    observation_id: int | str,
    local_image_id: int,
    cloud_image_id: str,
    reserved_key: str,
) -> bool:
    """End an anchor promotion that did not complete (it failed, or its
    bytes are no longer wanted): restore the clean anchor.

    Removes the full and thumb objects, then releases the reservation —
    restoring ``storage_path`` to NULL only when the row still carries the
    key reserved by this attempt. The metadata-anchor row itself is never
    deleted. When a step cannot be confirmed (``False``) the reservation and
    the pending marker stay, the one trail to objects that may still be
    stored: the next sync resumes the upload onto that key, or removes it
    when the bytes are not wanted.
    """
    try:
        client._storage_remove([
            reserved_key,
            media_variant_key(reserved_key, 'thumb'),
        ])
    except Exception as exc:
        print(
            f'[cloud_sync] anchor promotion rollback: object cleanup failed for '
            f'{reserved_key}: {exc}; keeping its reservation for the next sync'
        )
        return False
    # (First: this device empties the row, no removal elsewhere.)
    _set_cloud_image_metadata_only_state(observation_id, local_image_id, True)
    try:
        released = client.release_image_storage_path_reservation(
            cloud_image_id, reserved_key,
        )
    except Exception as exc:
        print(
            f'[cloud_sync] anchor promotion rollback: could not release the '
            f'reservation for cloud image {cloud_image_id}: {exc}; keeping '
            f'the pending marker so the retry re-uploads instead of '
            f'trusting the reserved storage_path'
        )
        return False
    if not released:
        # Emptied elsewhere: a removal (``adopt_released_pictures``).
        _set_cloud_image_metadata_only_state(observation_id, local_image_id, False)
        print(
            f'[cloud_sync] anchor promotion rollback: cloud image '
            f'{cloud_image_id} no longer carries the reserved key '
            f'{reserved_key}; leaving remote state untouched'
        )
    _clear_pending_image_promotion_key(observation_id, local_image_id)
    return bool(released)


def release_unwanted_promotion(client: 'SporelyCloudClient', observation_id: int, local_image_id: int,
                               remote_row: dict) -> bool:
    """Remove the objects of a promotion that never completed when the
    photo's cloud bytes are no longer wanted (unchecked after a failed
    upload), and demote its row to the file-less anchor, whether or not
    measurements still need that row. Returns whether the row was demoted;
    raises ``CloudSyncError`` when the removal is not confirmed."""
    reserved = _load_pending_image_promotion_key(observation_id, local_image_id)
    if not reserved or reserved != _normalize_cloud_media_key(remote_row.get('storage_path')) \
            or cloud_image_bytes_desired(observation_id, local_image_id):
        return False
    if not _rollback_anchor_promotion(client, observation_id, local_image_id, str(remote_row.get('id')), reserved):
        raise CloudSyncError(f'image {local_image_id}: its unwanted cloud bytes were not removed; tried again '
                             f'by the next sync')
    return True


# Column subset that is safe to send on a metadata-only microscope image
# insert. Excludes storage_path (NULL), observation_id/user_id (set
# explicitly by the helper), and original_filename (derived). desktop_id is
# retired as an identity and never sent.
_METADATA_ONLY_IMG_FIELDS = [
    'sort_order', 'image_type', 'micro_category', 'objective_name',
    'calibration_uuid',
    'scale_microns_per_pixel', 'resample_scale_factor',
    'mount_medium', 'stain', 'sample_type', 'sample_source',
    'contrast', 'measure_color',
    'crop_mode', 'notes',
    'gps_source',
    'ai_crop_x1', 'ai_crop_y1', 'ai_crop_x2', 'ai_crop_y2',
    'ai_crop_source_w', 'ai_crop_source_h', 'ai_crop_is_custom',
]


def _metadata_only_microscope_image_payload(
    client: 'SporelyCloudClient',
    obs_cloud_id: str,
    image_row: dict,
) -> dict:
    row = dict(image_row or {})
    payload = {
        field: row.get(field)
        for field in _METADATA_ONLY_IMG_FIELDS
        if field in row
    }
    calibration_uuid = _image_calibration_uuid(row)
    if calibration_uuid:
        payload['calibration_uuid'] = calibration_uuid
    else:
        payload.pop('calibration_uuid', None)
    payload.update({
        'image_type': 'microscope',
        'storage_path': None,
        'observation_id': obs_cloud_id,
        'user_id': client.user_id,
        'original_filename': (
            str(row.get('original_filename') or '').strip()
            or Path(str(row.get('filepath') or '')).name
            or None
        ),
    })
    if payload.get('gps_source') is not None:
        payload['gps_source'] = bool(payload['gps_source'])
    if hasattr(client, '_observation_images_support_ai_crop'):
        try:
            if not client._observation_images_support_ai_crop():
                for key in (
                    'ai_crop_x1', 'ai_crop_y1', 'ai_crop_x2', 'ai_crop_y2',
                    'ai_crop_source_w', 'ai_crop_source_h',
                ):
                    payload.pop(key, None)
        except Exception:
            pass
    if hasattr(client, '_observation_images_support_ai_crop_custom'):
        try:
            if not client._observation_images_support_ai_crop_custom():
                payload.pop('ai_crop_is_custom', None)
        except Exception:
            pass
    return payload


def _cancel_microscope_anchor_tombstones(observation_id: int, local_image_id: int, cloud_image_id: str) -> None:
    """Forget the queued removal of an anchor row that is needed, only while
    the photo is still linked to that row in that observation (one
    statement: a photo moved since the read queued the removal of its old
    row, which stays)."""
    conn = get_connection()
    try:
        conn.execute(
            'DELETE FROM image_tombstones WHERE deleted_cloud_id = ? AND EXISTS '
            '(SELECT 1 FROM images WHERE id = ? AND observation_id = ? AND cloud_id = ?)',
            (str(cloud_image_id), int(local_image_id), int(observation_id), str(cloud_image_id)))
        conn.commit()
    finally:
        conn.close()


def _remote_image_row_matches_anchor_payload(
    remote_row: dict,
    payload: dict,
    *,
    metadata_only: bool,
) -> bool:
    remote = dict(remote_row or {})
    for field in _METADATA_ONLY_IMG_FIELDS:
        if field not in payload:
            continue
        if not compare.same_photo(field, payload.get(field), remote.get(field)):
            return False
    if str(remote.get('image_type') or '').strip().lower() != 'microscope':
        return False
    if str(remote.get('deleted_at') or '').strip():
        return False
    if metadata_only:
        if _normalize_cloud_media_key(remote.get('storage_path')):
            return False
        if _normalize_cloud_media_key(remote.get('original_storage_path')):
            return False
    return True


def _ensure_metadata_only_microscope_image_for_public_spores(
    client: 'SporelyCloudClient',
    obs_local_id: int,
    obs_cloud_id: str,
    image_row: dict,
    *,
    remote_images: list[dict] | None = None,
    write_purpose=None,
) -> str | None:
    """Create or reuse a metadata-only cloud row for a microscope image.

    The row anchors ``spore_measurements.image_id`` without uploading the
    microscope frame. It has ``storage_path = NULL`` and
    ``image_type = 'microscope'``, which the web migration
    ``20260706100000_add_metadata_only_microscope_images.sql`` explicitly
    allows and hides from public image galleries. Public sporePoints /
    mosaic tile RPCs still see the row because they don't require
    ``storage_path``.

    Contract:
    * Only microscope images qualify. Non-microscope rows are skipped —
      the cloud CHECK constraint would reject them anyway.
    * Only images that have at least one *public-eligible* spore
      measurement locally (``length_um`` and ``width_um`` present, and
      the measurement_type is one of NULL/''/'manual'/'spore'/'spores')
      get an anchor. This avoids polluting the cloud with anchors that
      can never contribute to public sporePoints.
    * Idempotent — the local ``cloud_id`` is validated against the current
      remote rows of the observation (deleted rows included). A linked row
      whose cloud copy is gone or sits under another observation is never
      re-created or re-parented (:class:`ChildAdoptionConflictError`). An
      unlinked image is created with its ``sync_key`` through
      ``create_child_row``, which links this database's own copy without a
      write when the create already landed.
    * Never uploads image bytes. Never calls ``upload_image_file`` or
      the R2 client — the caller can guarantee "no full microscope
      source uploads" simply by using this helper.

    Returns the cloud id (str) on success, or ``None`` when the row was
    skipped. Auth / temporary-unavailable errors propagate so the
    caller can abort the whole backfill cleanly.
    """
    if not obs_cloud_id:
        print(
            f'[cloud_sync] Mosaic image metadata: skip '
            f'local_image=? obs={obs_local_id} reason=no_obs_cloud_id',
            flush=True,
        )
        return None

    row = dict(image_row or {})
    local_image_id = _safe_int(row.get('id'))
    if local_image_id <= 0:
        print(
            f'[cloud_sync] Mosaic image metadata: skip '
            f'local_image=? obs={obs_local_id} reason=no_local_id',
            flush=True,
        )
        return None

    image_type = str(row.get('image_type') or '').strip().lower()
    if image_type != 'microscope':
        print(
            f'[cloud_sync] Mosaic image metadata: skip '
            f'local_image={local_image_id} reason=not_microscope',
            flush=True,
        )
        return None

    # Two separate intents may require a parent: public spore data, and —
    # only on a server with the owner-sync capability — the owner's own
    # cross-device measurements of any type.
    public_required = microscope_image_requires_public_spore_anchor(local_image_id)
    # Probe the server only when this image actually needs an owner-sync
    # parent: observations without such images issue no extra request.
    owner_sync_supported = bool(
        not public_required
        and microscope_image_requires_owner_sync_anchor(local_image_id)
        and not (cloud_image_bytes_desired(obs_local_id, local_image_id, row) and not row.get('cloud_id'))
        and _owner_sync_parents_supported(client)
    )
    if not public_required:
        if not owner_sync_supported:
            print(
                f'[cloud_sync] Mosaic image metadata: skip '
                f'local_image={local_image_id} reason=no_public_spore_measurements',
                flush=True,
            )
            return None
        if not microscope_image_requires_owner_sync_anchor(local_image_id):
            print(
                f'[cloud_sync] Mosaic image metadata: skip '
                f'local_image={local_image_id} reason=no_measurements',
                flush=True,
            )
            return None
        # An image whose bytes the owner keeps in the cloud gets its cloud row
        # from the ordinary upload; a metadata-only parent is for images whose
        # bytes are deliberately excluded (observation 917, image 7305).
        if cloud_image_bytes_desired(obs_local_id, local_image_id, row) and not row.get('cloud_id'):
            print(
                f'[cloud_sync] Mosaic image metadata: skip '
                f'local_image={local_image_id} reason=bytes_upload_provides_parent',
                flush=True,
            )
            return None
    # For an owner-sync parent the capability is already confirmed. For a
    # public-spore parent it is resolved below, once we know whether a
    # no-byte row is involved at all.
    desired_purpose = METADATA_PURPOSE_OWNER_SYNC if owner_sync_supported else None

    # Missing local source file is informational, not a hard skip: we
    # still want the metadata row so the measurement lands in public
    # sporePoints. The mosaic pusher will separately skip the tile.
    filepath = str(row.get('filepath') or '').strip()
    if filepath and not Path(filepath).exists():
        print(
            f'[cloud_sync] Mosaic image metadata: note '
            f'local_image={local_image_id} reason=missing_source_file',
            flush=True,
        )

    existing_local_cloud_id = str(row.get('cloud_id') or '').strip()
    remote_rows = [dict(remote or {}) for remote in (remote_images or [])]
    if remote_images is None:
        puller = getattr(client, 'pull_image_metadata', None)
        if callable(puller):
            try:
                remote_rows = [
                    dict(remote or {})
                    for remote in (
                        puller(obs_cloud_id, include_deleted_for_sync=True) or []
                    )
                ]
            except TypeError:
                remote_rows = [
                    dict(remote or {})
                    for remote in (puller(obs_cloud_id) or [])
                ]

    remote_by_id = {
        str(remote.get('id') or '').strip(): remote
        for remote in remote_rows
        if str(remote.get('id') or '').strip()
    }
    remote_row = None
    if existing_local_cloud_id:
        candidate = remote_by_id.get(existing_local_cloud_id)
        if (
            candidate is None
            or str(candidate.get('observation_id') or '').strip() != str(obs_cloud_id)
        ):
            # A linked row is never re-created or re-parented: its cloud copy
            # is gone (deletion flow) or belongs to another observation.
            raise ChildAdoptionConflictError(
                f'image {local_image_id}: linked cloud image {existing_local_cloud_id} '
                f'is not a row of observation {obs_cloud_id}; refusing to re-create '
                f'or re-parent its anchor',
                table='observation_images', cloud_id=existing_local_cloud_id,
                reason='missing' if candidate is None else 'parent',
            )
        if str(candidate.get('deleted_at') or '').strip():
            # Deleted in the cloud: never resurrected by an ordinary sync. An
            # explicit restore republishes the image as a new keyed row.
            raise ChildAdoptionConflictError(
                f'image {local_image_id}: linked cloud image {existing_local_cloud_id} '
                f'was deleted in the cloud; never resurrected',
                table='observation_images', cloud_id=existing_local_cloud_id,
                reason='deleted',
            )
        remote_row = candidate

    payload = _metadata_only_microscope_image_payload(
        client, obs_cloud_id, row,
    )
    # A public-spore parent needs its `public_microscopy` marker on a server
    # with the capability, or that server treats it as not public (NULL fails
    # closed, sporePoints included). Probe (cached per client) only when a
    # no-byte row is being created or already exists; byte-backed rows ignore
    # the marker.
    if public_required and (
        remote_row is None
        or not _normalize_cloud_media_key(remote_row.get('storage_path'))
    ) and _owner_sync_parents_supported(client):
        desired_purpose = METADATA_PURPOSE_PUBLIC_MICROSCOPY
    if desired_purpose:
        payload['metadata_purpose'] = desired_purpose
    if remote_row:
        remote_cloud_id = str(remote_row.get('id') or '').strip()
        # Keep an existing metadata-only parent's purpose current (a spore
        # added or removed changes it). Bytes present: the marker is
        # irrelevant and left alone. Unchanged: no write.
        if (
            desired_purpose
            and not _normalize_cloud_media_key(remote_row.get('storage_path'))
            and _remote_metadata_purpose(client, remote_row) != desired_purpose
        ):
            # The row's own pinned write (its review lock and privacy hold
            # included), like any other change of a photo row: the child
            # reconciler's ``write_purpose``.
            if write_purpose is None:
                raise CloudSyncError(f'image {local_image_id}: its anchor purpose is owed and no row writer was given')
            write_purpose(remote_row, desired_purpose)
        # (Already linked: validated, never linked again. A removal still
        # queued is the removal sender's, ``photo_release.release_picture``.)
        _set_cloud_image_metadata_only_state(
            obs_local_id,
            local_image_id,
            not bool(_normalize_cloud_media_key(remote_row.get('storage_path'))),
        )
        print(
            f'[cloud_sync] Mosaic image metadata: linked '
            f'local_image={local_image_id} cloud_image={remote_cloud_id} (validated)',
            flush=True,
        )
        return remote_cloud_id

    print(
        f'[cloud_sync] Mosaic image metadata: create '
        f'local_image={local_image_id} obs={obs_local_id} '
        f'cloud_obs={obs_cloud_id} type=microscope storage_path=NULL',
        flush=True,
    )

    def content_matches(remote: dict) -> bool:
        if not _remote_image_row_matches_anchor_payload(remote, payload, metadata_only=False):
            return False
        if desired_purpose and not _normalize_cloud_media_key(remote.get('storage_path')):
            return _remote_metadata_purpose(client, remote) == desired_purpose
        return True

    cloud_image_id, adopted = create_child_row(
        client,
        'observation_images',
        row,
        payload,
        parent_cloud_id=obs_cloud_id,
        content_matches=content_matches,
        summary=_cloud_sync_current_summary(),
        count_adoption=False,
    )
    adopted_storage_path = _normalize_cloud_media_key((adopted or {}).get('storage_path'))
    if (
        adopted_storage_path
        and not is_legacy_link(adopted)
        and cloud_image_bytes_desired(obs_local_id, local_image_id, row)
    ):
        # This database's own byte-backed row whose bytes were never confirmed
        # locally: the image upload links it after sending them to its key.
        print(
            f'[cloud_sync] Mosaic image metadata: skip '
            f'local_image={local_image_id} cloud_image={cloud_image_id} '
            f'reason=byte_upload_completes_adopted_row',
            flush=True,
        )
        return None

    if adopted is not None:
        _increment_sync_summary(_cloud_sync_current_summary(), 'images_adopted')
    _commit_anchor_link(obs_local_id, local_image_id, cloud_image_id)
    _cancel_microscope_anchor_tombstones(obs_local_id, local_image_id, cloud_image_id)
    _set_cloud_image_metadata_only_state(obs_local_id, local_image_id, not adopted_storage_path)
    print(
        f'[cloud_sync] Mosaic image metadata: linked '
        f'local_image={local_image_id} cloud_image={cloud_image_id}'
        f'{" (no cloud write)" if adopted is not None else ""}',
        flush=True,
    )
    return cloud_image_id


def _commit_anchor_link(obs_local_id: int, local_image_id: int, cloud_image_id: str) -> None:
    """Commit a new anchor link with its cleared create markers, together."""
    from database.observation_sync_state import child_write_allowed

    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        linked = 0
        if child_write_allowed(conn.cursor(), int(obs_local_id)):
            # Only the unlinked photo of this observation the create was
            # made for (a photo moved meanwhile keeps its id, not its parent).
            linked = conn.execute(
                "UPDATE images SET cloud_id = ?, synced_at = ? WHERE id = ? AND observation_id = ? "
                "AND TRIM(COALESCE(cloud_id, '')) = ''",
                (str(cloud_image_id), datetime.now(timezone.utc).isoformat(), int(local_image_id),
                 int(obs_local_id)),
            ).rowcount
        if not linked:
            conn.rollback()
            raise CloudSyncError(f'image {local_image_id}: moved, relinked or edited while its anchor was '
                                 f'created; not linked')
        clear_legacy_marker(conn, 'images', int(local_image_id))
        clear_child_create_pending(conn, int(obs_local_id))
        conn.commit()
    finally:
        conn.close()


def retire_unneeded_owner_sync_parent(
    client: 'SporelyCloudClient',
    obs_local_id: int,
    image_row: dict,
    remote_images: list[dict],
    remote_measurements: list[dict],
) -> bool:
    """Queue a cloud-copy removal of an owner-sync parent nothing needs (one
    photo row's decision in the child reconciler).

    Retires the parent only when it is provably unnecessary everywhere:

    * the server has the capability and marks the row ``owner_sync`` (a
      legacy or public-microscopy parent keeps its existing lifecycle);
    * it is a live metadata-only row (no bytes) and the owner has not asked
      for the image's bytes to be kept in the cloud;
    * the image has no local measurements AND the observation's coherent
      read holds none on it (``remote_measurements``) — a device that simply
      has not downloaded the measurements yet must never retire the parent
      that carries them.

    It only queues the removal; the observation's removal sender sends it on
    a later sync. A later measurement revives the parent through
    `_cancel_microscope_anchor_tombstones`.
    """
    local_image_id = _safe_int(image_row.get('id'))
    cloud_image_id = str(image_row.get('cloud_id') or '').strip()
    if local_image_id <= 0 or not cloud_image_id:
        return False
    # Cheap local checks first: no request unless this is a recorded
    # metadata-only parent that nothing local needs any more.
    if local_image_id not in _cloud_metadata_only_image_ids(obs_local_id):
        return False
    if cloud_image_bytes_desired(obs_local_id, local_image_id, image_row):
        return False
    if microscope_image_requires_owner_sync_anchor(local_image_id):
        return False
    remote = next(
        (dict(r) for r in (remote_images or []) if str(r.get('id') or '').strip() == cloud_image_id),
        None,
    )
    if (
        remote is None
        or _normalize_cloud_media_key(remote.get('storage_path'))
        or str(remote.get('deleted_at') or '').strip()
    ):
        return False
    if not _owner_sync_parents_supported(client):
        return False
    if _remote_metadata_purpose(client, remote) != METADATA_PURPOSE_OWNER_SYNC:
        return False
    if any(str((m or {}).get('image_id') or '').strip() == cloud_image_id for m in remote_measurements or []):
        return False
    queued = ImageDB.queue_image_tombstone_for_local_image(local_image_id)
    if queued:
        print(
            f'[cloud_sync] Owner-sync parent retired: local_image={local_image_id} '
            f'cloud_image={cloud_image_id} (no measurements on any device)',
            flush=True,
        )
    return bool(queued)
