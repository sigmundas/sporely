"""The queued photo removals of an observation, and the removal of a picture alone.

``push_observation_photo_removals`` sends them; a photo no measurement needs is
removed with its row (``reconcile_child.send_photo_tombstone``).

Measurements hang on their photo's cloud row, so removing the cloud copy of
a measured microscope photo (unticked here, or deleted on the web) removes
only the picture: the server clears and retires its keys in one transaction
(``release_observation_image_bytes``), its objects are deleted, and the row
goes on as the file-less anchor of its measurements.

* ``release_picture`` does it for a removal queued here. What is asked for is
  written down first, so a lost answer, or objects not deleted yet, are
  finished by the next sync under the same id.
* ``adopt_released_pictures`` takes over a removal made elsewhere: the photo
  is unticked here, or the next sync would upload the picture again.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from database import observation_sync_state as state
from database.models import ImageDB
from utils.cloud_sync_impl.anchors import _cancel_microscope_anchor_tombstones
from utils.cloud_sync_impl.capabilities import (
    METADATA_PURPOSE_OWNER_SYNC,
    METADATA_PURPOSE_PUBLIC_MICROSCOPY,
)
from utils.cloud_sync_impl.common import _normalize_cloud_media_key, _safe_int
from utils.cloud_sync_impl.errors import (
    CloudSyncError,
    is_cloud_auth_error,
    is_cloud_temporary_unavailable_error,
)
from utils.cloud_sync_impl.image_policy import (
    _add_cloud_image_storage_excluded_image_id,
    _mark_cloud_image_storage_intent_initialized,
    _remove_cloud_image_storage_excluded_image_id,
    cloud_image_bytes_desired,
    microscope_image_requires_owner_sync_anchor,
    microscope_image_requires_public_spore_anchor,
    should_pull_cloud_image_to_desktop,
)
from utils.cloud_sync_impl.reconcile_child import (
    TOMBSTONE_MOVED,
    TOMBSTONE_NOTHING,
    TOMBSTONE_SENT,
    _bound_account,
    _in_flight_bound_passed,
    _read_row,
    _retained_image_id,
    baseline_photos,
    photo_baseline_of,
    send_photo_tombstone,
    settle_outstanding,
)
from utils.cloud_sync_impl.sync_commit import (
    AUTOMATIC,
    complete_unsent_removal,
    drop_moved_removal,
    review_lock,
)
from utils.cloud_sync_impl.sync_state import (
    _clear_pending_image_promotion_key,
    _cloud_metadata_only_image_ids,
    _image_releases,
    _load_image_release,
    _set_cloud_image_metadata_only_state,
    _set_pending_original_key,
    _store_image_release,
    _with_state_cursor,
    mark_observation_media_dirty,
)
from utils.cloud_sync_impl.sync_summary import _cloud_sync_current_summary, _increment_sync_summary
from utils.cloud_sync_impl.sync_writer import ChildOpHeld, WriteNoAnswerError

#: What became of a queued removal whose photo's measurements need its row,
#: beside ``reconcile_child.TOMBSTONE_*``: only its picture is gone.
TOMBSTONE_RELEASED = 'released'


def push_observation_photo_removals(client, observation_id: int, obs_cloud_id: str, *,
                                    media: bool = True) -> list[str]:
    """Send the queued removals of one observation's photos (the record the
    local deletion writes, ``image_tombstones``, queued under this
    observation or its cloud id), one row at a time, as child operations: a
    PATCH of ``deleted_at`` pinned to the row's ``row_version`` and its
    parent, under the review lock and privacy hold, recorded before it is
    sent and settled from that record (redesign §11.4 R2a; R1 review item 2,
    S4b 2.3). Part of the observation's own push (one photo's timeout stops
    only this observation); the quiet sync selects an observation with a
    queued removal. A row already removed in the cloud is acknowledged with
    no write; one moved to another observation is not this removal's.
    ``media``: the push sends pictures too. Returns warnings; held rows stay
    queued."""
    from database.models import list_pending_image_tombstones, mark_image_tombstone_synced

    warnings: list[str] = []
    bound = _bound_account()
    if bound and bound != str(getattr(client, 'user_id', '') or '').strip():
        # Another account's client: its reads would not see this database's
        # photos, which is no evidence that they are gone.
        return ['photo removals not sent: the signed-in account is not the one this database syncs with']
    sent = 0
    warnings.extend(finish_cancelled_releases(client, observation_id, media=media))
    for tombstone in list_pending_image_tombstones():
        cloud_image_id = str(tombstone.get('deleted_cloud_id') or '').strip()
        if not cloud_image_id or not (
                _safe_int(tombstone.get('local_observation_id')) == int(observation_id)
                or str(tombstone.get('deleted_observation_cloud_id') or '').strip() == str(obs_cloud_id or '').strip()):
            continue
        if str(tombstone.get('intent') or '') != 'local':
            # Not the user's removal here (observed, or of unknown origin: an
            # older build's record): never sent, completed (owner decision
            # 2026-12-22); only while it is still that record (a removal the
            # user makes meanwhile is the user's).
            complete_unsent_removal(cloud_image_id)
            continue
        local_image_id = _safe_int(tombstone.get('local_image_id')) or _retained_image_id(cloud_image_id)
        if local_image_id > 0 and (
            microscope_image_requires_public_spore_anchor(local_image_id)
            or microscope_image_requires_owner_sync_anchor(local_image_id)
            or _cloud_measurements_need_row(client, cloud_image_id)
        ):
            # Its measurements need its row: only the picture leaves the cloud.
            remove = lambda: release_picture(client, observation_id, obs_cloud_id, local_image_id,  # noqa: E731
                                             cloud_image_id)
        else:
            remove = lambda: send_photo_tombstone(client, tombstone)  # noqa: E731
        try:
            outcome = remove()
            if outcome == TOMBSTONE_SENT:
                sent += 1               # (its queue entry was completed with the acknowledgement)
            elif outcome == TOMBSTONE_RELEASED:
                pass                    # (its queue entry ended with the release)
            elif outcome == TOMBSTONE_MOVED:
                # No longer this removal's: the queue entry goes, so the photo
                # is imported under its new observation, with any review of it
                # left on this observation that nothing here can decide.
                drop_moved_removal(observation_id, cloud_image_id)
            else:
                mark_image_tombstone_synced(cloud_image_id)
        except ChildOpHeld as exc:
            warnings.append(f"obs {int(tombstone.get('local_observation_id') or 0)}: "
                            f"photo removal {cloud_image_id} held: {exc}")
        except WriteNoAnswerError as exc:
            # Unanswered: its record stays and the next sync settles it. The
            # observation's other removals wait too; other observations go on.
            warnings.append(f"obs {int(tombstone.get('local_observation_id') or 0)}: "
                            f"photo removal {cloud_image_id} got no answer; settled by the next sync ({exc})")
            break
        except Exception as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise
            warnings.append(f"obs {int(tombstone.get('local_observation_id') or 0)}: "
                            f"could not sync cloud image tombstone {cloud_image_id}: {exc}")
    if sent or warnings:
        print(f'[cloud_sync] Image tombstone push complete: soft_deleted={sent}, failed={len(warnings)}',
              flush=True)
    return warnings


def _cloud_measurements_need_row(client, cloud_image_id: str) -> bool:
    """Whether a microscope photo still here has measurements only the cloud
    holds (kept there by a review, say): its row is theirs too."""
    image = ImageDB.get_image(_retained_image_id(cloud_image_id)) or {}
    return str(image.get('image_type') or '').strip().lower() == 'microscope' and bool(client._get(
        f'spore_measurements?image_id=eq.{cloud_image_id}&user_id=eq.{client.user_id}&select=id&limit=1'))


def release_picture(client, observation_id: int, obs_cloud_id: str, image_id: int, cloud_id: str) -> str:
    """Send the queued removal of a photo whose measurements need its cloud
    row: only its picture goes. Returns what became of the queue entry
    (``TOMBSTONE_*``); raises ``ChildOpHeld`` when the photo
    waits, and ``CloudSyncError`` when the removal is not complete (the entry
    stays for the next sync) or the server refuses it for good (the photo is
    ticked again: its picture is still in the cloud)."""
    unit = state.photo_unit(cloud_id)
    settle_outstanding(client, 'photo', unit, local_id=image_id, baseline_of=photo_baseline_of,
                       previous_baseline=baseline_photos(obs_cloud_id).get(cloud_id))
    row = _read_row(client, 'photo', cloud_id)
    release = _load_image_release(observation_id, image_id)
    if row is None or row.get('deleted_at') is not None:
        if release is not None:
            # (It may have landed first: its objects still go.)
            _deliver_release(client, observation_id, image_id, release, None)
        return TOMBSTONE_NOTHING
    if release is not None and (release.get('cloud_id') != cloud_id or _names_another_picture(row, release)):
        # An earlier picture's, whose objects were not all deleted: finished
        # first, it says nothing about the picture the row names now.
        _deliver_release(client, observation_id, image_id, release, row)
        release = None
    if release is None:
        if str(row.get('observation_id') or '').strip() != str(obs_cloud_id or '').strip():
            return TOMBSTONE_MOVED
        if not row.get('storage_path') and not row.get('original_storage_path'):
            _finish_release(observation_id, image_id, cloud_id)         # no picture there (a file-less anchor)
            return TOMBSTONE_RELEASED
        release = {
            'release_id': str(uuid.uuid4()), 'cloud_id': cloud_id, 'obs_cloud_id': str(obs_cloud_id),
            'storage_path': row.get('storage_path'), 'original_storage_path': row.get('original_storage_path'),
            'purpose': METADATA_PURPOSE_PUBLIC_MICROSCOPY if microscope_image_requires_public_spore_anchor(image_id)
            else METADATA_PURPOSE_OWNER_SYNC,
        }
    _authorize_release(observation_id, image_id, unit, release)
    status = _deliver_release(client, observation_id, image_id, release, row)
    if status in ('not_found', 'deleted'):
        return TOMBSTONE_NOTHING
    if status in ('row_changed', 'operation_conflict'):
        raise CloudSyncError(f'photo {image_id}: changed in the cloud meanwhile; its picture is removed by the '
                             f'next sync')
    if status != 'released':
        _remove_cloud_image_storage_excluded_image_id(observation_id, image_id)
        _cancel_microscope_anchor_tombstones(observation_id, image_id, cloud_id)
        raise CloudSyncError(f'photo {image_id}: its picture cannot be removed from the cloud ({status}); '
                             f'it stays there and the photo is ticked again')
    return TOMBSTONE_RELEASED


def _authorize_release(observation_id: int, image_id: int, unit: str, release: dict) -> None:
    """Record ``release`` as sent now, in the transaction that finds the
    photo not under review and its removal still queued (a photo ticked again
    keeps its picture). Raises ``ChildOpHeld``."""
    def record(cursor):
        cursor.execute('BEGIN IMMEDIATE')
        if review_lock(cursor, int(observation_id), [unit], AUTOMATIC):
            raise ChildOpHeld(f'{unit}: under review; its picture is not removed yet', reason='review', units=[unit])
        if not cursor.execute("SELECT 1 FROM image_tombstones WHERE deleted_cloud_id = ? AND delete_synced_at IS NULL "
                              "AND intent = 'local'", (release['cloud_id'],)).fetchone():
            raise ChildOpHeld(f'{unit}: its removal was cancelled here; not sent', reason='cancelled', units=[unit])
        release['sent_at'] = datetime.now(timezone.utc).isoformat()
        _store_image_release(observation_id, image_id, release, cursor=cursor)

    _with_state_cursor(True, record)


def _names_another_picture(row: dict, release: dict) -> bool:
    keys = (row.get('storage_path'), row.get('original_storage_path'))
    return any(keys) and keys != (release.get('storage_path'), release.get('original_storage_path'))


def _deliver_release(client, observation_id: int, image_id: int, release: dict, row: dict | None) -> str:
    """Ask for ``release`` and finish it: the objects the server hands out
    are deleted, then the photo is recorded as without a picture (unless
    ``row``, read before, is gone or already names a newer one). Returns the server's
    status. Whatever raises keeps the release for the next sync."""
    answer = client.release_image_bytes(release['cloud_id'], release)
    status = str(answer['status'])
    if status == 'released':
        _increment_sync_summary(_cloud_sync_current_summary(), 'cloud_writes')
        client._storage_remove(list(answer.get('delete_keys') or []))
        print(f'[cloud_sync] Photo {image_id}: its picture is removed from the cloud; its measurements stay',
              flush=True)
        if row is not None and not _names_another_picture(row, release):
            _finish_release(observation_id, image_id, release['cloud_id'])
            return status
    _store_image_release(observation_id, image_id, None)
    return status


def _finish_release(observation_id: int, image_id: int, cloud_id: str) -> None:
    """The photo has no picture in the cloud any more. Its queued removal
    ends; a photo ticked again meanwhile has none and stays ticked, so the
    push uploads it to a new key."""
    # (Read before the queue entry: a photo ticked just now stays ticked.)
    ticked = cloud_image_bytes_desired(observation_id, image_id)
    _set_cloud_image_metadata_only_state(observation_id, image_id, True)
    _clear_pending_image_promotion_key(observation_id, image_id)
    _set_pending_original_key(observation_id, image_id, '')
    if ImageDB.get_image_tombstone_by_deleted_cloud_id(cloud_id):
        if ticked:              # (its removal was queued without the checkbox)
            _untick_photo(observation_id, image_id)
        _cancel_microscope_anchor_tombstones(observation_id, image_id, cloud_id)
    _store_image_release(observation_id, image_id, None)


def _untick_photo(observation_id: int, image_id: int) -> None:
    _add_cloud_image_storage_excluded_image_id(observation_id, image_id)
    _mark_cloud_image_storage_intent_initialized(observation_id, [image_id])


def finish_cancelled_releases(client, observation_id: int, *, media: bool) -> list[str]:
    """Settle the releases whose photo was ticked again before they were
    known to be done. One that never happened is dropped (the picture is
    still there) once its request cannot arrive any more; one that did is finished, and the push uploads the picture
    again (a later one, without ``media``). Returns warnings."""
    warnings = []
    for image_id, release in _image_releases(observation_id).items():
        cloud_id = str(release.get('cloud_id') or '')
        tombstone = ImageDB.get_image_tombstone_by_deleted_cloud_id(cloud_id)
        if tombstone and not tombstone.get('delete_synced_at'):
            continue                # still wanted: the queued removal finishes it
        try:
            read_at = datetime.now(timezone.utc)
            row = _read_row(client, 'photo', cloud_id)
            if row is None or ((row.get('storage_path'), row.get('original_storage_path'))
                               != (release.get('storage_path'), release.get('original_storage_path'))):
                _deliver_release(client, observation_id, image_id, release, row)
                if not media:
                    mark_observation_media_dirty(observation_id)
            elif _in_flight_bound_passed(release, at=read_at):
                _store_image_release(observation_id, image_id, None)
            # (Else its request may still arrive: a later sync looks again.)
        except Exception as exc:
            if not isinstance(exc, WriteNoAnswerError) and (
                    is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc)):
                raise
            warnings.append(f'obs {observation_id}: photo {image_id}: its earlier removal is not settled: {exc}')
    return warnings


def adopt_released_pictures(observation_id: int, photos: dict[str, dict]) -> None:
    """Untick every microscope photo whose picture was removed elsewhere (on
    the web): ticked here, its live cloud row without a picture, and this
    desktop never recorded it as one without. ``photos``: the observation's
    cloud rows. A photo ticked for upload over a file-less row is recorded as
    such, and one with an unfinished release of its own is decided by that."""
    empty = {cloud_id for cloud_id, row in photos.items()
             if should_pull_cloud_image_to_desktop(row) and 'storage_path' in row
             and str(row.get('image_type') or '').strip().lower() == 'microscope'
             and not _normalize_cloud_media_key(row.get('storage_path'))}
    if not empty:
        return
    known = _cloud_metadata_only_image_ids(observation_id)
    for img in ImageDB.get_images_for_observation(observation_id):
        image_id = _safe_int(img.get('id'))
        if str(img.get('cloud_id') or '').strip() not in empty \
                or _load_image_release(observation_id, image_id) is not None:
            continue
        ticked = cloud_image_bytes_desired(observation_id, image_id)
        if ticked and image_id in known:
            continue                # to be uploaded
        if ticked:
            _untick_photo(observation_id, image_id)
            print(f'[cloud_sync] Photo {image_id}: its picture was removed in the cloud; unticked here', flush=True)
        _set_cloud_image_metadata_only_state(observation_id, image_id, True)
        # (An upload that was interrupted left no object: its row has no key.)
        _clear_pending_image_promotion_key(observation_id, image_id)
