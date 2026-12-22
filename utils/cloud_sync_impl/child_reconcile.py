"""The one per-row child reconciler (desktop sync executor redesign §11.4,
stage R2a part 2).

Push, pull and Download from Cloud reconcile an observation's photos and
measurements here, from one coherent read (``read_child_inventory``: the
observation, every photo row, tombstones included, and every measurement of
them, in one snapshot), one row at a time. Each row gets one decision from
the local row, the cloud row and the row's own acknowledged baseline
(``child_sync_baselines``):

* ``none``   — nothing differs. A baseline that is missing or older than
  the read becomes the read (a classified read of a unit with no open
  review, V6 (c));
* ``apply``  — only the cloud changed it: its values and its baseline are
  committed into the local row (``commit_child_apply``), no cloud write;
* ``send``   — only this desktop changed it: one PATCH pinned to the read's
  ``row_version`` (``reconcile_child.push_linked_photo`` /
  ``push_linked_measurement``); only a push sends;
* ``review`` — both changed it, or it has no baseline and the sides differ,
  or the cloud observation no longer holds it;
* ``create`` — a local measurement without a cloud row (a photo's create is
  its byte upload, R2b); its link and baseline are installed in the commit
  that consumes its record;
* ``insert-local`` — a cloud row without a local row (pull, Download from
  Cloud);
* ``tombstone`` — a queued removal of one of this observation's photos
  (push; ``reconcile_child.send_photo_tombstone``).

Every row reports its own outcome: a held or reviewed row never stops the
others. A row with an outstanding operation is settled from its record by
a push and left alone by a pull. Nothing here writes a bulk baseline.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone

from database import observation_sync_state as state
from database.models import ImageDB
from database.schema import get_connection

from utils.cloud_sync_impl.capabilities import read_child_inventory
from utils.cloud_sync_impl.common import _safe_int
from utils.cloud_sync_impl.errors import (
    ChildAdoptionConflictError,
    CloudUploadRefusedError,
    is_cloud_auth_error,
    is_cloud_temporary_unavailable_error,
)
from utils.cloud_sync_impl.image_policy import (
    _is_local_metadata_only_microscope_anchor,
    should_pull_cloud_image_to_desktop,
)
from utils.cloud_sync_impl.media_signature import (
    PHOTO_INSTALLED,
    PHOTO_METADATA,
    PHOTO_PENDING,
    PHOTO_SENT,
    PHOTO_WAIT,
)
from utils.cloud_sync_impl.measurement_decision import (
    MEASUREMENT_APPLY,
    MEASUREMENT_REVIEW,
    MEASUREMENT_SEND,
    classify_measurement,
)
from utils.cloud_sync_impl.photo_decision import _ORDER, APPLY, REVIEW, SEND, classify_photo
from utils.cloud_sync_impl.preflight import _is_spore_measurement_source_image
from utils.cloud_sync_impl.reconciliation.values import _normalize_measurement_type_value
from utils.cloud_sync_impl.sync_commit import AUTOMATIC, commit_child_apply, record_child_review, review_lock
from utils.cloud_sync_impl.sync_writer import ChildOpHeld

#: What a push may send for photos: nothing (a pull), the metadata-only
#: microscope anchors (a push that sends no media), or every linked photo
#: whose bytes are unchanged (a media push; changed bytes are the byte pass's).
CHILD_SEND_NONE, CHILD_SEND_ANCHORS, CHILD_SEND_ALL = 'none', 'anchors', 'all'


@dataclass
class ChildPass:
    """One observation's child reconciliation: its read and its outcome."""
    observation_id: int
    obs_cloud_id: str
    photos: dict[str, dict]                 # cloud photo rows by id (tombstones included)
    measurements: dict[str, dict]           # cloud measurement rows by id
    messages: list[str] = field(default_factory=list)
    held: list[str] = field(default_factory=list)       # rows reviewed or held: the row stays pending
    failed: list[str] = field(default_factory=list)     # rows whose work failed
    media_missing: bool = False             # cloud rows or bytes not on this device yet
    changed_local: bool = False             # a local child row took a cloud value
    downloaded: int = 0                     # photo objects downloaded (inserted or restored files)
    inserted_measurements: int = 0
    #: Local photos whose metadata this pass decided (the byte pass skips them).
    decided_photo_ids: set[int] = field(default_factory=set)
    #: What each photo's own work came to (``media_signature.PHOTO_*``): the
    #: only source of its media acknowledgement (R2b).
    media_outcomes: dict[int, str] = field(default_factory=dict)
    #: The observation's local revision read before any of the work, and (a
    #: media push) its local media signature read before its bytes are sent.
    edit_seq_before: int | None = None
    link_generation_before: int = 0
    media_before: str = ''
    #: Keyed cloud copies that differ from the local row (an anchor or a
    #: measurement create): owner decisions, raised typed by the caller.
    adoption_conflicts: list = field(default_factory=list)

    @property
    def settled(self) -> bool:
        return not self.held and not self.failed

    def hold(self, message: str) -> None:
        self.held.append(f'obs {self.observation_id}: {message}')

    def wait_photo(self, local_id) -> None:
        """A photo this pass held, reviewed or failed: the byte pass skips
        it and its media is not acknowledged."""
        self.decided_photo_ids.add(_safe_int(local_id))
        self.photo_outcome(local_id, 'wait')

    def photo_outcome(self, local_id, outcome: str) -> None:
        """Record what the photo's own work came to (``wait`` is final)."""
        local_id = _safe_int(local_id)
        if local_id > 0 and self.media_outcomes.get(local_id) != 'wait':
            self.media_outcomes[local_id] = outcome

    def fail(self, message: str) -> None:
        self.failed.append(f'obs {self.observation_id}: {message}')

    def note(self, message: str) -> None:
        self.messages.append(f'obs {self.observation_id}: {message}')

    @property
    def live_photo_ids(self) -> set[str]:
        return {cloud_id for cloud_id, row in self.photos.items() if not str(row.get('deleted_at') or '').strip()}


def begin_child_pass(client, observation_id: int, obs_cloud_id: str, inventory: dict | None = None) -> ChildPass:
    """The pass of one linked observation, from its one inventory read
    (read here when not given). Raises ``ChildInventoryRefusedError`` when
    the server refuses the read: no child row of it is decided."""
    if inventory is None:
        inventory = read_child_inventory(client, obs_cloud_id)
    binding = _child_pass_binding(int(observation_id))
    return ChildPass(
        observation_id=int(observation_id), obs_cloud_id=str(obs_cloud_id or '').strip(),
        edit_seq_before=binding[1] if binding else None,
        link_generation_before=binding[0] if binding else 0,
        photos={str(row.get('id') or '').strip(): dict(row) for row in inventory.get('images') or []
                if str((row or {}).get('id') or '').strip()},
        measurements={str(row.get('id') or '').strip(): dict(row) for row in inventory.get('measurements') or []
                      if str((row or {}).get('id') or '').strip()},
    )


# ── Shared reads and commits ─────────────────────────────────────────────────

def _child_pass_binding(observation_id: int) -> tuple[int, int] | None:
    """``(link generation, local revision)`` of the observation, read before
    a decision (a later edit or relink refuses its commit)."""
    import sqlite3

    conn = get_connection()
    try:
        row = conn.execute('SELECT sync_link_generation, sync_edit_seq FROM observations WHERE id = ?',
                           (int(observation_id),)).fetchone()
        conn.commit()
    except sqlite3.OperationalError as exc:
        if 'no such column' not in str(exc):
            raise
        # A database without the sync binding columns (never a migrated
        # profile): the first link generation and revision.
        row = conn.execute('SELECT 0, 0 FROM observations WHERE id = ?', (int(observation_id),)).fetchone()
    finally:
        conn.close()
    return (int(row[0] or 0), int(row[1] or 0)) if row else None


def _child_row_state(kind: str, observation_id: int, unit: str, cloud_id: str) -> tuple[bool, set[str], dict | None]:
    """``(outstanding operation, locking reviews, baseline)`` of one row,
    read in one transaction."""
    conn = get_connection()
    try:
        cursor = conn.cursor()
        outstanding = state.load_child_op(cursor, kind, unit) is not None
        locked = review_lock(cursor, int(observation_id), [unit], AUTOMATIC)
        baseline = state.child_baseline_row(cursor, int(observation_id), kind, cloud_id) if cloud_id else None
        conn.commit()
    finally:
        conn.close()
    return outstanding, locked, (baseline[0] if baseline else None)


def _review_child_row(ctx: ChildPass, unit: str, reasons: list[str], message: str) -> None:
    from utils.cloud_sync_impl.status_messages import _format_review_needed_error

    record_child_review(ctx.observation_id, [unit], reasons=reasons)
    ctx.held.append(_format_review_needed_error(ctx.observation_id, ctx.obs_cloud_id, [message]))


def _child_row_version(row: dict) -> int | None:
    version = (row or {}).get('row_version')
    return version if isinstance(version, int) and not isinstance(version, bool) else None


def _keep_child_baseline_current(ctx: ChildPass, kind: str, unit: str, cloud_id: str, local_id: int | None,
                           remote: dict, baseline: dict | None, edit_seq: int, generation: int) -> None:
    """A row whose sides agree: a missing baseline, or one older than the
    read, becomes the read (V6 (c)), unless something moved since."""
    from utils.cloud_sync_impl.reconcile_child import measurement_baseline_of, photo_baseline_of

    projection = (photo_baseline_of if kind == 'photo' else measurement_baseline_of)(remote)
    if baseline is not None and baseline == projection and _stored_child_baseline_version(ctx, kind, cloud_id) == _child_row_version(remote):
        return
    commit_child_apply(
        observation_id=ctx.observation_id, cloud_observation_id=ctx.obs_cloud_id, link_generation=generation,
        kind=kind, unit_key=unit, cloud_id=cloud_id, local_id=local_id, row_version=_child_row_version(remote),
        baseline=projection, apply=None, authority=AUTOMATIC, edit_seq=edit_seq, expected_baseline=baseline,
    )


def _stored_child_baseline_version(ctx: ChildPass, kind: str, cloud_id: str) -> int | None:
    conn = get_connection()
    try:
        row = state.child_baseline_row(conn.cursor(), ctx.observation_id, kind, cloud_id)
        conn.commit()
    finally:
        conn.close()
    return row[1] if row else None


def _raise_if_fatal_child_error(exc: Exception) -> None:
    if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc) \
            or isinstance(exc, CloudUploadRefusedError):
        raise exc


# ── Photos ───────────────────────────────────────────────────────────────────

def reconcile_child_photos(client, ctx: ChildPass, *, send: str = CHILD_SEND_NONE, insert: bool = False,
                     materialize: bool = False) -> None:
    """Every photo of the observation, one decision each (module docstring).

    ``send``: what a push may send (``SEND_*``). ``insert``: cloud-only
    photos are inserted here (the pull). ``materialize``: missing bytes are
    downloaded (inserts and linked photos without their file)."""
    from utils.cloud_sync_impl.tombstones import _local_tombstoned_cloud_image_ids, _record_remote_image_tombstones

    if send == CHILD_SEND_ALL:
        _ensure_child_pass_anchors(client, ctx)
    # A removal observed in the cloud is recorded (already synced: never
    # sent from here); the local photo stays (its tombstone blocks a re-upload).
    _record_remote_image_tombstones(list(ctx.photos.values()), local_observation_id=ctx.observation_id,
                                    cloud_observation_id=ctx.obs_cloud_id)
    # The binding and local revision before the local rows are read: a local
    # edit after this read refuses every commit decided on it.
    binding = _child_pass_binding(ctx.observation_id)
    if binding is None:
        return
    import sqlite3

    try:
        local_rows = [dict(row or {}) for row in ImageDB.get_images_for_observation(ctx.observation_id)]
    except sqlite3.OperationalError as exc:
        if 'no such table' not in str(exc):
            raise
        return                      # a database without photos has none to decide
    linked = {str(img.get('cloud_id') or '').strip(): img for img in local_rows
              if str(img.get('cloud_id') or '').strip()}
    tombstoned = _local_tombstoned_cloud_image_ids(sorted(set(ctx.photos) | set(linked)))
    stored_stats = None
    if send == CHILD_SEND_ALL:
        from utils.cloud_sync_impl.image_push import _stored_local_media_signature_image_stats
        stored_stats = _stored_local_media_signature_image_stats(ctx.observation_id)
    for cloud_id, img in linked.items():
        remote = ctx.photos.get(cloud_id)
        unit = state.photo_unit(cloud_id)
        if remote is None:
            if cloud_id in tombstoned:
                continue            # removed (here or in the cloud) and purged since
            outstanding, locked, baseline = _child_row_state('photo', ctx.observation_id, unit, cloud_id)
            if baseline is None:
                continue            # never acknowledged in this observation: nothing proves a removal
            # The cloud observation no longer holds a photo this desktop
            # acknowledged in it (moved or purged in the cloud): the user
            # decides, never a silent unlink.
            if not locked:
                _review_child_row(ctx, unit, ['photo_not_in_cloud_observation'],
                        f'photo {img.get("id")} (cloud {cloud_id}) is no longer in the cloud observation; review')
            else:
                ctx.hold(f'photo {img.get("id")} (cloud {cloud_id}) is under review')
            ctx.wait_photo(img.get('id'))
            continue
        if str(remote.get('deleted_at') or '').strip() or not should_pull_cloud_image_to_desktop(remote):
            continue                # removed in the cloud: its recorded tombstone decides
        if cloud_id in tombstoned:
            continue                # its removal is queued here: it keeps the baseline it was removed against
        try:
            _reconcile_linked_photo(client, ctx, img, remote, binding, send=send, stored_stats=stored_stats,
                                    materialize=materialize)
        except ChildOpHeld as exc:
            ctx.hold(str(exc))
            ctx.wait_photo(img.get('id'))       # (its bytes wait with its row)
        except Exception as exc:
            _raise_if_fatal_child_error(exc)
            ctx.fail(f'photo {img.get("id")} (cloud {cloud_id}): {type(exc).__name__}: {exc}')
            ctx.wait_photo(img.get('id'))
    if send == CHILD_SEND_ALL:
        for img in local_rows:
            if not str(img.get('cloud_id') or '').strip() and _no_bytes_to_send(ctx, img):
                # Nothing to create or upload, ever: its decision is "none".
                # (A photo to create is the byte upload's operation.)
                ctx.photo_outcome(img.get('id'), PHOTO_SENT)
    if insert:
        for cloud_id, remote in ctx.photos.items():
            if cloud_id in linked or cloud_id in tombstoned or not should_pull_cloud_image_to_desktop(remote):
                continue
            try:
                _insert_cloud_photo_row(client, ctx, remote, materialize=materialize)
            except Exception as exc:
                _raise_if_fatal_child_error(exc)
                ctx.fail(f'cloud photo {cloud_id} not imported: {type(exc).__name__}: {exc}')


def _photo_send_allowed(img: dict, remote: dict, send: str, stored_stats) -> bool:
    """Whether a push sends this linked photo's metadata here: a media push
    every photo whose bytes did not change (changed bytes, a key reservation
    to finish and an anchor to promote go with their upload, in the byte
    pass), a push without media the file-less anchors."""
    if send == CHILD_SEND_NONE:
        return False
    if send == CHILD_SEND_ANCHORS:
        return _is_local_metadata_only_microscope_anchor(img)
    from utils.cloud_sync_impl.common import _normalize_cloud_media_key
    from utils.cloud_sync_impl.image_push import _local_image_source_bytes_unchanged, should_push_local_image_to_cloud
    from utils.cloud_sync_impl.sync_state import _load_pending_image_promotion_key

    local_id = _safe_int(img.get('id'))
    if not should_push_local_image_to_cloud(img) or not str(img.get('synced_at') or '').strip():
        return False
    if _load_pending_image_promotion_key(img.get('observation_id'), local_id):
        return False                # an unconfirmed key reservation: the byte pass finishes it
    cache = str(img.get('source_role') or '').strip().lower() == 'cloud_recovery_cache' \
        or str(img.get('file_purpose') or '').strip().lower() == 'cache'
    if cache:
        return True                 # (a recovery copy's bytes are the cloud's: never prepared)
    if not _normalize_cloud_media_key(remote.get('storage_path')):
        return False                # a cloud row without an object: the byte pass decides its bytes
    return _local_image_source_bytes_unchanged(stored_stats or {}, img)


def _reconcile_linked_photo(client, ctx: ChildPass, img: dict, remote: dict, binding: tuple[int, int], *,
                            send: str, stored_stats, materialize: bool) -> None:
    from utils.cloud_sync_impl.image_payloads import _remote_image_payload
    from utils.cloud_sync_impl.image_pull import (
        _adopt_remote_ingest_method,
        local_photo_file_missing,
        restore_missing_photo_file,
    )
    from utils.cloud_sync_impl.reconcile_child import _photo_apply, photo_baseline_of, settle_outstanding

    cloud_id = str(remote.get('id') or '').strip()
    unit = state.photo_unit(cloud_id)
    local_id = _safe_int(img.get('id'))
    allowed = _photo_send_allowed(img, remote, send, stored_stats)
    if allowed:
        # This pass decides the photo (held or not): the byte pass never
        # visits it, so its bytes wait with its row.
        ctx.decided_photo_ids.add(local_id)
    outstanding, locked, baseline = _child_row_state('photo', ctx.observation_id, unit, cloud_id)
    if outstanding:
        if send == CHILD_SEND_NONE:
            ctx.hold(f'photo {local_id} (cloud {cloud_id}): an earlier write is unsettled; not applied')
            ctx.wait_photo(local_id)
            return
        settled = settle_outstanding(client, 'photo', unit, local_id=local_id, baseline_of=photo_baseline_of,
                                     previous_baseline=baseline)
        if settled is None:
            ctx.wait_photo(local_id)
            return                  # gone in the cloud: the next read decides
        remote = settled
        outstanding, locked, baseline = _child_row_state('photo', ctx.observation_id, unit, cloud_id)
    if locked:
        ctx.hold(f'photo {local_id} (cloud {cloud_id}) is under review')
        ctx.wait_photo(local_id)        # (nor are its bytes sent: the review decides)
        return
    generation, edit_seq = binding
    decision = classify_photo(img, remote, baseline)
    if decision.action == REVIEW:
        _review_child_row(ctx, unit, [f'photo_{decision.reason}', *decision.fields],
                f'photo {local_id} (cloud {cloud_id}) changed on both sides or has no baseline '
                f'({", ".join(decision.fields)}); review')
        ctx.wait_photo(local_id)
        return
    applied_fields = list(decision.fields) if decision.action == APPLY else []
    if decision.order == APPLY:
        applied_fields.append(_ORDER)
    if applied_fields:
        columns, values = _photo_apply(local_id, remote, applied_fields)

        def _apply(cursor, columns=columns, values=values):
            cursor.execute(f"UPDATE images SET {', '.join(f'{c} = ?' for c in columns)} WHERE id = ?",
                           [*values, local_id])
            return True

        result = commit_child_apply(
            observation_id=ctx.observation_id, cloud_observation_id=ctx.obs_cloud_id, link_generation=generation,
            kind='photo', unit_key=unit, cloud_id=cloud_id, local_id=local_id, row_version=_child_row_version(remote),
            baseline=photo_baseline_of(remote), apply=_apply, authority=AUTOMATIC, edit_seq=edit_seq,
            expected_baseline=baseline,
        )
        if result.committed:
            ctx.changed_local = True
            img = dict(ImageDB.get_image(local_id) or img)     # what a send below compares
            if 'captured_at' in applied_fields:
                from utils.cloud_sync_impl.exif import _record_pull_injected_captured_at
                _record_pull_injected_captured_at(local_id, _remote_image_payload(remote).get('captured_at'))
            print(f'[cloud_sync] Observation {ctx.observation_id}: applied cloud photo values {applied_fields} '
                  f'for cloud image {cloud_id}', flush=True)
        else:
            # Its bytes wait with its row (R2a part 2 round 2 item 3).
            ctx.hold(f'photo {local_id} (cloud {cloud_id}): cloud change not applied ({result.reason})')
            ctx.wait_photo(local_id)
            return
    elif decision.action != SEND and decision.order != SEND:
        _keep_child_baseline_current(ctx, 'photo', unit, cloud_id, local_id, remote, baseline, edit_seq, generation)
    # Provenance the desktop never sends: taken as the cloud holds it (an
    # explicit NULL included; a row read without the column changes nothing).
    _adopt_remote_ingest_method(local_id, remote, img)
    fills_file_name = remote.get('original_filename') is None and bool(str(img.get('filepath') or '').strip())
    if allowed and (decision.action == SEND or decision.order == SEND or fills_file_name):
        # One version-pinned PATCH of what this desktop changed (and the
        # fill-only file name), decided again on the same read.
        client.push_image_metadata(img, ctx.obs_cloud_id, str(remote.get('storage_path') or ''), remote_row=remote)
    # (Otherwise a local change waits for a media push: the row stays pending.)
    unsent = (decision.action == SEND or decision.order == SEND) and not allowed
    installed = False
    if materialize and local_photo_file_missing(img, remote):
        if restore_missing_photo_file(client, ctx.observation_id, img, remote):
            ctx.downloaded += 1
            installed = True
        else:
            ctx.note(f'cloud photo {cloud_id}: its object is missing from storage')
            ctx.photo_outcome(local_id, PHOTO_WAIT)
    elif local_photo_file_missing(img, remote):
        ctx.media_missing = True
        ctx.photo_outcome(local_id, PHOTO_WAIT)
    if unsent:
        # A media push's byte upload carries it (its outcome decides), any
        # other sync leaves it pending.
        ctx.photo_outcome(local_id, PHOTO_PENDING if send == CHILD_SEND_ALL else PHOTO_WAIT)
    elif installed:
        ctx.photo_outcome(local_id, PHOTO_INSTALLED)
    elif send == CHILD_SEND_ALL and _no_bytes_to_send(ctx, img):
        ctx.photo_outcome(local_id, PHOTO_SENT)
    else:
        # Its metadata is decided; a changed file waits for the byte upload,
        # which overrides this outcome.
        ctx.photo_outcome(local_id, PHOTO_METADATA)


def _no_bytes_to_send(ctx: ChildPass, img: dict) -> bool:
    """A photo with no bytes to send: kept only on this device, or its
    cloud bytes are not wanted (an excluded photo; a file-less anchor is
    one)."""
    from utils.cloud_sync_impl.image_policy import cloud_image_bytes_desired

    local_id = _safe_int(img.get('id'))
    conn = get_connection()
    try:
        kept = local_id in state.kept_local_ids(conn.cursor(), 'photo')
        conn.commit()
    finally:
        conn.close()
    return kept or not cloud_image_bytes_desired(ctx.observation_id, local_id, img)


def _insert_cloud_photo_row(client, ctx: ChildPass, remote: dict, *, materialize: bool) -> None:
    from utils.cloud_sync_impl.image_policy import _is_metadata_only_microscope_cloud_image
    from utils.cloud_sync_impl.image_pull import insert_cloud_photo
    from utils.cloud_sync_impl.reconcile_child import photo_baseline_of

    cloud_id = str(remote.get('id') or '').strip()
    unit = state.photo_unit(cloud_id)
    conn = get_connection()
    try:
        cursor = conn.cursor()
        holder = cursor.execute('SELECT observation_id FROM images WHERE cloud_id = ? LIMIT 1',
                                (cloud_id,)).fetchone()
        kept_in_cloud = cloud_id in state.kept_cloud_ids(cursor, ctx.obs_cloud_id, 'photo')
        locked = review_lock(cursor, ctx.observation_id, [unit], AUTOMATIC)
        conn.commit()
    finally:
        conn.close()
    if holder is not None:
        ctx.note(f'cloud photo {cloud_id} is linked to local observation {holder[0]}; not imported here')
        return
    if kept_in_cloud:
        return                      # "keep only in the cloud": never downloaded
    if locked:
        ctx.hold(f'cloud photo {cloud_id} is under review; not imported')
        return
    if not materialize and not _is_metadata_only_microscope_cloud_image(remote):
        ctx.media_missing = True
        return
    binding = _child_pass_binding(ctx.observation_id)
    if binding is None:
        return
    local_id = insert_cloud_photo(client, ctx.observation_id, remote)
    if not local_id:
        return
    ctx.photo_outcome(local_id, PHOTO_INSTALLED)
    ctx.changed_local = True
    ctx.downloaded += 0 if _is_metadata_only_microscope_cloud_image(remote) else 1
    commit_child_apply(
        observation_id=ctx.observation_id, cloud_observation_id=ctx.obs_cloud_id, link_generation=binding[0],
        kind='photo', unit_key=unit, cloud_id=cloud_id, local_id=local_id, row_version=_child_row_version(remote),
        baseline=photo_baseline_of(remote), apply=None, authority=AUTOMATIC,
    )


# ── Measurements ─────────────────────────────────────────────────────────────

def _observation_local_measurements(observation_id: int) -> list[dict]:
    import sqlite3

    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        rows = [dict(row) for row in conn.execute(
            'SELECT m.*, i.cloud_id AS image_cloud_id, i.image_type AS image_type FROM spore_measurements m '
            'JOIN images i ON i.id = m.image_id WHERE i.observation_id = ? ORDER BY m.id',
            (int(observation_id),)).fetchall()]
        conn.commit()
    except sqlite3.OperationalError as exc:
        if 'no such table' not in str(exc):
            raise
        rows = []                   # a database without measurements has none
    finally:
        conn.close()
    return rows


def measurement_write_values(remote_row: dict, local_image_id: int) -> dict:
    """A cloud measurement's values in the local row's columns."""
    return {
        'image_id': int(local_image_id),
        'length_um': remote_row.get('length_um'),
        'width_um': remote_row.get('width_um'),
        'measurement_type': _normalize_measurement_type_value(remote_row.get('measurement_type')),
        'gallery_rotation': _safe_int(remote_row.get('gallery_rotation')),
        **{f'p{n}_{axis}': remote_row.get(f'p{n}_{axis}') for n in (1, 2, 3, 4) for axis in ('x', 'y')},
        'measured_at': str(remote_row.get('measured_at') or '').strip() or datetime.now(timezone.utc).isoformat(),
    }


def reconcile_child_measurements(client, ctx: ChildPass, *, send: bool = False, insert: bool = False,
                           materialize: bool = False) -> None:
    """Every measurement of the observation's photos, one decision each.
    ``send``: a push (linked rows are sent, local-only ones created).
    ``insert``: cloud-only rows are inserted under their local photo."""
    from utils.cloud_sync_impl.tombstones import _local_tombstoned_cloud_image_ids

    if send:
        _ensure_child_pass_anchors(client, ctx)
    binding = _child_pass_binding(ctx.observation_id)
    if binding is None:
        return
    local_rows = _observation_local_measurements(ctx.observation_id)
    live_photos = ctx.live_photo_ids
    tombstoned = _local_tombstoned_cloud_image_ids(sorted(set(ctx.photos)))
    linked = {str(row.get('cloud_id') or '').strip(): row for row in local_rows
              if str(row.get('cloud_id') or '').strip()}
    for cloud_id, meas in linked.items():
        parent = str(meas.get('image_cloud_id') or '').strip()
        if not parent or parent in tombstoned or parent not in live_photos:
            continue                # its photo's decision covers it
        waiting = len(ctx.held) + len(ctx.failed)
        try:
            # Only a microscope photo's measurements are sent (the spore
            # summaries count the same set, ``spore_summary``).
            _reconcile_linked_measurement(client, ctx, meas, ctx.measurements.get(cloud_id), binding,
                                          send=send and _measured_on_microscope(meas))
        except ChildOpHeld as exc:
            ctx.hold(str(exc))
        except Exception as exc:
            _raise_if_fatal_child_error(exc)
            ctx.fail(f'measurement {meas.get("id")} (cloud {cloud_id}): {type(exc).__name__}: {exc}')
        if len(ctx.held) + len(ctx.failed) > waiting:
            ctx.photo_outcome(meas.get('image_id'), PHOTO_WAIT)     # (its photo's media waits with it)
    if not send:
        kept = _kept_measurement_ids(ctx)
        for meas in local_rows:
            if not str(meas.get('cloud_id') or '').strip() and _measured_on_microscope(meas) \
                    and _safe_int(meas.get('id')) not in kept:
                ctx.photo_outcome(meas.get('image_id'), PHOTO_WAIT)  # an unsent measurement waits with its photo
    if send:
        kept = _kept_measurement_ids(ctx)
        creates = [meas for meas in local_rows
                   if not str(meas.get('cloud_id') or '').strip() and str(meas.get('image_cloud_id') or '').strip()
                   and _safe_int(meas.get('id')) not in kept and _measured_on_microscope(meas)]
        if any(str(meas.get('image_cloud_id')).strip() not in ctx.photos for meas in creates):
            # A parent this push created after the read: read the children
            # again, so a new row is only ever created under a photo the
            # cloud observation holds now (never one moved elsewhere).
            ctx.photos = {str(row.get('id') or '').strip(): dict(row)
                          for row in read_child_inventory(client, ctx.obs_cloud_id).get('images') or []
                          if str((row or {}).get('id') or '').strip()}
            live_photos = ctx.live_photo_ids
        for meas in creates:
            parent = str(meas.get('image_cloud_id') or '').strip()
            if parent in tombstoned or parent not in live_photos:
                ctx.photo_outcome(meas.get('image_id'), PHOTO_WAIT)
                continue
            try:
                client.push_measurement(meas, parent)
            except ChildOpHeld as exc:
                ctx.hold(str(exc))
                ctx.photo_outcome(meas.get('image_id'), PHOTO_WAIT)
            except Exception as exc:
                _raise_if_fatal_child_error(exc)
                if isinstance(exc, ChildAdoptionConflictError):
                    ctx.adoption_conflicts.append(exc)      # an owner decision (the caller routes it)
                ctx.fail(f'measurement {meas.get("id")} not created: {type(exc).__name__}: {exc}')
                ctx.photo_outcome(meas.get('image_id'), PHOTO_WAIT)
    if insert:
        for cloud_id, remote in ctx.measurements.items():
            if cloud_id in linked:
                continue
            try:
                _insert_cloud_measurement(ctx, remote, binding, tombstoned=tombstoned, materialize=materialize)
            except Exception as exc:
                _raise_if_fatal_child_error(exc)
                ctx.fail(f'cloud measurement {cloud_id} not imported: {type(exc).__name__}: {exc}')


def _measured_on_microscope(meas: dict) -> bool:
    return str(meas.get('image_type') or '').strip().lower() == 'microscope'


def _ensure_child_pass_anchors(client, ctx: ChildPass) -> None:
    """The metadata-only microscope anchors a public spore observation's
    measurements need (R2b makes them rows of this reconciler), before any
    of the pass's rows is decided."""
    import sqlite3

    from utils.cloud_sync_impl.anchors import _ensure_metadata_anchors_for_public_spore_observation

    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute('SELECT * FROM observations WHERE id = ?', (ctx.observation_id,)).fetchone()
        conn.commit()
    finally:
        conn.close()
    if row is None:
        return
    result = _ensure_metadata_anchors_for_public_spore_observation(
        client, dict(row), ctx.observation_id, ctx.obs_cloud_id, list(ctx.photos.values())) or {}
    for conflict in result.get('adoption_conflicts') or []:
        ctx.adoption_conflicts.append(conflict)
        ctx.hold(f'anchor: {conflict}')
    if {str(cloud_id) for cloud_id in result.get('cloud_ids') or []} - ctx.live_photo_ids:
        # An anchor row created or linked after the read: the pass reads the
        # observation's children again, so every row is decided on one read.
        fresh = begin_child_pass(client, ctx.observation_id, ctx.obs_cloud_id)
        ctx.photos, ctx.measurements = fresh.photos, fresh.measurements


def _kept_measurement_ids(ctx: ChildPass) -> set[int]:
    conn = get_connection()
    try:
        kept = state.kept_local_ids(conn.cursor(), 'measurement')
        conn.commit()
    finally:
        conn.close()
    return kept


def _reconcile_linked_measurement(client, ctx: ChildPass, meas: dict, remote: dict | None,
                                  binding: tuple[int, int], *, send: bool) -> None:
    from utils.cloud_sync_impl.reconcile_child import MEASUREMENT_JOBS, measurement_baseline_of, settle_outstanding

    cloud_id = str(meas.get('cloud_id') or '').strip()
    local_id = _safe_int(meas.get('id'))
    unit = state.measurement_unit(cloud_id)
    outstanding, locked, baseline = _child_row_state('measurement', ctx.observation_id, unit, cloud_id)
    if outstanding:
        if not send:
            ctx.hold(f'measurement {local_id} (cloud {cloud_id}): an earlier write is unsettled; not applied')
            return
        remote = settle_outstanding(client, 'measurement', unit, local_id=local_id,
                                    baseline_of=measurement_baseline_of, previous_baseline=baseline)
        outstanding, locked, baseline = _child_row_state('measurement', ctx.observation_id, unit, cloud_id)
    if locked:
        ctx.hold(f'measurement {local_id} (cloud {cloud_id}) is under review')
        return
    if remote is None:
        if baseline is None:
            return                  # never acknowledged: nothing proves a removal
        _review_child_row(ctx, unit, ['measurement_not_in_cloud'],
                f'measurement {local_id} (cloud {cloud_id}) is no longer in the cloud; review')
        return
    generation, edit_seq = binding
    current = meas
    parent = str(current.get('image_cloud_id') or '').strip()
    decision = classify_measurement(current, remote, baseline, cloud_image_id=parent)
    remote_parent = str(remote.get('image_id') or '').strip()
    if decision.action == MEASUREMENT_REVIEW or (decision.action == MEASUREMENT_SEND and remote_parent != parent):
        # (A row the cloud moved to another photo is never re-parented by
        # this desktop's write.)
        _review_child_row(ctx, unit, [f'measurement_{decision.reason or "moved_in_cloud"}', *decision.fields],
                f'measurement {local_id} (cloud {cloud_id}) changed on both sides or has no baseline; review')
        return
    if decision.action == MEASUREMENT_APPLY:
        new_parent = _local_photo_id_for_cloud(ctx.observation_id, remote_parent)
        if new_parent is None:
            _review_child_row(ctx, unit, ['measurement_parent_not_here'],
                    f'measurement {local_id} (cloud {cloud_id}) sits under a cloud photo not on this device; review')
            return
        values = measurement_write_values(remote, new_parent)
        values['gallery_rotation'] = _safe_int(current.get('gallery_rotation'))   # presentation: kept

        def _apply(cursor):
            cursor.execute(f"UPDATE spore_measurements SET {', '.join(f'{k} = ?' for k in values)} WHERE id = ?",
                           [*values.values(), local_id])
            for job in MEASUREMENT_JOBS:            # owed with the applied value, in its transaction
                state.record_pending_job(cursor, ctx.observation_id, job, reason='pull')
            return True

        result = commit_child_apply(
            observation_id=ctx.observation_id, cloud_observation_id=ctx.obs_cloud_id, link_generation=generation,
            kind='measurement', unit_key=unit, cloud_id=cloud_id, local_id=local_id, row_version=_child_row_version(remote),
            baseline=measurement_baseline_of(remote), apply=_apply, authority=AUTOMATIC, edit_seq=edit_seq,
            expected_baseline=baseline,
        )
        if result.committed:
            ctx.changed_local = True
        else:
            ctx.hold(f'measurement {local_id} (cloud {cloud_id}): cloud change not applied ({result.reason})')
        return
    if decision.action != MEASUREMENT_SEND:
        _keep_child_baseline_current(ctx, 'measurement', unit, cloud_id, local_id, remote, baseline, edit_seq, generation)
    if send:
        client.push_measurement(current, parent, remote_measurement_cache={f'cloud:{cloud_id}': remote})
    elif decision.action == MEASUREMENT_SEND:
        ctx.photo_outcome(current.get('image_id'), PHOTO_WAIT)     # its unsent value waits with its photo


def _local_photo_id_for_cloud(observation_id: int, cloud_photo_id: str) -> int | None:
    conn = get_connection()
    try:
        row = conn.execute('SELECT id FROM images WHERE observation_id = ? AND cloud_id = ? LIMIT 1',
                           (int(observation_id), str(cloud_photo_id))).fetchone()
        conn.commit()
    finally:
        conn.close()
    return int(row[0]) if row else None


def _insert_cloud_measurement(ctx: ChildPass, remote: dict, binding: tuple[int, int], *, tombstoned: set[str],
                        materialize: bool) -> None:
    from utils.cloud_sync_impl.pull_identity import KEY_FREE, classify_remote_sync_key, pull_key_skip_message, \
        remote_sync_key
    from utils.cloud_sync_impl.reconcile_child import MEASUREMENT_JOBS, measurement_baseline_of

    cloud_id = str(remote.get('id') or '').strip()
    parent_cloud = str(remote.get('image_id') or '').strip()
    photo = ctx.photos.get(parent_cloud)
    if photo is None or parent_cloud not in ctx.live_photo_ids or parent_cloud in tombstoned \
            or not _is_spore_measurement_source_image(photo):
        return                      # its photo is not (or no longer) a measurement source here
    unit = state.measurement_unit(cloud_id)
    conn = get_connection()
    try:
        cursor = conn.cursor()
        holder = cursor.execute('SELECT 1 FROM spore_measurements WHERE cloud_id = ? LIMIT 1', (cloud_id,)).fetchone()
        kept_in_cloud = cloud_id in state.kept_cloud_ids(cursor, ctx.obs_cloud_id, 'measurement')
        conn.commit()
    finally:
        conn.close()
    if holder is not None or kept_in_cloud:
        # Already here, or kept only in the cloud: never a download retry for
        # its photo (R2a part 2 round 2 item 13).
        return
    parent_local = _local_photo_id_for_cloud(ctx.observation_id, parent_cloud)
    if parent_local is None:
        ctx.media_missing = True    # its photo is not on this device yet
        ctx.note(f'skipped cloud measurement {remote.get("id")} because cloud image {parent_cloud} '
                 f'has not been materialized locally')
        return
    key_outcome, key_holder = classify_remote_sync_key('spore_measurements', remote)
    if key_outcome != KEY_FREE:
        # Never a second local row for a key this database holds; a pending
        # adoption is the upload's to link.
        ctx.note(pull_key_skip_message('measurement', remote, key_outcome, key_holder))
        return
    values = measurement_write_values(remote, parent_local)
    values['cloud_id'] = cloud_id

    def _insert(cursor):
        if not cursor.execute('SELECT 1 FROM images WHERE id = ? AND observation_id = ? AND cloud_id = ?',
                              (int(parent_local), ctx.observation_id, parent_cloud)).fetchone():
            return False            # its photo moved or was relinked since it was looked up
        columns = {row[1] for row in cursor.execute('PRAGMA table_info(spore_measurements)').fetchall()}
        row = dict(values, **({'sync_key': remote_sync_key(remote)} if 'sync_key' in columns else {}))
        cursor.execute(f"INSERT INTO spore_measurements ({', '.join(row)}) VALUES ({', '.join('?' for _ in row)})",
                       list(row.values()))
        inserted_id = int(cursor.lastrowid)     # (before the job rows move ``lastrowid``)
        for job in MEASUREMENT_JOBS:
            state.record_pending_job(cursor, ctx.observation_id, job, reason='pull')
        return inserted_id

    result = commit_child_apply(
        observation_id=ctx.observation_id, cloud_observation_id=ctx.obs_cloud_id, link_generation=binding[0],
        kind='measurement', unit_key=unit, cloud_id=cloud_id, local_id=None, row_version=_child_row_version(remote),
        baseline=measurement_baseline_of(remote), apply=_insert, authority=AUTOMATIC,
    )
    if result.committed:
        ctx.changed_local = True
        ctx.inserted_measurements += 1
    elif result.reason == 'reviewed':
        ctx.hold(f'cloud measurement {cloud_id} not imported: the measurements are under review')
    elif result.reason == 'apply_refused':
        ctx.hold(f'cloud measurement {cloud_id} not imported: its photo changed here meanwhile')


# ── One observation ──────────────────────────────────────────────────────────

def reconcile_children(client, observation_id: int, obs_cloud_id: str, *, inventory: dict | None = None,
                       materialize: bool = True) -> ChildPass:
    """The pull and Download from Cloud: apply, insert-local and review
    every child row of one linked observation (no cloud write); each photo's
    media is acknowledged from its own outcome."""
    ctx = begin_child_pass(client, observation_id, obs_cloud_id, inventory)
    reconcile_child_photos(client, ctx, send=CHILD_SEND_NONE, insert=True, materialize=materialize)
    reconcile_child_measurements(client, ctx, send=False, insert=True, materialize=materialize)
    acknowledge_child_media(ctx)
    return ctx


def acknowledge_child_media(ctx: ChildPass) -> int:
    """Acknowledge each photo's media from what its own work came to. A
    failed acknowledgement leaves the photos unacknowledged (the next media
    sync compares them again), never the work undone."""
    from utils.cloud_sync_impl.media_signature import acknowledge_photo_media

    try:
        return acknowledge_photo_media(ctx.observation_id, ctx.media_outcomes, before=ctx.media_before,
                                       edit_seq=ctx.edit_seq_before,
                                       link=(ctx.obs_cloud_id, ctx.link_generation_before))
    except Exception as exc:
        _raise_if_fatal_child_error(exc)
        print(f'[cloud_sync] Observation {ctx.observation_id}: local media not acknowledged: {exc}', flush=True)
        return 0


def push_observation_measurements(client, observation_id: int) -> ChildPass:
    """A push of one observation's measurements alone (the measurement
    repair, the mosaic backfill): its one inventory read, then every
    measurement row decided. Raises ``CloudSyncError`` naming the rows that
    failed, else ``ChildOpHeld`` naming the rows held or reviewed (every
    other row went)."""
    from utils.cloud_sync_impl.errors import CloudSyncError

    conn = get_connection()
    try:
        row = conn.execute('SELECT cloud_id FROM observations WHERE id = ?', (int(observation_id),)).fetchone()
        conn.commit()
    finally:
        conn.close()
    obs_cloud_id = str((row or [''])[0] or '').strip()
    if not obs_cloud_id:
        raise CloudSyncError(f'obs {observation_id}: not linked to the cloud; measurements not pushed')
    ctx = begin_child_pass(client, int(observation_id), obs_cloud_id)
    reconcile_child_measurements(client, ctx, send=True)
    if ctx.adoption_conflicts:
        raise ctx.adoption_conflicts[0]
    if ctx.failed:
        raise CloudSyncError('; '.join(ctx.failed))
    if ctx.held:
        raise ChildOpHeld('; '.join(ctx.held), reason='review', units=[])
    return ctx
