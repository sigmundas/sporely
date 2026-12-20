"""Image and measurement create identity on the per-row state machine.

A child row (an ``observation_images`` or ``spore_measurements`` row) is
created only under a parent whose ``cloud_id`` is committed locally and equals
the cloud parent it targets; otherwise it is deferred and stays dirty
(:class:`ChildParentNotLinkedError`).

State L0 (key, no ``cloud_id``): POST with the committed local ``sync_key``.
A ``23505`` naming the table's ``*_user_sync_key_uidx`` means this database
already created the row and lost the answer: fetch it by key and owner and
judge it (:func:`judge_child_row`). It links only when it sits under the same
parent, is not deleted in the cloud and holds the local content; otherwise
:class:`ChildAdoptionConflictError`. It is never PATCHed, re-parented or
resurrected. Every other refusal is a plain error.

Rows marked ``legacy_recovery_pending`` first make one read-only lookup for a
keyless row with ``desktop_id`` equal to the local id under the already-linked
parent (:func:`recover_legacy_child`). It never writes to the matched row.

A link made here is never written to the cloud. The caller commits the local
``cloud_id`` (and clears the marker) only once the row's own work is done, so
a crash before that commit repeats the same decision on retry.
"""

from __future__ import annotations

from dataclasses import dataclass

from database.observation_sync_state import mark_child_pending
from database.schema import get_connection

import utils.cloud_sync_impl.child_writer as child_writer
from utils.cloud_sync_impl.baseline import remember_judged_child_row
from utils.cloud_sync_impl.sync_commit import (
    AUTOMATIC,
    RESOLUTION,
    abandon_child_op,
    acknowledge_child_op,
    hold_child_op_uncertain,
    in_resolution_scope,
    mark_child_op_sending,
)
from utils.cloud_sync_impl.sync_writer import ChildOpHeld, WriteNoAnswerError
from utils.cloud_sync_impl.errors import (
    ChildAdoptionConflictError,
    ChildParentNotLinkedError,
    CloudSyncError,
    CloudUploadRefusedError,
    CloudWriteRejectedError,
)
from utils.cloud_sync_impl.fault_injection import sync_fault_point
from utils.cloud_sync_impl.observation_identity import (
    LEGACY_RECOVERY_MARKER_COLUMN,
    is_sync_key_unique_violation,
    local_sync_key,
)
from utils.cloud_sync_impl.progress import _increment_sync_summary


@dataclass(frozen=True)
class ChildTable:
    cloud_table: str
    local_table: str
    parent_column: str
    local_parent_table: str
    label: str
    summary_prefix: str


CHILD_TABLES = {
    'observation_images': ChildTable(
        cloud_table='observation_images',
        local_table='images',
        parent_column='observation_id',
        local_parent_table='observations',
        label='image',
        summary_prefix='images',
    ),
    'spore_measurements': ChildTable(
        cloud_table='spore_measurements',
        local_table='spore_measurements',
        parent_column='image_id',
        local_parent_table='images',
        label='measurement',
        summary_prefix='measurements',
    ),
}



#: The child operation kind of a create, per table (S4b: every child
#: create is an operation record, ``child_writer.authorize_child``).
_CREATE_KINDS = {
    'observation_images': 'photo',
    'spore_measurements': 'measurement',
}
#: Jobs a create makes owed (their inputs changed).
_CREATE_JOBS = {
    'observation_images': (),
    'spore_measurements': ('mosaic', 'spore_summary'),
}

def _spec(table: str) -> ChildTable:
    spec = CHILD_TABLES.get(str(table or ''))
    if spec is None:
        raise ValueError(f'not a child sync table: {table!r}')
    return spec


def committed_parent_cloud_id(table: str, local_row: dict) -> str:
    """The parent's ``cloud_id`` as committed in the local database, or ``''``."""
    spec = _spec(table)
    try:
        parent_id = int((local_row or {}).get(spec.parent_column) or 0)
    except (TypeError, ValueError):
        parent_id = 0
    if parent_id <= 0:
        return ''
    connection = get_connection()
    try:
        row = connection.execute(
            f'SELECT cloud_id FROM {spec.local_parent_table} WHERE id = ?', (parent_id,),
        ).fetchone()
    finally:
        connection.close()
    return str((row[0] if row else '') or '').strip()


def require_committed_parent(table: str, local_row: dict, parent_cloud_id: str) -> None:
    """Defer a child whose parent has no committed ``cloud_id`` equal to the target."""
    spec = _spec(table)
    target = str(parent_cloud_id or '').strip()
    committed = committed_parent_cloud_id(table, local_row)
    if not target or committed != target:
        raise ChildParentNotLinkedError(
            f"{spec.label} {(local_row or {}).get('id')}: deferred until its parent's "
            f'cloud_id is committed locally (committed={committed or "none"}, '
            f'target={target or "none"})'
        )


def clear_legacy_marker(connection, local_table: str, local_id: int) -> None:
    """Clear the one-time marker inside the caller's transaction, if the column exists."""
    columns = {str(row[1]) for row in connection.execute(f'PRAGMA table_info({local_table})')}
    if LEGACY_RECOVERY_MARKER_COLUMN in columns:
        connection.execute(
            f'UPDATE {local_table} SET {LEGACY_RECOVERY_MARKER_COLUMN} = 0 WHERE id = ?',
            (int(local_id),),
        )


def _clear_legacy_marker_now(local_table: str, local_id: int) -> None:
    connection = get_connection()
    try:
        clear_legacy_marker(connection, local_table, local_id)
        connection.commit()
    finally:
        connection.close()


# An image create or anchor promotion runs after its observation was already
# stamped synced, so a crash before the image's local link commit would
# otherwise wait for the periodic pending-image scan (which never sees a
# linked anchor being promoted). This marker, set before the request and
# cleared with the link commit, makes the next push re-dirty the observation.
CHILD_CREATE_PENDING_SETTING_PREFIX = 'sporely_cloud_child_create_pending_obs_'


def _child_create_pending_key(local_observation_id) -> str:
    return f'{CHILD_CREATE_PENDING_SETTING_PREFIX}{int(local_observation_id)}'


def _has_settings_table(connection) -> bool:
    return connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='settings'"
    ).fetchone() is not None


def mark_child_create_pending(local_observation_id) -> None:
    connection = get_connection()
    try:
        if not _has_settings_table(connection):
            return
        connection.execute(
            'INSERT INTO settings (key, value) VALUES (?, ?) '
            'ON CONFLICT(key) DO UPDATE SET value = excluded.value',
            (_child_create_pending_key(local_observation_id), '1'),
        )
        connection.commit()
    finally:
        connection.close()


def clear_child_create_pending(connection, local_observation_id) -> None:
    """Clear the marker inside the caller's link-commit transaction."""
    if not _has_settings_table(connection):
        return
    connection.execute(
        'DELETE FROM settings WHERE key = ?', (_child_create_pending_key(local_observation_id),),
    )


def redirty_interrupted_child_creates() -> list[int]:
    """Re-dirty every observation whose image create was interrupted.

    One transaction marks each such observation dirty and drops its marker:
    from then on the dirty status carries the retry, which repeats the same
    create and adopts the row it may have left. Returns the observation ids.
    """
    connection = get_connection()
    try:
        if not _has_settings_table(connection):
            return []
        keys = [
            str(row[0]) for row in connection.execute(
                'SELECT key FROM settings WHERE key LIKE ?',
                (f'{CHILD_CREATE_PENDING_SETTING_PREFIX}%',),
            ).fetchall()
        ]
        observation_ids = []
        cursor = connection.cursor()
        for key in keys:
            try:
                observation_id = int(key[len(CHILD_CREATE_PENDING_SETTING_PREFIX):])
            except ValueError:
                observation_id = 0
            if observation_id > 0:
                mark_child_pending(cursor, observation_id)  # a retry, not a user edit
                observation_ids.append(observation_id)
            cursor.execute('DELETE FROM settings WHERE key = ?', (key,))
        connection.commit()
    finally:
        connection.close()
    return observation_ids


def read_child_rows(client, table: str, filters: str, *, limit: int) -> list[dict]:
    """Same-owner rows of ``table`` matching ``filters``, oldest id first."""
    spec = _spec(table)
    if spec.cloud_table == 'observation_images':
        rows = client._read_observation_image_rows(
            client._get,
            lambda select: (
                f'observation_images?{filters}&user_id=eq.{client.user_id}'
                f'&select={select}&order=id.asc&limit={int(limit)}'
            ),
        )
    else:
        rows = client._get(
            f'spore_measurements?{filters}&user_id=eq.{client.user_id}'
            f'&select=*&order=id.asc&limit={int(limit)}'
        )
    return [dict(row or {}) for row in (rows or [])]


def judge_child_row(
    table: str,
    local_row: dict,
    remote: dict,
    *,
    parent_cloud_id: str,
    content_matches,
) -> None:
    """Raise :class:`ChildAdoptionConflictError` unless ``remote`` may be linked."""
    spec = _spec(table)
    local_id = (local_row or {}).get('id')
    cloud_id = str((remote or {}).get('id') or '').strip()
    remote_parent = str((remote or {}).get(spec.parent_column) or '').strip()
    if remote_parent != str(parent_cloud_id or '').strip():
        raise ChildAdoptionConflictError(
            f'{spec.label} {local_id}: its cloud copy {cloud_id} sits under '
            f'{spec.parent_column}={remote_parent or "none"}, not {parent_cloud_id}; '
            f'never re-parented',
            table=spec.cloud_table, cloud_id=cloud_id, reason='parent',
        )
    if str((remote or {}).get('deleted_at') or '').strip():
        raise ChildAdoptionConflictError(
            f'{spec.label} {local_id}: its cloud copy {cloud_id} was deleted in the '
            f'cloud; never recreated',
            table=spec.cloud_table, cloud_id=cloud_id, reason='deleted',
        )
    if not content_matches(dict(remote or {})):
        raise ChildAdoptionConflictError(
            f'{spec.label} {local_id}: its cloud copy {cloud_id} (same sync key) '
            f'differs from the local row; needs review',
            table=spec.cloud_table, cloud_id=cloud_id, reason='content',
        )


def adopt_child_by_sync_key(
    client,
    table: str,
    local_row: dict,
    sync_key: str,
    *,
    parent_cloud_id: str,
    content_matches,
) -> dict:
    """Resolve a create that hit this database's own keyed row; never writes."""
    spec = _spec(table)
    rows = read_child_rows(client, table, f'sync_key=eq.{sync_key}', limit=2)
    if len(rows) != 1 or not str(rows[0].get('id') or '').strip():
        raise CloudSyncError(
            f"{spec.label} {(local_row or {}).get('id')}: create reported an existing "
            f'row for its sync key, but {len(rows)} same-owner rows carry it; left for retry'
        )
    remote = rows[0]
    judge_child_row(
        table, local_row, remote,
        parent_cloud_id=parent_cloud_id, content_matches=content_matches,
    )
    return remote


def recover_legacy_child(
    client,
    table: str,
    local_row: dict,
    *,
    parent_cloud_id: str,
    content_matches,
) -> tuple[dict | None, bool]:
    """One-time lookup for an older desktop's lost upload of a marked child.

    Restricted to the already-linked parent. Returns ``(remote_row, False)``
    for exactly one keyless match that may be linked; nothing is written and
    the caller commits the link with the cleared marker. Otherwise clears the
    marker and returns ``(None, True)``: a possible duplicate, and the caller
    POSTs a new keyed row. A row found here is never PATCHed or deleted.
    """
    if not bool((local_row or {}).get(LEGACY_RECOVERY_MARKER_COLUMN)):
        return None, False
    spec = _spec(table)
    local_id = int(local_row['id'])
    rows = read_child_rows(
        client,
        table,
        f'sync_key=is.null&desktop_id=eq.{local_id}'
        f'&{spec.parent_column}=eq.{parent_cloud_id}',
        limit=2,
    )
    if len(rows) == 1 and str(rows[0].get('id') or '').strip():
        try:
            judge_child_row(
                table, local_row, rows[0],
                parent_cloud_id=parent_cloud_id, content_matches=content_matches,
            )
        except ChildAdoptionConflictError:
            pass
        else:
            return rows[0], False
    _clear_legacy_marker_now(spec.local_table, local_id)
    print(
        f'[cloud_sync] legacy recovery: {spec.label} {local_id} not linked '
        f'(matches={len(rows)}); uploading as a new row, possible duplicate '
        f'of an earlier upload',
        flush=True,
    )
    return None, True


def create_child_row(
    client,
    table: str,
    local_row: dict,
    payload: dict,
    *,
    parent_cloud_id: str,
    content_matches,
    summary: dict | None,
    count_adoption: bool = True,
) -> tuple[str, dict | None]:
    """State L0 for one child row: create it, or find this database's own copy.

    Returns ``(cloud_id, None)`` for a new row, and ``(cloud_id, remote_row)``
    for a row linked without any cloud write (sync-key adoption or legacy
    recovery). ``content_matches(remote_row)`` decides whether a found row
    holds what this create uploads. Nothing local is committed here. A caller
    that may leave a found row for a later step passes ``count_adoption=False``
    and counts the link itself.
    """
    spec = _spec(table)
    local_id = (local_row or {}).get('id')
    sync_key = local_sync_key(local_row)
    if not sync_key:
        raise CloudSyncError(
            f'{spec.label} {local_id}: no committed sync key; refusing to create a cloud row'
        )
    require_committed_parent(table, local_row, parent_cloud_id)
    recovered, possible_duplicate = recover_legacy_child(
        client, table, local_row,
        parent_cloud_id=parent_cloud_id, content_matches=content_matches,
    )
    if recovered is not None:
        cloud_id = str(recovered.get('id') or '').strip()
        remember_judged_child_row(client, spec.cloud_table, recovered)
        print(
            f'[cloud_sync] legacy recovery: {spec.label} {local_id} linked to cloud '
            f'{cloud_id} (no cloud write)',
            flush=True,
        )
        if count_adoption:
            _increment_sync_summary(summary, f'{spec.summary_prefix}_adopted')
        # Unlike a sync-key adoption, this row may be another database's
        # upload: nothing is ever written to it, its media included.
        return cloud_id, {**recovered, LEGACY_LINK_FLAG: True}
    if possible_duplicate:
        _increment_sync_summary(summary, f'{spec.summary_prefix}_possible_duplicate')

    body = dict(payload or {})
    # Defense in depth: desktop_id is never sent (the server refuses it beside
    # a sync_key, which would stop every upload of this run).
    body.pop('desktop_id', None)
    body['sync_key'] = sync_key
    op = _authorize_create(table, local_row, body, sync_key)
    if spec.cloud_table == 'observation_images':
        mark_child_create_pending(local_row.get('observation_id'))
    sync_fault_point('before_request', table=spec.cloud_table)
    if not mark_child_op_sending(op):
        raise ChildOpHeld(f'{op.unit_key}: its create was settled meanwhile', reason='settled',
                          units=[op.unit_key])
    try:
        rows = client._post(spec.cloud_table, body, op=op)
    except CloudUploadRefusedError:
        abandon_child_op(op)            # refused before anything ran: nothing was created
        raise
    except (CloudWriteRejectedError, WriteNoAnswerError) as exc:
        if isinstance(exc, WriteNoAnswerError):
            # Sent once and unanswered (sync_writer): the row's own key
            # decides. Found: the INSERT landed and is adopted. Not found: it
            # may not have landed, or landed and was deleted: uncertain,
            # held and reported, never resent automatically (the user's
            # "Upload again" ends it, redesign §2 "uncertain outcome").
            if not read_child_rows(client, table, f'sync_key=eq.{sync_key}', limit=2):
                hold_child_op_uncertain(op)
                raise ChildOpHeld(f'{op.unit_key}: its create got no answer and no cloud row carries its '
                                  f'sync key; uncertain, held', reason='uncertain', units=[op.unit_key]) from exc
        elif not is_sync_key_unique_violation(exc, spec.cloud_table):
            abandon_child_op(op)        # a definite refusal: nothing was created
            raise
        try:
            remote = adopt_child_by_sync_key(
                client, table, local_row, sync_key,
                parent_cloud_id=parent_cloud_id, content_matches=content_matches,
            )
        except Exception:
            abandon_child_op(op)        # the row exists; its review decides it
            raise
        acknowledge_child_op(op, baseline=None, row_version=None, cloud_id=str(remote.get('id') or ''),
                             local_id=_safe_local_id(local_row), pending_jobs=_CREATE_JOBS[spec.cloud_table])
        cloud_id = str(remote.get('id') or '').strip()
        remember_judged_child_row(client, spec.cloud_table, remote)
        print(
            f'[cloud_sync] {spec.label} {local_id}: create already landed; adopted '
            f'cloud {cloud_id} by sync key (no PATCH)',
            flush=True,
        )
        if count_adoption:
            _increment_sync_summary(summary, f'{spec.summary_prefix}_adopted')
        return cloud_id, remote
    if isinstance(rows, list) and rows:
        cloud_id = str((rows[0] or {}).get('id') or '').strip()
    elif isinstance(rows, dict):
        cloud_id = str(rows.get('id') or '').strip()
    else:
        cloud_id = ''
    if not cloud_id:
        # Accepted without a row: its key decides at the next sync.
        raise CloudSyncError(f'{spec.label} {local_id}: create returned no id')
    sync_fault_point('after_insert', table=spec.cloud_table)
    # The INSERT is acknowledged: its record ends (the local link is the
    # caller's commit, after the row's own work; a crash before it repeats
    # the create, which the unique key turns into an adoption).
    acknowledge_child_op(op, baseline=None, row_version=None, cloud_id=cloud_id,
                         local_id=_safe_local_id(local_row), pending_jobs=_CREATE_JOBS[spec.cloud_table])
    return cloud_id, None


def _safe_local_id(local_row: dict) -> int | None:
    try:
        return int((local_row or {}).get('id') or 0) or None
    except (TypeError, ValueError):
        return None


def _local_observation_binding(table: str, local_row: dict) -> tuple[int, str, int]:
    """The local observation of a child row, its cloud id and link generation."""
    spec = _spec(table)
    connection = get_connection()
    try:
        if spec.cloud_table == 'observation_images':
            row = connection.execute(
                'SELECT id, cloud_id, sync_link_generation FROM observations WHERE id = ?',
                (int((local_row or {}).get('observation_id') or 0),),
            ).fetchone()
        else:
            row = connection.execute(
                'SELECT o.id, o.cloud_id, o.sync_link_generation FROM images i '
                'JOIN observations o ON o.id = i.observation_id WHERE i.id = ?',
                (int((local_row or {}).get('image_id') or 0),),
            ).fetchone()
        connection.commit()
    finally:
        connection.close()
    if row is None:
        return 0, '', 0
    return int(row[0]), str(row[1] or '').strip(), int(row[2] or 0)


def _authorize_create(table: str, local_row: dict, body: dict, sync_key: str):
    """The create's operation record (``child_writer.authorize_child``):
    the binding, the review lock of the unlinked row and its collective
    locks, the privacy hold and the outstanding-operation refusal, in one
    transaction, before anything is sent. Raises :class:`ChildOpHeld`."""
    spec = _spec(table)
    kind = _CREATE_KINDS[spec.cloud_table]
    local_id = _safe_local_id(local_row)
    observation_id, obs_cloud_id, generation = _local_observation_binding(table, local_row)
    unit = f'{kind}:local:{local_id}'
    if not observation_id or not obs_cloud_id or not local_id:
        raise ChildOpHeld(f'{unit}: its observation is not linked; not created', reason='binding', units=[unit])
    return child_writer.authorize_child(
        observation_id=observation_id, cloud_observation_id=obs_cloud_id, link_generation=generation,
        kind=kind, unit_key=unit, op='create', account=str(body.get('user_id') or ''),
        authority=RESOLUTION if in_resolution_scope() else AUTOMATIC,
        expected_row_version=None, sent=dict(body), before={}, sync_key=sync_key, local_id=local_id,
    )


# The image push reserves its row through ``push_image_metadata``, which
# returns only the id. A row that call linked without a write is recorded
# here so the caller never deletes, re-reserves or PATCHes it.
_ADOPTED_CHILD_ROWS_ATTR = '_adopted_child_rows'

# Set on the row ``create_child_row`` returns for a one-time legacy recovery
# link (never on a stored snapshot). Such a row receives no write of any kind:
# no confirming byte upload, no parent cover repair.
LEGACY_LINK_FLAG = '_sporely_legacy_recovery_link'


def is_legacy_link(row: dict | None) -> bool:
    return bool((row or {}).get(LEGACY_LINK_FLAG))


def remember_adopted_child(client, table: str, cloud_id: str, remote: dict) -> None:
    rows = getattr(client, _ADOPTED_CHILD_ROWS_ATTR, None)
    if not isinstance(rows, dict):
        rows = {}
        setattr(client, _ADOPTED_CHILD_ROWS_ATTR, rows)
    rows[(str(table), str(cloud_id))] = dict(remote or {})


def take_adopted_child(client, table: str, cloud_id: str) -> dict | None:
    rows = getattr(client, _ADOPTED_CHILD_ROWS_ATTR, None)
    if not isinstance(rows, dict):
        return None
    return rows.pop((str(table), str(cloud_id)), None)


def link_reviewed_key_pairs(
    local_observation_id: int,
    cloud_observation_id: str,
    *,
    remote_images: list[dict] | None,
    remote_measurements: list[dict] | None,
    pairs: set[tuple[str, int, str]] | None = None,
) -> dict[str, list[tuple[int, str]]]:
    """Explicit conflict resolution: link unlinked children to their own keyed rows.

    Conflict review pairs an unlinked local image or measurement with the
    cloud row carrying its ``sync_key`` (this database's own create, whose
    answer was lost). Ordinary sync never links such a row when it differs;
    once the owner resolves the conflict, the reviewed pair is linked locally
    so either choice runs on the verified ``cloud_id`` path (PATCH by id, or
    apply the cloud row). Only a row carrying the local key, under the
    already-linked parent and not deleted, is linked; nothing is written to
    the cloud. ``pairs`` limits the links to reviewed ``(table, local_id,
    cloud_id)`` items (``'images'`` / ``'spore_measurements'``); ``None``
    links every key pair of the observation (a whole-observation choice).
    """
    cloud_obs = str(cloud_observation_id or '').strip()
    linked: dict[str, list[tuple[int, str]]] = {'images': [], 'spore_measurements': []}
    if not cloud_obs:
        return linked

    def _active_by_key(rows) -> dict[str, dict]:
        by_key: dict[str, dict] = {}
        for row in rows or []:
            key = local_sync_key(row)
            if key and not str((row or {}).get('deleted_at') or '').strip():
                by_key[key] = dict(row)
        return by_key

    def _wanted(table: str, local_id: int, cloud_id: str) -> bool:
        return pairs is None or (table, int(local_id), str(cloud_id)) in pairs

    remote_images_by_key = _active_by_key(remote_images)
    remote_measurements_by_key = _active_by_key(remote_measurements)
    conn = get_connection()
    try:
        if pairs is not None:
            # A reviewed measurement brings its parent pair along: the parent
            # image must be linked for the measurement's parent check, even
            # when the image itself needed no choice.
            remote_image_of = {
                str(row.get('id') or '').strip(): str(row.get('image_id') or '').strip()
                for row in remote_measurements or []
            }
            pairs = set(pairs)
            for table, local_id, cloud_id in list(pairs):
                if table != 'spore_measurements':
                    continue
                parent_row = conn.execute(
                    'SELECT image_id FROM spore_measurements WHERE id = ?', (int(local_id),),
                ).fetchone()
                remote_parent = remote_image_of.get(str(cloud_id), '')
                if parent_row is not None and parent_row[0] and remote_parent:
                    pairs.add(('images', int(parent_row[0]), remote_parent))
        keyed_tables = {
            table for table in ('images', 'spore_measurements')
            if 'sync_key' in {str(info[1]) for info in conn.execute(f'PRAGMA table_info({table})')}
        }
        if keyed_tables != {'images', 'spore_measurements'}:
            # A database without keys holds no key pair to link.
            return linked
        image_rows = conn.execute(
            'SELECT id, cloud_id, sync_key FROM images WHERE observation_id = ?',
            (int(local_observation_id),),
        ).fetchall()
        for image_id, image_cloud_id, image_key in image_rows:
            if str(image_cloud_id or '').strip():
                continue
            remote = remote_images_by_key.get(local_sync_key({'sync_key': image_key}))
            if remote is None or str(remote.get('observation_id') or '').strip() != cloud_obs:
                continue
            remote_id = str(remote.get('id') or '').strip()
            if remote_id and _wanted('images', image_id, remote_id):
                conn.execute(
                    'UPDATE images SET cloud_id = ? WHERE id = ? AND cloud_id IS NULL',
                    (remote_id, int(image_id)),
                )
                linked['images'].append((int(image_id), remote_id))
        measurement_rows = conn.execute(
            'SELECT measurement.id, measurement.cloud_id, measurement.sync_key, image.cloud_id '
            'FROM spore_measurements AS measurement '
            'JOIN images AS image ON image.id = measurement.image_id '
            'WHERE image.observation_id = ?',
            (int(local_observation_id),),
        ).fetchall()
        for measurement_id, measurement_cloud_id, measurement_key, parent_cloud_id in measurement_rows:
            if str(measurement_cloud_id or '').strip():
                continue
            remote = remote_measurements_by_key.get(local_sync_key({'sync_key': measurement_key}))
            parent = str(parent_cloud_id or '').strip()
            if remote is None or not parent or str(remote.get('image_id') or '').strip() != parent:
                continue
            remote_id = str(remote.get('id') or '').strip()
            if remote_id and _wanted('spore_measurements', measurement_id, remote_id):
                conn.execute(
                    'UPDATE spore_measurements SET cloud_id = ? WHERE id = ? AND cloud_id IS NULL',
                    (remote_id, int(measurement_id)),
                )
                linked['spore_measurements'].append((int(measurement_id), remote_id))
        conn.commit()
    finally:
        conn.close()
    for table, rows in linked.items():
        for local_id, remote_id in rows:
            print(
                f'[cloud_sync] conflict resolution: {"image" if table == "images" else "measurement"} '
                f'{local_id} linked to '
                f'its keyed cloud row {remote_id} (no cloud write)',
                flush=True,
            )
    return linked
