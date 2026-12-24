"""Observation create identity: ``sync_key`` adoption and one-time legacy recovery.

The per-row state machine for an observation without a ``cloud_id`` (L0):
POST with its committed local ``sync_key``. A ``23505`` naming
``observations_user_sync_key_uidx`` means this database already created the
row (a crash or timeout lost the answer): fetch it by key and owner, link it
when its content equals the local row, otherwise hand it to conflict review.
Never PATCH it. Every other refusal is a plain error.

Rows that existed before the upgrade and were never confirmed in the cloud
carry ``legacy_recovery_pending``. Before such a row's first POST, one
read-only lookup by ``desktop_id`` with ``sync_key IS NULL`` may link an
older desktop's crashed upload. It never writes to the matched row.

The cloud has no observation tombstone: an observation deleted in the cloud
is gone, so a key match is never a deleted row. A linked row whose cloud copy
is gone goes to the existing "cloud copy deleted" flow, never to a POST.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime

from database.schema import get_connection
from utils.taxon_identity import SPORELY_SOURCE_SYSTEM, STATE_EXTERNAL_UNRESOLVED, TaxonIdentity

import utils.cloud_sync_impl.reconciliation.compare as compare
from utils.cloud_sync_impl.errors import (
    CloudSyncError,
    CloudWriteRejectedError,
    ObservationAdoptionConflictError,
)
from utils.cloud_sync_impl.reconciliation.location_provenance import (
    LOCATION_SOURCE_FIELD,
    LOCATION_STATUS_FIELD,
    location_pair_is_writable,
    provenance_pair,
)
from utils.cloud_sync_impl.push_payloads import (
    _observation_compare_payload,
    _observation_push_payload,
)
from utils.cloud_sync_impl.reconciliation.fields import CLASSIFIED_OBSERVATION_FIELDS
from utils.cloud_sync_impl.reconciliation.values import (
    _normalize_observation_int_value,
)

SYNC_KEY_UNIQUE_INDEXES = {
    'observations': 'observations_user_sync_key_uidx',
    'observation_images': 'observation_images_user_sync_key_uidx',
    'spore_measurements': 'spore_measurements_user_sync_key_uidx',
}
LEGACY_RECOVERY_MARKER_COLUMN = 'legacy_recovery_pending'

# The create payload never carries these; the server or a later step owns them.
_CREATE_COMPARE_EXCLUDED_FIELDS = frozenset({'id', 'region_id'})


def is_sync_key_unique_violation(error: Exception, table: str) -> bool:
    """True only for ``23505`` on ``table``'s own ``*_user_sync_key_uidx``."""
    if not isinstance(error, CloudWriteRejectedError) or error.code != '23505':
        return False
    index = SYNC_KEY_UNIQUE_INDEXES.get(str(table or ''))
    if not index:
        return False
    pattern = rf'(?<![A-Za-z0-9_]){re.escape(index)}(?![A-Za-z0-9_])'
    return re.search(pattern, error.message or '') is not None


def local_sync_key(row: dict | None) -> str:
    """The row's committed local key in canonical form, or ``''``."""
    text = str((row or {}).get('sync_key') or '').strip()
    if not text:
        return ''
    try:
        return str(uuid.UUID(text))
    except ValueError:
        return ''


def create_location_pair(client, obs: dict) -> tuple[str | None, str | None]:
    """The location pair a create of ``obs`` sends, as ``_post_new_observation`` does.

    A writable attributed pair travels with the coordinates in the INSERT;
    otherwise neither field is sent and the row is created with NULL/NULL.
    """
    payload = _observation_push_payload(obs, local=True)
    source, status = provenance_pair(obs)
    if (
        not getattr(client, '_observation_location_provenance_unsupported', False)
        and location_pair_is_writable(
            source, status, payload.get('gps_latitude'), payload.get('gps_longitude'),
        )
    ):
        return source, status
    return None, None


def _timestamp(value) -> datetime | None:
    text = str(value or '').strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace('Z', '+00:00'))
    except ValueError:
        return None


def remote_row_never_updated(remote: dict) -> bool:
    """Whether the cloud row is exactly as its INSERT left it.

    The server sets ``created_at`` and ``updated_at`` to the same ``now()`` on
    INSERT and bumps ``updated_at`` on every UPDATE (``trg_observations_updated_at``),
    so equal timestamps prove no write followed the create: not the create's
    own identity step, and no edit anywhere else. Missing values fail closed.
    """
    created = _timestamp(remote.get('created_at'))
    updated = _timestamp(remote.get('updated_at'))
    return created is not None and updated is not None and created == updated


def interrupted_identity_step(obs: dict, remote: dict) -> bool:
    """A proven local selection the create never got to send.

    True only when the remote has no selection and was never updated since
    its INSERT: the crash or timeout fell between the INSERT and the
    identity RPC. A selection that was set and later cleared bumped
    ``updated_at`` and is a difference instead. It only says what the read
    showed: adoption never writes the selection (the RPC takes no
    precondition), it leaves the row dirty for the ordinary push.
    """
    identity = TaxonIdentity.from_row(obs)
    return (
        identity.is_proven_sporely
        and _normalize_observation_int_value(remote.get('selected_sporely_taxon_id')) is None
        # No identity at all: a row created with its own unresolved
        # identity (another client's create) is a difference, not the
        # unfinished step of this desktop's create.
        and all(
            column in remote and not str(remote.get(column) or '').strip()
            for column in _PHASE_TWO_IDENTITY_COLUMNS
        )
        and remote_row_never_updated(remote)
    )


#: What a D3 phase-1 INSERT leaves empty when the identity needs phase 2.
_PHASE_TWO_FIELDS = frozenset({
    'genus', 'species', 'common_name', 'species_guess',
    'red_list_category', 'red_list_categories_json',
})
_PHASE_TWO_IDENTITY_COLUMNS = (
    'selected_sporely_taxon_id', 'taxon_identity_state', 'taxon_identity_source_system',
    'taxon_identity_namespace', 'taxon_identity_external_id', 'taxon_identity_raw_external_id',
)


def needs_identity_phase_two(obs: dict) -> bool:
    """The create's identity needs its own operation (D0 §10): a proven
    concept or an external tuple (the save scheduler's rule)."""
    identity = TaxonIdentity.from_row(obs)
    if identity.is_proven_sporely:
        return True
    return bool(
        identity.state == 'external_unresolved' and identity.source_system
        and identity.namespace and identity.external_id
    )


def interrupted_phase_one(obs: dict, remote: dict) -> bool:
    """A D3 create interrupted between its INSERT and phase 2: the row is
    exactly as phase 1 left it (version 1, never updated, identity and
    assessment empty). Adopted at version 1; phase 2 then runs as the
    ordinary versioned save of a local change (D0 §10 point 3)."""
    if not needs_identity_phase_two(obs):
        return False
    version = remote.get('row_version')
    if version is not None and _normalize_observation_int_value(version) != 1:
        return False
    if not remote_row_never_updated(remote):
        return False
    if any(column not in remote for column in _PHASE_TWO_IDENTITY_COLUMNS):
        # A read without the identity columns proves nothing.
        return False
    for column in (*_PHASE_TWO_FIELDS, *_PHASE_TWO_IDENTITY_COLUMNS):
        if remote.get(column) not in (None, ''):
            return False
    return True


# ── The identity operation (D0 §4.1), shared with the save builder ─────

def _text_or_none(value) -> str | None:
    text = str(value).strip() if value is not None else ''
    return text or None


def build_identity_operation(local: dict) -> dict:
    """``p_identity`` for the local identity unit (D0 §4.1, §4.2).

    The name is the local name. A proven Sporely concept is ``set_sporely``
    (with its provider tuple, and the unresolved fallback when the evidence
    is not Sporely's own: #112's policy); a local external tuple is
    ``set_external_unresolved``; anything else is ``clear`` with the name:
    an unproven local concept is never asserted.
    """
    identity = TaxonIdentity.from_row(local)
    operation: dict = {
        'genus': _text_or_none(local.get('genus')),
        'species': _text_or_none(local.get('species')),
        'common_name': _text_or_none(local.get('common_name')),
    }
    provider = None
    if identity.has_external_evidence and identity.source_system and identity.namespace and identity.external_id:
        provider = {
            'source_system': identity.source_system,
            'namespace': identity.namespace,
            'external_id': identity.external_id,
            'raw_external_id': identity.raw_external_id,
        }
    if identity.is_proven_sporely:
        operation.update(action='set_sporely', sporely_taxon_id=int(identity.sporely_taxon_id))
        if provider is not None:
            operation['provider'] = provider
            if identity.source_system != SPORELY_SOURCE_SYSTEM:
                operation['fallback'] = 'external_unresolved'
    elif identity.state == STATE_EXTERNAL_UNRESOLVED and provider is not None:
        operation.update(action='set_external_unresolved', provider=provider)
    else:
        operation['action'] = 'clear'
    return operation


def _requested_identity_columns(operation: dict) -> dict:
    provider = operation.get('provider') or {}
    action = operation.get('action')
    return {
        'genus': operation.get('genus'), 'species': operation.get('species'),
        'common_name': operation.get('common_name'),
        'selected_sporely_taxon_id': operation.get('sporely_taxon_id') if action == 'set_sporely' else None,
        'taxon_identity_state': {'set_sporely': 'sporely_v2',
                                 'set_external_unresolved': 'external_unresolved'}.get(action),
        'taxon_identity_source_system': provider.get('source_system'),
        'taxon_identity_namespace': provider.get('namespace'),
        'taxon_identity_external_id': provider.get('external_id'),
        'taxon_identity_raw_external_id': provider.get('raw_external_id'),
    }


def _identity_unit_matches(obs: dict, remote: dict, *, legacy: bool = False) -> bool:
    """Whether ``remote`` holds the identity a create of ``obs`` writes, as
    the classifier compares identities. Comparing only the selected ID is
    never enough (D0 §10 point 3): two different unresolved identities both
    carry none, so without a selected concept the state and the provider
    tuple (source, namespace, external id; each column on its own) must
    match. Beside a selected concept the cloud's provider tuple is its own
    identification provenance (a released desktop wrote the Sporely tuple,
    the web a provider's), so the concept alone decides; the verbatim raw
    value never does. A row read without these columns proves nothing and
    fails closed. The name is compared with the other create fields."""
    operation = build_identity_operation(obs)
    expected = _requested_identity_columns(operation)
    if any(column not in remote for column in _PHASE_TWO_IDENTITY_COLUMNS):
        return False
    provider = operation.get('provider') or {}
    if operation.get('action') == 'set_external_unresolved' and provider.get('source_system') == 'sporely' \
            and provider.get('namespace') == 'sporely_taxon_id' \
            and _normalize_observation_int_value(remote.get('selected_sporely_taxon_id')) is not None \
            and str(provider.get('external_id') or '').strip() == str(remote.get('selected_sporely_taxon_id')):
        # A local Sporely-namespace tuple naming exactly the cloud's concept
        # is that concept (the classifier's key and the save's restatement).
        return True
    want = _normalize_observation_int_value(expected.get('selected_sporely_taxon_id'))
    if want != _normalize_observation_int_value(remote.get('selected_sporely_taxon_id')):
        return False
    if want is not None:
        return True
    if legacy and not any(_text_or_none(remote.get(column)) for column in _PHASE_TWO_IDENTITY_COLUMNS[1:5]):
        # ``legacy``: compared with what a released desktop (v0.9.25) sent.
        # It uploaded an unresolved observation's name and skipped its
        # provider tuple, so a row without any identity is that upload.
        return True
    return all(
        _text_or_none(expected.get(column)) == _text_or_none(remote.get(column))
        for column in _PHASE_TWO_IDENTITY_COLUMNS[1:5]
    )


def observation_create_content_matches(
    obs: dict,
    remote: dict,
    *,
    location_pair: tuple[str | None, str | None] | None = None,
    allow_interrupted_identity: bool = False,
    legacy: bool = False,
) -> bool:
    """Whether ``remote`` holds exactly what a create of ``obs`` uploads.

    Fails closed on every difference, including the taxonomy selection: the
    remote must carry the proven local Sporely identity, or none when the
    local row asserts none. With ``allow_interrupted_identity`` (adoption of
    this database's own keyed row), a missing selection on a row never
    updated since its INSERT is the create's unfinished identity step, not a
    difference (see :func:`interrupted_identity_step`); a cleared or changed
    selection still is. ``location_pair`` is the pair the create sent (see
    :func:`create_location_pair`); ``None`` skips the pair, for rows written
    by older desktops that never uploaded it. ``legacy``: ``remote`` is a
    released desktop's keyless upload, compared with what that build sent
    (an unresolved identity's name without its provider tuple).
    """
    # A released desktop's INSERT carried the names and the assessment (its
    # taxon RPC came after): no D3 phase one is ever a legacy upload.
    phase_one = bool(allow_interrupted_identity and not legacy and interrupted_phase_one(obs, remote))
    interrupted = phase_one or bool(allow_interrupted_identity and interrupted_identity_step(obs, remote))
    if not interrupted and not _identity_unit_matches(obs, remote, legacy=legacy):
        # (It compares the selected concept first; a local Sporely-namespace
        # tuple of the cloud's own concept is that concept.)
        return False
    if location_pair is not None:
        remote_pair = (remote.get(LOCATION_SOURCE_FIELD), remote.get(LOCATION_STATUS_FIELD))
        if tuple(location_pair) != remote_pair:
            return False
    create_fields = set(_observation_push_payload(obs, local=True)) - _CREATE_COMPARE_EXCLUDED_FIELDS
    local_payload = _observation_compare_payload(obs, local=True)
    remote_payload = _observation_compare_payload(remote, local=False)
    for field in CLASSIFIED_OBSERVATION_FIELDS:
        if field not in create_fields or (phase_one and field in _PHASE_TWO_FIELDS):
            continue
        if not compare.same_observation(field, local_payload.get(field), remote_payload.get(field)):
            return False
    return True


def _read_observations(client, filters: str, *, limit: int) -> list[dict]:
    return client._read_observation_rows(
        client._get,
        lambda select: (
            f'observations?{filters}&user_id=eq.{client.user_id}'
            f'&select={select}&order=id.asc&limit={int(limit)}'
        ),
    )


def adopt_observation_by_sync_key(client, obs: dict, sync_key: str, *,
                                  allow_interrupted_identity: bool = True) -> tuple[str, dict]:
    """Resolve a create that hit this database's own row; never writes.

    Returns ``(cloud_id, remote_row)`` when the content equals the local row.
    Raises :class:`ObservationAdoptionConflictError` when it differs, and a
    plain :class:`CloudSyncError` when the keyed row is not visible.
    """
    rows = _read_observations(client, f'sync_key=eq.{sync_key}', limit=2)
    if len(rows) != 1:
        raise CloudSyncError(
            f"observation {obs.get('id')}: create reported an existing row for its "
            f'sync key, but {len(rows)} same-owner rows carry it; left for retry'
        )
    remote = dict(rows[0] or {})
    cloud_id = str(remote.get('id') or '').strip()
    if not cloud_id:
        raise CloudSyncError(f"observation {obs.get('id')}: adopted row has no id")
    if not observation_create_content_matches(
        obs, remote,
        location_pair=create_location_pair(client, obs),
        allow_interrupted_identity=allow_interrupted_identity,
    ):
        raise ObservationAdoptionConflictError(
            f"observation {obs.get('id')}: its cloud copy {cloud_id} (same sync key) "
            f'differs from the local row; needs review',
            cloud_id=cloud_id,
            remote=remote,
        )
    return cloud_id, remote


# A link made without a cloud write (adoption, legacy recovery) is committed
# locally in one transaction with its baseline and pending status, by the
# facade's ``_commit_linked_observation``. These record, for the rest of the
# run, that the row's local state is already final: push_all must neither
# restamp it nor replace its baseline with a fresh read.
_ADOPTED_BASES_ATTR = '_adopted_observation_bases'


def remember_adopted_base(client, cloud_id: str, remote: dict) -> None:
    bases = getattr(client, _ADOPTED_BASES_ATTR, None)
    if not isinstance(bases, dict):
        bases = {}
        setattr(client, _ADOPTED_BASES_ATTR, bases)
    bases[str(cloud_id)] = dict(remote or {})


def take_adopted_base(client, cloud_id: str) -> dict | None:
    """The fetched row a committed link was judged on, once; ``None`` otherwise."""
    bases = getattr(client, _ADOPTED_BASES_ATTR, None)
    if not isinstance(bases, dict):
        return None
    return bases.pop(str(cloud_id), None)


def _clear_legacy_recovery_marker(local_id: int) -> None:
    connection = get_connection()
    try:
        connection.execute(
            f'UPDATE observations SET {LEGACY_RECOVERY_MARKER_COLUMN} = 0 WHERE id = ?',
            (int(local_id),),
        )
        connection.commit()
    finally:
        connection.close()


def recover_legacy_observation(client, obs: dict) -> tuple[dict | None, bool]:
    """One-time lookup for an older desktop's lost upload of ``obs``.

    Returns ``(remote_row, False)`` when exactly one keyless same-owner row
    carries this local id and equals the local content. Nothing is written,
    locally or to the cloud: the caller commits the link, its baseline and
    the cleared marker together. Otherwise clears the marker and returns
    ``(None, True)``: a possible duplicate. The caller then POSTs a new keyed
    row. A row found here is never PATCHed or deleted.
    """
    if not bool(obs.get(LEGACY_RECOVERY_MARKER_COLUMN)):
        return None, False
    local_id = int(obs['id'])
    rows = _read_observations(
        client, f'sync_key=is.null&desktop_id=eq.{local_id}', limit=2,
    )
    if len(rows) == 1 and observation_create_content_matches(
        obs, dict(rows[0] or {}), legacy=True,
        # v0.9.25 set the selected taxon in a separate RPC after the INSERT:
        # a crash between the two left a never-updated row without one.
        allow_interrupted_identity=True,
    ):
        if str(rows[0].get('id') or '').strip():
            return dict(rows[0]), False
    # No match, several matches or different content: an earlier upload may
    # still exist under a row this lookup cannot prove, so every outcome
    # other than a link is reported as a possible duplicate.
    _clear_legacy_recovery_marker(local_id)
    print(
        f'[cloud_sync] legacy recovery: obs {local_id} not linked '
        f'(matches={len(rows)}); uploading as a new row, possible duplicate '
        f'of an earlier upload',
        flush=True,
    )
    return None, True
