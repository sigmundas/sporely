"""The frozen create marker and the single-send INSERT (sync-integrity D3).

Normative text: ``docs/plans/active/2026-12-14-d0-save-observation-contract.md``
§10 (creation and adoption). The web queue's implementation of the same
protocol is sporely-web ``src/queue-create.js``.

A new observation is created in up to two phases, frozen in a **create
marker** before anything is sent (``observation_sync_create_markers``):

- **phase 1**, one direct INSERT with the ``sync_key``. When a phase 2 will
  run, it carries the identity unit, the assessment unit and
  ``species_guess`` empty;
- **phase 2**, ``save_observation`` of the identity and its assessment at
  ``p_expected_row_version => 1``, with a mutation id frozen in the marker
  before the INSERT is sent. A plain-name observation has no phase 2.

The INSERT is sent **once**: the shared HTTP helper's transport retry is
not used for it, and no sync re-sends it. After an ambiguous answer (or a
restart while the marker is outstanding) the row is looked up by owner and
``sync_key`` and compared with the frozen marker, never with the current
local row (:func:`classify_found_row`). Nothing found makes the create
**uncertain**: it waits for the user (:func:`recreate_uncertain_creates`).

The marker ends in the transaction that installs the link
(``sync_commit.install_link``), which also stores phase 2 as the row's
persisted ``save_observation`` attempt, so phase 2 is then delivered,
resent or settled by the ordinary attempt scheduler with the frozen id.

Rows created by older builds have no marker: their create keeps the
pre-marker behaviour (a ``23505`` adopts by ``sync_key`` against the local
row). A ``23505`` answer to a marker's own INSERT proves that INSERT did not
run (it is the only delivery), so it is handled the same way.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone

from database import observation_sync_state as state
from database.schema import get_connection

import utils.cloud_sync_impl.reconciliation.compare as compare
import utils.cloud_sync_impl.sync_writer as sync_writer
from utils.cloud_sync_impl import observation_save as wire
from utils.cloud_sync_impl.errors import CloudSyncError

MARKER_VERSION = 1

IDENTITY_UNIT_COLUMNS = (
    'genus', 'species', 'common_name', 'selected_sporely_taxon_id',
    'taxon_identity_state', 'taxon_identity_source_system', 'taxon_identity_namespace',
    'taxon_identity_external_id', 'taxon_identity_raw_external_id',
)
ASSESSMENT_COLUMNS = ('red_list_category', 'red_list_categories_json')
#: What phase 2 writes, compared together (D0 §10 point 3).
PHASE_TWO_COLUMNS = (*IDENTITY_UNIT_COLUMNS, *ASSESSMENT_COLUMNS, 'species_guess')
#: Payload keys the comparison skips: the owner (the lookup's filter) and the
#: key itself (the lookup's other filter).
_COMPARE_SKIPPED = frozenset({'user_id', 'sync_key'})

#: ``sync_error_code`` of a row blocked by an uncertain create.
CREATE_UNCERTAIN_CODE = 'create_uncertain'

# Found-row decisions (D0 §10 point 3).
ADOPT = 'adopt'                     # one phase: the row is the INSERT
ADOPT_PHASE_TWO = 'adopt_phase_two'  # version 1, as phase 1 left it: phase 2 runs
SETTLE_PHASE_TWO = 'settle_phase_two'  # holds phase 2's values: settle its id first
CREATE_REVIEW = 'review'


class CreateTransportError(CloudSyncError):
    """The INSERT got no definite answer: it may or may not have run."""


class CreateUncertainError(CloudSyncError):
    """The INSERT's outcome is unknown and the lookup found no row: the
    observation is never re-INSERTed automatically (D0 §10 point 3)."""


# PostgreSQL's SQLSTATE classes (Appendix A): a code outside them is not a
# database answer (a gateway's ``HTTP2`` or ``ERROR`` proves nothing).
_SQLSTATE_CLASSES = frozenset({
    '03', '08', '09', '0A', '0B', '0F', '0L', '0P', '0Z', '20', '21', '22', '23',
    '24', '25', '26', '27', '28', '2B', '2D', '2F', '34', '38', '39', '3B', '3D', '3F', '40', '42',
    '44', '53', '54', '55', '57', '58', '72', 'F0', 'HV', 'P0', 'XX',
})


def _unknown_completion(code: str) -> bool:
    """SQLSTATEs that do not prove the statement rolled back (as the web's
    ``isUnknownCompletionCode``): connection exceptions, an unknown statement
    completion and an operator or crash shutdown."""
    text = str(code or '')
    return (len(text) == 5 and text.startswith('08')) or text == '40003' or text in {'57P01', '57P02', '57P03'}


def post_observation_once(client, payload: dict) -> list[dict]:
    """Send one observation INSERT and never repeat it (D0 §10 point 2).

    Returns the representation. Raises :class:`CreateTransportError` when no
    definite answer arrived (no response, a gateway failure without a
    SQLSTATE, an unreadable 2xx, an unknown-completion SQLSTATE), and the
    typed write rejection for a definite refusal. The only resend is after
    a 401, which PostgREST answers before the statement runs.
    """
    client._check_upload_refusal()
    url = f'{client._REST_BASE_URL}/rest/v1/observations'
    body = dict(payload)
    ticket = sync_writer.legacy_ticket(
        'observation.create', account=client.user_id, method='POST', url=url, json_body=body)
    try:
        # One request; no redirect followed (it could repeat or drop the
        # INSERT); the only resend is after a 401 (sync_writer).
        response = sync_writer.send_once(
            client._s.request, ticket, 'POST', url, account=client.user_id, json_body=body,
            headers={'Prefer': 'return=representation'}, timeout=client._REST_TIMEOUT,
            refresh=client._refresh_session_if_possible,
        )
    except sync_writer.WriteNoAnswerError as exc:
        raise CreateTransportError(f'observation INSERT: no answer ({exc.__cause__ or exc})') from exc
    except sync_writer.WriteTicketError as exc:
        if 'redirect' in str(exc):
            raise CreateTransportError(f'observation INSERT: {exc}') from exc
        raise
    status = int(getattr(response, 'status_code', 0) or 0)
    if getattr(response, 'ok', False):
        try:
            rows = response.json()
        except Exception as exc:
            raise CreateTransportError('observation INSERT: unreadable answer') from exc
        if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict) \
                or rows[0].get('id') is None \
                or ('sync_key' in rows[0] and str(rows[0].get('sync_key')) != str(payload.get('sync_key'))):
            raise CreateTransportError('observation INSERT: answer without its row')
        return rows
    try:
        body = response.json()
    except Exception:
        body = None
    code = str(body.get('code') or '') if isinstance(body, dict) else ''
    # A SQLSTATE (five characters, with digits: ``23505``, ``P0001``,
    # ``XX000``) proves the statement ran and was refused; a gateway's word
    # (``ERROR``) proves nothing.
    sqlstate = re.fullmatch(r'[0-9A-Z]{5}', code) is not None and code[:2] in _SQLSTATE_CLASSES
    if _unknown_completion(code) or code.startswith('PGRST0') or (status >= 499 and not sqlstate):
        raise CreateTransportError(f'observation INSERT: HTTP {status} without a definite answer ({code or "-"})')
    if status == 429:
        # A gateway limit answers before the statement runs: nothing written.
        from utils.cloud_sync_impl.errors import (
            CloudTemporarilyUnavailableError,
            _CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE,
        )

        raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE)
    client._raise_write_rejection('POST observations', response)
    raise CloudSyncError(f'observation INSERT: unexpected answer HTTP {status}')  # pragma: no cover


# ── Freezing ─────────────────────────────────────────────────────────────

def freeze_create_marker(local: dict, payload: dict, *, sync_key: str, edit_seq: int,
                         link_generation: int) -> dict:
    """The marker for one create: the exact INSERT payload and, when the
    identity needs its own operation, the phase-2 request with its id.

    ``local`` is the (guarded) local row the payload was built from; it is
    the phase-2 request's source and the captured projection a later local
    edit is compared with. Nothing here reads the current row again.
    """
    from utils.cloud_sync_impl.observation_save_push import (
        BUNDLE_ASSESSMENT,
        BUNDLE_IDENTITY,
        DECISION_SEND,
        _projection,
        build_save_request,
        needs_identity_phase,
    )

    phase_two = None
    if needs_identity_phase(local):
        # What the INSERT leaves: the payload, with no identity (version 1).
        phase_one_row = dict(payload)
        for column in PHASE_TWO_COLUMNS:
            phase_one_row[column] = None
        phase_one_row.update(id=0, row_version=1)
        defaults: set[str] = set()
        units = {BUNDLE_IDENTITY, BUNDLE_ASSESSMENT}
        request, carried = build_save_request(local, phase_one_row, units, defaults=defaults)
        decisions = {unit: DECISION_SEND for unit in units}
        phase_two = {
            'mutation_id': request.mutation_id,
            'changes': dict(request.changes or {}),
            'identity': request.identity,
            'location': request.location,
            'carried': sorted(carried),
            'defaults': sorted(defaults),
            'decisions': decisions,
            'captured': {unit: _projection(local, unit) for unit in set(decisions) | defaults},
        }
    return {
        'version': MARKER_VERSION,
        'frozen_at': datetime.now(timezone.utc).isoformat(),
        'sync_key': str(sync_key),
        'edit_seq': int(edit_seq),
        'link_generation': int(link_generation),
        'phase1': wire_json(payload),
        'phase2': phase_two,
    }


def wire_json(value):
    import json

    return json.loads(json.dumps(value, default=str))


def _conn_call(function, *args, **kwargs):
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        result = function(conn.cursor(), *args, **kwargs)
        conn.commit()
        return result
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def persist_create_marker(observation_id: int, marker: dict, *, replace: bool = False) -> bool:
    """Persist the marker before the INSERT is sent; ``False`` (nothing
    stored, nothing may be sent) when the row was linked, unlinked or re-keyed
    since the push read it, or (unless ``replace``) another sync already
    holds a marker for it: only one sender may freeze a create."""
    replace_frozen_at = marker.get('frozen_at') if replace else None
    return bool(_conn_call(
        state.store_create_marker, int(observation_id),
        sync_key=marker['sync_key'], link_generation=int(marker['link_generation']), marker=marker,
        replace_frozen_at=replace_frozen_at,
    ))


def load_create_marker(observation_id: int) -> dict | None:
    return _conn_call(state.load_create_marker, int(observation_id))


def delete_own_create_marker(observation_id: int, frozen_at: str | None) -> None:
    """End the marker this request froze, never a newer one (a late answer
    of an earlier INSERT must not end a later create's marker)."""
    def _delete(cursor, observation_id):
        record = state.load_create_marker(cursor, observation_id)
        if record is not None and ((record.get('marker') or {}).get('frozen_at') == frozen_at):
            state.delete_create_marker(cursor, observation_id)
    _conn_call(_delete, int(observation_id))


def mark_create_keyed_copy(observation_id: int) -> None:
    """A 23505 answered the marker's INSERT: it did not run, and the keyed
    copy is judged against the local row by every later sync."""
    _conn_call(state.set_create_marker_state, int(observation_id), state.CREATE_KEYED_COPY)


def delete_stale_create_marker(observation_id: int) -> bool:
    return bool(_conn_call(state.delete_stale_create_marker, int(observation_id)))


def delete_create_marker(observation_id: int) -> None:
    _conn_call(state.delete_create_marker, int(observation_id))


def mark_create_uncertain(observation_id: int) -> None:
    _conn_call(state.set_create_marker_state, int(observation_id), state.CREATE_UNCERTAIN)


def clear_create_uncertain(observation_id: int) -> None:
    """The row an uncertain create looked for was found: the marker is
    outstanding again and the block it raised ends (the judgement follows)."""
    _conn_call(_clear_uncertain, int(observation_id))


def _clear_uncertain(cursor, observation_id: int) -> None:
    state.set_create_marker_state(cursor, observation_id, state.CREATE_SENDING)
    _unblock_uncertain(cursor, observation_id)


def _unblock_uncertain(cursor, observation_id: int) -> None:
    columns = state._columns(cursor, 'observations')
    if 'sync_error_code' not in columns:
        return
    clears = ''.join(f', {name} = NULL' for name in state._ERROR_COLUMNS if name in columns)
    cursor.execute(
        f"UPDATE observations SET sync_status = CASE WHEN sync_status = 'blocked' THEN 'dirty' "
        f"ELSE sync_status END{clears} WHERE id = ? AND sync_error_code = ?",
        (int(observation_id), CREATE_UNCERTAIN_CODE),
    )


def create_uncertain_observation_ids() -> list[int]:
    return list(_conn_call(state.create_uncertain_observation_ids))


def recreate_uncertain_creates(observation_ids) -> list[int]:
    """The user's choice for an uncertain create: send a new INSERT.

    Ends the marker of each named row that is still uncertain and unlinked,
    and clears its block; the next sync freezes a new marker and creates
    the row once. The ``sync_key`` is kept, so an earlier INSERT that lands
    after all is caught by the unique key (``23505``) and adopted, never
    duplicated. Returns the ids changed.
    """
    changed: list[int] = []

    def _recreate(cursor, observation_id: int) -> bool:
        current = state.load_create_marker(cursor, observation_id)
        if current is None or current['state'] not in {state.CREATE_UNCERTAIN, state.CREATE_KEYED_COPY}:
            return False
        if current['state'] == state.CREATE_KEYED_COPY and observation_id not in set(
                state.create_uncertain_observation_ids(cursor)):
            return False        # the keyed copy is still there: an adoption review
        cursor.execute('SELECT cloud_id FROM observations WHERE id = ?', (int(observation_id),))
        row = cursor.fetchone()
        if row is None or str(row[0] or '').strip():
            return False
        state.delete_create_marker(cursor, observation_id)
        _unblock_uncertain(cursor, observation_id)
        return True

    for value in observation_ids or ():
        try:
            observation_id = int(value)
        except (TypeError, ValueError):
            continue
        if _conn_call(_recreate, observation_id):
            changed.append(observation_id)
    return changed


def marker_is_current(record: dict | None, *, sync_key: str, link_generation: int) -> bool:
    """Whether a stored marker belongs to this row's key and binding."""
    return bool(
        record is not None
        and record.get('sync_key') == str(sync_key)
        and int(record.get('link_generation') or 0) == int(link_generation)
    )


# ── Comparing a found row with the marker (D0 §10 point 3) ───────────────

def _normalized(column: str, value):
    from utils.cloud_sync_impl.push_payloads import _normalize_observation_field_value

    if column == 'selected_sporely_taxon_id':
        try:
            return int(value) if value is not None and str(value).strip() != '' else None
        except (TypeError, ValueError):
            return str(value)
    if column == 'visibility':
        return str(value) if value is not None else None
    normalized = _normalize_observation_field_value(column, value)
    if isinstance(normalized, str) and not normalized.strip() and column in PHASE_TWO_COLUMNS:
        return None
    return normalized


def differing_columns(expected: dict, row: dict) -> list[str]:
    """Columns of ``expected`` the row does not hold (a column the row does
    not carry is never proven equal)."""
    return [
        column for column, value in expected.items()
        if column not in _COMPARE_SKIPPED and (column not in row or not compare.same_observation(
            column, _normalized(column, value), _normalized(column, row.get(column))))
    ]


def phase_one_image(marker: dict) -> dict:
    """The three phase-2 units as the INSERT left them (an omitted column is NULL)."""
    phase1 = marker.get('phase1') or {}
    return {column: phase1.get(column) for column in PHASE_TWO_COLUMNS}


def _derived_guess(genus, species) -> str | None:
    g = str(genus or '').strip()
    s = str(species or '').strip()
    return f'{g} {s}' if g and s else None


def phase_two_images(phase2: dict) -> list[dict]:
    """Every way phase 2 can leave the three units: as sent, or under the
    release fallback of D0 §4.2 case 2 (an external, unresolved identity)."""
    from utils.cloud_sync_impl.observation_save_push import _requested_identity_columns

    identity = dict(phase2.get('identity') or {})
    variants = [_requested_identity_columns(identity)]
    if identity.get('action') == 'set_sporely' and identity.get('fallback') == 'external_unresolved':
        fallback = dict(variants[0])
        fallback.update(selected_sporely_taxon_id=None, taxon_identity_state='external_unresolved')
        variants.append(fallback)
    changes = phase2.get('changes') or {}
    images = []
    for unit in variants:
        image = dict(unit)
        for column in ASSESSMENT_COLUMNS:
            image[column] = changes.get(column)
        image['species_guess'] = _derived_guess(unit.get('genus'), unit.get('species'))
        images.append(image)
    return images


def phase_two_units_state(marker: dict, row: dict) -> str:
    """``'phase1'``, ``'phase2'`` or ``'other'``: where the row stands for
    the identity unit, the assessment unit and ``species_guess``, together."""
    phase2 = marker.get('phase2')
    if not phase2:
        return 'other'
    if any(not differing_columns(image, row) for image in phase_two_images(phase2)):
        return 'phase2'
    if not differing_columns(phase_one_image(marker), row):
        return 'phase1'
    return 'other'


def classify_found_row(marker: dict | None, row: dict) -> tuple[str, list[str]]:
    """What a row found by ``sync_key`` means for this marker:
    ``(decision, differing fields)``. Never reads the current local row."""
    if not isinstance(marker, dict) or marker.get('version') != MARKER_VERSION \
            or not isinstance(marker.get('phase1'), dict) or not row \
            or str(marker['phase1'].get('sync_key') or '') != str(marker.get('sync_key') or '') \
            or not marker['phase1'].get('sync_key') or 'visibility' not in marker['phase1'] \
            or not (marker.get('phase2') is None or (
                isinstance(marker.get('phase2'), dict) and marker['phase2'].get('mutation_id')
                and isinstance(marker['phase2'].get('identity'), dict))):
        # An incomplete or unknown marker proves nothing: never adopted.
        return CREATE_REVIEW, ['marker']
    phase1 = marker['phase1']
    if not marker.get('phase2'):
        # Every column of the INSERT, the name, the assessment and the guess
        # included, and no identity it did not send.
        fields = differing_columns(phase1, row)
        if differing_columns(phase_one_image(marker), row):
            fields.append('taxon_identity')
        return (CREATE_REVIEW, fields) if fields else (ADOPT, [])
    rest = {column: value for column, value in phase1.items() if column not in PHASE_TWO_COLUMNS}
    fields = differing_columns(rest, row)
    if fields:
        return CREATE_REVIEW, fields
    units = phase_two_units_state(marker, row)
    version = row.get('row_version')
    if units == 'phase1' and version is not None and int(version) == 1:
        return ADOPT_PHASE_TWO, []
    if units == 'phase2':
        return SETTLE_PHASE_TWO, []
    # Includes the empty units above version 1 (changed and changed back).
    return CREATE_REVIEW, ['taxon_identity']


# ── Phase 2 as the row's attempt ─────────────────────────────────────────

def phase_two_attempt(marker: dict, cloud_id, row: dict, *, settle_first: bool) -> dict | None:
    """The marker's phase 2 as the row's ``save_observation`` attempt
    (``observation_sync_baselines.attempt``), handed over with the link.

    ``settle_first``: the row already holds phase 2's values, so the frozen
    id is settled before anything is recorded (D0 §10 point 3); otherwise it
    is delivered against version 1 (point 4). A never-delivered phase 2
    whose units the user changed since the freeze is dropped, never sent.
    """
    from utils.cloud_sync_impl.observation_save_push import STATE_RECOVERY, STATE_WAITING

    phase2 = marker.get('phase2') if isinstance(marker, dict) else None
    if not phase2:
        return None
    request = wire.SaveRequest(
        cloud_id=wire.wire_id(cloud_id),
        expected_row_version=1,
        mutation_id=str(phase2['mutation_id']),
        changes=dict(phase2.get('changes') or {}),
        identity=phase2.get('identity'),
        location=phase2.get('location'),
    )
    return {
        'create_phase_two': True,
        'settle_first': bool(settle_first),
        'defaults': list(phase2.get('defaults') or ()),
        'mutation_id': request.mutation_id,
        'created_at': datetime.now(timezone.utc).isoformat(),
        'state': STATE_RECOVERY if settle_first else STATE_WAITING,
        'deliveries': 0,
        'not_before': None,
        'request': request.to_record(),
        'edit_seq': int(marker.get('edit_seq') or 0),
        'link_generation': int(marker.get('link_generation') or 0),
        'baseline_revision': None,  # set in the transaction that installs the link
        'remote': dict(row or {}),
        'sent_units': list(phase2.get('carried') or ()),
        'decisions': dict(phase2.get('decisions') or {}),
        'captured': dict(phase2.get('captured') or {}),
    }
