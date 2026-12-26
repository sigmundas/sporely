"""The one write boundary to the Sporely cloud (redesign §2 V1, stage S2).

Every mutating request the desktop sends to the Sporely cloud (PostgREST
POST, PATCH and DELETE, every write RPC including ``save_observation`` and
``settle_save_attempt``, storage and Worker uploads and deletes) goes
through :func:`send_once` with a :class:`WriteTicket`. Tickets are minted
only here, each within its path's rule (methods and resource). A ticket
binds the account, the method, the target (origin, path and the query that
carries the row filter and any precondition), the payload digest (for an
upload, the digest of the staged bytes, and the object key); it is
delivered once. :func:`send_once` refuses a request that differs from its
ticket in any of them, and a ticket it did not issue or already delivered.

``send_once`` sends one request: no transport retry, no redirect followed.
The only automatic resend is after a 401, which PostgREST answers before
the statement runs (contract: definite non-execution), once, after a token
refresh. A request that gets no answer raises :class:`WriteNoAnswerError`:
the write may or may not have run, and the caller decides (the next sync
reads again); nothing below the caller repeats it.

Stage S2 mints only *legacy* tickets: :data:`LEGACY_PATHS` is the measured
inventory of the current write paths (design §1.1 and what the S2 inventory
found), and each caller names its entry. Later stages replace entries with
tickets minted from operation records and delete them from the list.
"""

from __future__ import annotations

import hashlib
import json
import re
import weakref
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import requests

from database import observation_sync_state as state
from database.schema import get_connection
from utils.cloud_sync_impl.errors import CloudSyncError, CloudTemporarilyUnavailableError
from utils.cloud_sync_impl.sync_summary import _cloud_sync_current_summary, _increment_sync_summary

#: The reviewed inventory of write paths that hold a legacy ticket. Keys are
#: the names callers pass; values say what the path writes and which §1.1
#: entry it belongs to. A path not listed here cannot write.
LEGACY_PATHS: dict[str, str] = {
    # Observation rows.
    'observation.create': 'W4: the frozen observation INSERT (D0 §10)',
    'observation.save': 'W2/W3/W8/W19: save_observation (D3 wire)',
    'observation.settle': 'W5: settle_save_attempt (D3 wire)',
    'observation.cover_keys': 'W20: observations.image_key/thumb_key of its first photo (conditional on the keys read)',
    'observation.delete': 'W21: account-bound delete of a cloud observation and its photos',
    'observation.reference_use': 'W21: sync_observation_reference_use RPC',
    # Photo rows.
    'photo.storage_keys': 'W17: set a photo row storage_path / original_storage_path',
    'photo.release': 'release_observation_image_bytes RPC: a photo\'s picture leaves the cloud, its row stays',
    'photo.key_reservation': 'byte pipeline: reserve or release an anchor promotion key',
    # Derived rows and media.
    'mosaic.row': 'W13: spore_measurement_mosaics and tiles rows',
    'summary.row': 'W15: observation_spore_summaries rows (spore_summary_sync)',
    'media.upload': 'byte pipeline: Worker upload of photo bytes (display and thumbnail)',
    'media.upload_original': 'byte pipeline: Worker upload of an original',
    'media.mosaic_upload': 'W13: Worker upload of a mosaic atlas',
    'media.delete': 'Worker delete of objects this desktop owns (rollback, replacement, deletion)',
    # Account-level tables with their own contracts.
    'account.profile': 'profiles row (update_profile)',
    'account.profile_avatar': 'avatars storage object',
    'account.calibration': 'calibrations rows',
    'account.calibration_image': 'calibration reference image upload',
    'account.reference_library': 'reference library write RPCs (sync_reference_*, sharing, curation)',
    'account.reference_capabilities': 'record_reference_client_capabilities RPC',
    'account.client_activity': 'record_client_activity RPC (daily client activity)',
    # One-off operator tools outside the app (tools/).
    'tool.migrate_images_to_r2': 'tools/migrate_images_to_r2.py: photo storage_path PATCH',
    'tool.repair_supabase_storage_media':
        'tools/repair_supabase_storage_media.py (stored-credential mode): stale photo row PATCH',
}

#: What each inventoried path may write: its methods, and the resource its
#: target names (``rest/v1/<table>``, ``rest/v1/rpc/<name>``, a Worker
#: object ``upload/<key>``, the avatar object). A ticket outside its path's
#: rule is refused when it is minted.
_PATH_RULES: dict[str, tuple[frozenset, str]] = {
    'observation.create': (frozenset({'POST'}), r'rest/v1/observations'),
    'observation.save': (frozenset({'POST'}), r'rest/v1/rpc/save_observation'),
    'observation.settle': (frozenset({'POST'}), r'rest/v1/rpc/settle_save_attempt'),
    'observation.cover_keys': (frozenset({'PATCH'}), r'rest/v1/observations'),
    'observation.delete': (frozenset({'DELETE'}), r'rest/v1/(observations|observation_images)'),
    'observation.reference_use': (frozenset({'POST'}), r'rest/v1/rpc/sync_observation_reference_use'),
    'photo.storage_keys': (frozenset({'PATCH'}), r'rest/v1/observation_images'),
    'photo.release': (frozenset({'POST'}), r'rest/v1/rpc/release_observation_image_bytes'),
    'photo.key_reservation': (frozenset({'PATCH'}), r'rest/v1/observation_images'),
    'mosaic.row': (frozenset({'POST', 'PATCH', 'DELETE'}),
                   r'rest/v1/(spore_measurement_mosaics|spore_measurement_mosaic_tiles)'),
    'summary.row': (frozenset({'POST', 'PATCH', 'DELETE'}), r'rest/v1/observation_spore_summaries'),
    'media.upload': (frozenset({'PUT'}), r'upload/.+'),
    'media.upload_original': (frozenset({'PUT'}), r'upload/.+'),
    'media.mosaic_upload': (frozenset({'PUT'}), r'upload/.+'),
    'media.delete': (frozenset({'DELETE'}), r'upload/.+'),
    'account.profile': (frozenset({'PATCH'}), r'rest/v1/profiles'),
    'account.profile_avatar': (frozenset({'POST', 'PUT'}), r'storage/v1/object/avatars/.+'),
    'account.calibration': (frozenset({'POST', 'PATCH'}), r'rest/v1/calibrations'),
    'account.calibration_image': (frozenset({'PUT'}), r'upload/.+'),
    'account.reference_library': (frozenset({'POST'}), r'rest/v1/rpc/[a-z_0-9]+'),
    'account.reference_capabilities': (frozenset({'POST'}),
                                       r'rest/v1/rpc/record_reference_client_capabilities'),
    'account.client_activity': (frozenset({'POST'}), r'rest/v1/rpc/record_client_activity'),
    'tool.migrate_images_to_r2': (frozenset({'PATCH'}), r'rest/v1/observation_images'),
    'tool.repair_supabase_storage_media': (frozenset({'PATCH'}), r'rest/v1/observation_images'),
}

#: Paths whose accepted request is not by itself a change of the user's data
#: in the cloud. ``save_observation`` and the picture release answer 200 also
#: when nothing changed, so they are counted from the answer
#: (``observation_save_push.handle_answer``, ``photo_release``); a key
#: reservation is undone or followed by the upload it serves; objects are
#: deleted after the row that named them changed, or as cleanup; the account's
#: tables report their own counts or are bookkeeping.
_UNCOUNTED_PATHS = frozenset({
    'observation.save', 'observation.settle', 'photo.release', 'photo.key_reservation', 'media.delete',
})


def _count_change(ticket: 'WriteTicket', response, status: int) -> None:
    """Count an accepted write in the sync's summary, so that the result
    can say whether the cloud changed. A row filter that matched nothing (an
    empty representation) changed nothing."""
    if not 200 <= status < 300 or ticket.path in _UNCOUNTED_PATHS or ticket.path.startswith('account.'):
        return
    if str(getattr(response, 'text', '') or '').strip() == '[]':
        return
    _increment_sync_summary(_cloud_sync_current_summary(), 'cloud_writes')


# Tickets minted and not yet delivered, by identity (a copy of a ticket is
# not issued). A delivery consumes its ticket: it cannot be sent twice.
_ISSUED: 'weakref.WeakSet[WriteTicket]' = weakref.WeakSet()


class WriteTicketError(CloudSyncError):
    """A write without a valid ticket, or a request that differs from it.
    Raised before anything is sent."""


class WriteNoAnswerError(CloudTemporarilyUnavailableError):
    """The request was sent and no answer arrived: it may or may not have
    run. Never resent here."""


@dataclass(frozen=True, eq=False)
class WriteTicket:
    path: str
    account: str
    method: str
    target: str
    digest: str
    object_key: str | None = None
    delivery: int = 1


def _target(url: str) -> str:
    """The whole request target: origin, path and query (the filter)."""
    parts = urlsplit(str(url))
    return f'{parts.scheme}://{parts.netloc}{parts.path}' + (f'?{parts.query}' if parts.query else '')


def _resource(url: str) -> str:
    """``rest/v1/<table or rpc/name>``, ``storage/v1/object/...`` or ``upload/<key>``."""
    path = urlsplit(str(url)).path
    for marker in ('/rest/v1/', '/storage/v1/', '/upload/'):
        if marker in path:
            return path[path.index(marker) + 1:]
    return path.lstrip('/')


def payload_digest(*, json_body=None, data: bytes | None = None) -> str:
    """sha256 of the bytes a request carries: raw ``data``, or the canonical
    JSON of ``json_body`` (sorted keys); the empty body has its own digest."""
    if data is not None:
        return hashlib.sha256(bytes(data)).hexdigest()
    if json_body is None:
        return hashlib.sha256(b'').hexdigest()
    text = json.dumps(json_body, sort_keys=True, separators=(',', ':'), ensure_ascii=False, default=str)
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


def file_digest(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open('rb') as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b''):
            digest.update(chunk)
    return digest.hexdigest()


def _body_digest(json_body, data, data_digest) -> str:
    # Bytes in hand are hashed here; a caller's digest stands only for a
    # stream that cannot be read twice.
    if data is not None and isinstance(data, (bytes, bytearray)):
        return payload_digest(data=data)
    if data is not None or (json_body is None and data_digest is not None):
        # A stream (or, at mint time, the digest of the stream to be sent).
        if data_digest is None:
            raise WriteTicketError('a streamed body needs its digest')
        return data_digest
    return payload_digest(json_body=json_body)


def legacy_ticket(path: str, *, account: str, method: str, url: str, json_body=None,
                  data: bytes | None = None, data_digest: str | None = None,
                  object_key: str | None = None) -> WriteTicket:
    """The ticket of one request of an inventoried write path (S2)."""
    if path not in LEGACY_PATHS:
        raise WriteTicketError(f'write path {path!r} is not in the reviewed inventory')
    account = str(account or '').strip()
    if not account:
        raise WriteTicketError(f'write path {path!r}: no signed-in account')
    methods, resource = _PATH_RULES[path]
    verb = str(method).upper()
    if verb not in methods or not re.fullmatch(resource, _resource(url)):
        raise WriteTicketError(f'write path {path!r} does not cover {verb} {_resource(url)}')
    if json_body is not None and data is not None:
        raise WriteTicketError(f'write path {path!r}: one body, never both json and data')
    ticket = WriteTicket(path=path, account=account, method=verb, target=_target(url),
                         digest=_body_digest(json_body, data, data_digest), object_key=object_key)
    _ISSUED.add(ticket)
    return ticket


def _verify(ticket, *, account, method, url, json_body, data, data_digest, object_key) -> None:
    if not isinstance(ticket, WriteTicket) or ticket not in _ISSUED:
        raise WriteTicketError(f'{method} {_target(url)}: no write ticket (or one already delivered)')
    if json_body is not None and data is not None:
        raise WriteTicketError(f'{method} {_target(url)}: one body, never both json and data')
    problems = []
    if ticket.account != str(account or '').strip():
        problems.append('account')
    if ticket.method != str(method).upper():
        problems.append('method')
    if ticket.target != _target(url):
        problems.append('target')
    if ticket.digest != _body_digest(json_body, data, data_digest):
        problems.append('payload')
    if ticket.object_key != object_key:
        problems.append('object key')
    if problems:
        raise WriteTicketError(
            f'{method} {_target(url)}: the request differs from its ticket ({", ".join(problems)})')


def send_once(request, ticket: WriteTicket, method: str, url: str, *, account,
              json_body=None, data=None, data_digest: str | None = None, object_key: str | None = None,
              headers: dict | None = None, timeout=None, refresh=None):
    """Send one mutating request under ``ticket``; the ticket is consumed.

    ``request`` is ``session.request``. ``data`` may be bytes or an open
    stream; a stream needs ``data_digest`` (the digest of what it sends).
    ``account`` is the signed-in account, or a callable returning it: it is
    checked against the ticket before every delivery, so a refresh that
    changed the account never resends. ``refresh`` (optional) refreshes the
    session after a 401 and returns whether it did; the request is then sent
    once more (a 401 is answered before anything runs). Returns the
    response; a redirect is refused, a request without an answer raises
    :class:`WriteNoAnswerError`.
    """
    current = account if callable(account) else (lambda: account)
    stream = data is not None and not isinstance(data, (bytes, bytearray))
    _verify(ticket, account=current(), method=method, url=url, json_body=json_body,
            data=data, data_digest=data_digest, object_key=object_key)
    _ISSUED.discard(ticket)
    kwargs = {'headers': headers, 'timeout': timeout, 'allow_redirects': False}
    if json_body is not None:
        kwargs['json'] = json_body
    if data is not None:
        kwargs['data'] = data
    refreshed = False
    while True:
        try:
            response = request(str(method).upper(), url, **kwargs)
        except requests.RequestException as exc:
            raise WriteNoAnswerError(
                f'{method} {_target(url)}: no answer ({type(exc).__name__}: {exc})') from exc
        status = int(getattr(response, 'status_code', 0) or 0)
        if status == 401 and refresh is not None and not refreshed and not stream:
            refreshed = True
            if refresh():
                if str(current() or '').strip() != ticket.account:
                    raise WriteTicketError(
                        f'{method} {_target(url)}: the refreshed session is another account; not resent')
                continue
        if 300 <= status < 400:
            raise WriteTicketError(f'{method} {_target(url)}: HTTP {status} redirect; not followed')
        _count_change(ticket, response, status)
        return response


# ── Child operations (redesign §2, stage S4) ─────────────────────────────────
#
# A write of one child row (a photo or a measurement) is authorized here, in
# one SQLite IMMEDIATE transaction that checks the binding, the review lock
# of the row's unit (V3) and the privacy hold (V8), refuses while the row has
# an outstanding operation, and persists the operation record (expected
# version, sent fields, the cloud row as read, authority) before anything is
# sent. Its ticket is minted from that record and names its precondition; the
# commit that acknowledges or abandons it (``sync_commit``) consumes it.


#: (kind, op) -> (method, cloud table) of the request an operation sends.
_CHILD_OP_RULES = {
    ('photo', 'create'): ('POST', 'observation_images'),
    ('measurement', 'create'): ('POST', 'spore_measurements'),
    ('photo', 'patch'): ('PATCH', 'observation_images'),
    ('photo', 'attach_bytes'): ('PATCH', 'observation_images'),
    ('photo', 'tombstone'): ('PATCH', 'observation_images'),
    ('measurement', 'patch'): ('PATCH', 'spore_measurements'),
    ('measurement', 'delete'): ('DELETE', 'spore_measurements'),
}


class ChildOpHeld(CloudSyncError):
    """The child write may not start: a review locks its row, a privacy
    narrowing is not acknowledged yet, or the binding moved. Nothing was
    recorded or sent."""

    def __init__(self, message: str, *, reason: str, units=()):
        super().__init__(message)
        self.reason = reason
        self.units = tuple(units)


class ChildOpOutstanding(ChildOpHeld):
    """The row already has an outstanding operation: it is settled first."""


@dataclass(frozen=True)
class ChildOp:
    op_id: int
    observation_id: int
    kind: str
    unit_key: str
    op: str
    authority: str
    link_generation: int
    expected_row_version: int | None
    sent: dict
    before: dict
    delivery: int = 1
    sync_key: str | None = None
    precondition: str = ''
    local_id: int | None = None
    account: str = ''

    @classmethod
    def from_record(cls, record: dict) -> 'ChildOp':
        sent = dict(record.get('sent') or {})
        return cls(
            op_id=int(record['op_id']), observation_id=int(record['observation_id']),
            kind=str(record['kind']), unit_key=str(record['unit_key']), op=str(record['op']),
            authority=str(record['authority']), link_generation=int(record['link_generation'] or 0),
            expected_row_version=(None if record.get('expected_row_version') is None
                                  else int(record['expected_row_version'])),
            sent=sent.get('fields') if isinstance(sent.get('fields'), dict) else sent,
            before=dict(record.get('before') or {}), delivery=int(record.get('delivery') or 0),
            sync_key=record.get('sync_key'), precondition=str(sent.get('precondition') or ''),
            local_id=(int(sent['local_id']) if sent.get('local_id') not in (None, '') else None),
            account=str(record.get('account') or ''),
        )


def child_op_ticket(op: ChildOp, *, account: str, method: str, url: str, json_body=None) -> WriteTicket:
    """The ticket of one delivery of a persisted child operation: the record
    must still be outstanding at this delivery, the request must be its
    method on its table, name its row and carry its precondition, and the
    body must be exactly the sent fields."""
    rule = _CHILD_OP_RULES.get((op.kind, op.op))
    if rule is None:
        raise WriteTicketError(f'no child operation {op.kind}.{op.op}')
    verb = str(method).upper()
    if verb != rule[0] or _resource(url) != f'rest/v1/{rule[1]}':
        raise WriteTicketError(f'child operation {op.op_id} ({op.kind}.{op.op}) does not cover '
                               f'{verb} {_resource(url)}')
    query = urlsplit(str(url)).query
    if op.op == 'create':
        return _create_ticket(op, account=account, verb=verb, url=url, query=query, json_body=json_body)
    row_id = op.unit_key.split(':', 1)[1] if ':' in op.unit_key else ''
    if not row_id or row_id.startswith('local:') or f'id=eq.{row_id}' not in query.split('&'):
        raise WriteTicketError(f'child operation {op.op_id}: the request does not name row {op.unit_key}')
    if op.precondition and op.precondition not in query.split('&'):
        raise WriteTicketError(f'child operation {op.op_id}: the request lacks its precondition')
    if json_body != (None if op.op == 'delete' else op.sent):
        raise WriteTicketError(f'child operation {op.op_id}: the body differs from the recorded fields')
    conn = get_connection()
    try:
        record = state.load_child_op(conn.cursor(), op.kind, op.unit_key)
        conn.commit()
    finally:
        conn.close()
    if record is None or int(record['op_id']) != int(op.op_id) or record['state'] != 'sending' \
            or int(record['delivery'] or 0) != int(op.delivery):
        raise WriteTicketError(f'child operation {op.op_id}: not outstanding at delivery {op.delivery}')
    persisted = ChildOp.from_record(record)
    if persisted.account != str(account or '').strip():
        raise WriteTicketError(f'child operation {op.op_id}: recorded for another account')
    if op.sent != persisted.sent or persisted.precondition != op.precondition \
            or (persisted.precondition and persisted.precondition not in query.split('&')):
        raise WriteTicketError(f'child operation {op.op_id}: the request differs from the persisted authorization')
    account = str(account or '').strip()
    if not account:
        raise WriteTicketError(f'child operation {op.op_id}: no signed-in account')
    if f'user_id=eq.{account}' not in query.split('&'):
        raise WriteTicketError(f'child operation {op.op_id}: the request does not filter by its account')
    if not persisted.precondition:
        raise WriteTicketError(f'child operation {op.op_id}: a child write needs its precondition')
    ticket = WriteTicket(path=f'child.{op.kind}.{op.op}', account=account, method=verb, target=_target(url),
                         digest=_body_digest(json_body, None, None), delivery=int(op.delivery))
    _stamp_dispatch(op)
    _ISSUED.add(ticket)
    return ticket


def _create_ticket(op: ChildOp, *, account: str, verb: str, url: str, query: str, json_body) -> WriteTicket:
    """The ticket of a child create: one INSERT of exactly the recorded
    body, which names the row's ``sync_key`` and the signed-in account, while
    the record is outstanding and ``sending`` at this delivery."""
    account = str(account or '').strip()
    if not account:
        raise WriteTicketError(f'child operation {op.op_id}: no signed-in account')
    if query:
        raise WriteTicketError(f'child operation {op.op_id}: a create carries no filter')
    body = json_body if isinstance(json_body, dict) else {}
    if not op.sync_key or body.get('sync_key') != op.sync_key:
        raise WriteTicketError(f'child operation {op.op_id}: the create does not carry its sync key')
    if str(body.get('user_id') or '').strip() != account:
        raise WriteTicketError(f'child operation {op.op_id}: the create is not for its account')
    conn = get_connection()
    try:
        record = state.load_child_op(conn.cursor(), op.kind, op.unit_key)
        conn.commit()
    finally:
        conn.close()
    if record is None or int(record['op_id']) != int(op.op_id) or record['state'] != 'sending' \
            or int(record['delivery'] or 0) != int(op.delivery) or record.get('sync_key') != op.sync_key:
        raise WriteTicketError(f'child operation {op.op_id}: not outstanding at delivery {op.delivery}')
    if ChildOp.from_record(record).account != account:
        raise WriteTicketError(f'child operation {op.op_id}: recorded for another account')
    if json_body != op.sent or json_body != ChildOp.from_record(record).sent:
        raise WriteTicketError(f'child operation {op.op_id}: the body differs from the persisted authorization')
    ticket = WriteTicket(path=f'child.{op.kind}.create', account=account, method=verb, target=_target(url),
                         digest=_body_digest(json_body, None, None), delivery=int(op.delivery))
    _stamp_dispatch(op)
    _ISSUED.add(ticket)
    return ticket


def _stamp_dispatch(op: ChildOp) -> None:
    """The request is handed to the transport now: its ``sent_at`` (the
    start of its in-flight bound) is this moment, not the authorization's."""
    conn = get_connection()
    try:
        state.stamp_child_op_sent(conn.cursor(), op.op_id, op.delivery, datetime.now(timezone.utc).isoformat())
        conn.commit()
    finally:
        conn.close()
