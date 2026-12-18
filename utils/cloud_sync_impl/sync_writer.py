"""The one write boundary to the Sporely cloud (redesign §2 V1, stage S2).

Every mutating request the desktop sends to the Sporely cloud (PostgREST
POST, PATCH and DELETE, every write RPC including ``save_observation`` and
``settle_save_attempt``, storage and Worker uploads and deletes) goes
through :func:`send_once` with a :class:`WriteTicket`. Tickets are minted
only here. A ticket binds the account, the method, the target (URL path and
query, which carries the row filter and any precondition), the payload
digest (for an upload, the digest of the staged bytes, and the object key)
and the delivery number; :func:`send_once` refuses a request that differs
from its ticket in any of them.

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
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

import requests

from utils.cloud_sync_impl.errors import CloudSyncError, CloudTemporarilyUnavailableError

#: The reviewed inventory of write paths that hold a legacy ticket. Keys are
#: the names callers pass; values say what the path writes and which §1.1
#: entry it belongs to. A path not listed here cannot write.
LEGACY_PATHS: dict[str, str] = {
    # Observation rows.
    'observation.create': 'W4: the frozen observation INSERT (D0 §10)',
    'observation.save': 'W2/W3/W8/W19: save_observation (D3 wire)',
    'observation.settle': 'W5: settle_save_attempt (D3 wire)',
    'observation.cover_keys': 'W20: observations.image_key/thumb_key from a photo upload',
    'observation.cover_keys_restore': 'W20: restore missing cover keys (precondition PATCH)',
    'observation.delete': 'W21: account-bound delete of a cloud observation and its photos',
    'observation.reference_use': 'W21: sync_observation_reference_use RPC',
    # Photo rows.
    'photo.create': 'W9/W10/W17: create a photo row (create_child_row)',
    'photo.metadata': 'W9/W11/W17: PATCH a photo row (push_image_metadata)',
    'photo.anchor_metadata': 'W10: PATCH an existing metadata-only anchor row',
    'photo.storage_keys': 'W17: set a photo row storage_path / original_storage_path',
    'photo.key_reservation': 'byte pipeline: reserve or release an anchor promotion key',
    'photo.tombstone': 'W16: soft-delete a photo row',
    'photo.upload_rollback': 'byte pipeline: hard-delete a photo row after a failed upload (S4 removes it)',
    'photo.measurement_parent_repair': 'W15: measurement reconcile PATCH of a photo row',
    # Measurement rows.
    'measurement.create': 'W1/W15: create a measurement row (create_child_row)',
    'measurement.update': 'W15: PATCH a measurement row (push_measurement)',
    'measurement.delete_for_photo': 'W16: delete the measurements of a photo',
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
    # One-off operator tools outside the app (tools/).
    'tool.migrate_images_to_r2': 'tools/migrate_images_to_r2.py: photo storage_path PATCH',
}

_SEAL = object()


class WriteTicketError(CloudSyncError):
    """A write without a valid ticket, or a request that differs from it.
    Raised before anything is sent."""


class WriteNoAnswerError(CloudTemporarilyUnavailableError):
    """The request was sent and no answer arrived: it may or may not have
    run. Never resent here."""


@dataclass(frozen=True)
class WriteTicket:
    path: str
    account: str
    method: str
    target: str
    digest: str
    object_key: str | None = None
    delivery: int = 1
    _seal: object = field(default=None, repr=False, compare=False)


def _target(url: str) -> str:
    parts = urlsplit(str(url))
    return parts.path + (f'?{parts.query}' if parts.query else '')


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


def legacy_ticket(path: str, *, account: str, method: str, url: str, json_body=None,
                  data: bytes | None = None, data_digest: str | None = None,
                  object_key: str | None = None) -> WriteTicket:
    """The ticket of one request of an inventoried write path (S2)."""
    if path not in LEGACY_PATHS:
        raise WriteTicketError(f'write path {path!r} is not in the reviewed inventory')
    account = str(account or '').strip()
    if not account:
        raise WriteTicketError(f'write path {path!r}: no signed-in account')
    digest = data_digest if data_digest is not None else payload_digest(json_body=json_body, data=data)
    return WriteTicket(path=path, account=account, method=str(method).upper(), target=_target(url),
                       digest=digest, object_key=object_key, _seal=_SEAL)


def _verify(ticket, *, account, method, url, json_body, data, data_digest, object_key) -> None:
    if not isinstance(ticket, WriteTicket) or ticket._seal is not _SEAL:
        raise WriteTicketError(f'{method} {_target(url)}: no write ticket')
    if ticket.path not in LEGACY_PATHS:
        raise WriteTicketError(f'{method} {_target(url)}: ticket path {ticket.path!r} is not inventoried')
    problems = []
    if ticket.account != str(account or '').strip():
        problems.append('account')
    if ticket.method != str(method).upper():
        problems.append('method')
    if ticket.target != _target(url):
        problems.append('target')
    digest = data_digest if data_digest is not None else payload_digest(json_body=json_body, data=data)
    if ticket.digest != digest:
        problems.append('payload')
    if object_key is not None and ticket.object_key != object_key:
        problems.append('object key')
    if problems:
        raise WriteTicketError(
            f'{method} {_target(url)}: the request differs from its ticket ({", ".join(problems)})')


def send_once(request, ticket: WriteTicket, method: str, url: str, *, account: str,
              json_body=None, data=None, data_digest: str | None = None, object_key: str | None = None,
              headers: dict | None = None, timeout=None, refresh=None):
    """Send one mutating request under ``ticket``.

    ``request`` is ``session.request``. ``data`` may be bytes or an open
    stream; a stream needs ``data_digest`` (the digest of what it will
    send). ``refresh`` (optional) refreshes the session after a 401 and
    returns whether it did; the request is then sent once more. Returns the
    response; a redirect is refused, a request without an answer raises
    :class:`WriteNoAnswerError`.
    """
    stream = data is not None and not isinstance(data, (bytes, bytearray))
    if stream and data_digest is None:
        raise WriteTicketError(f'{method} {_target(url)}: a streamed body needs its digest')
    _verify(ticket, account=account, method=method, url=url, json_body=json_body,
            data=None if stream else data, data_digest=data_digest, object_key=object_key)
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
                continue
        if 300 <= status < 400:
            raise WriteTicketError(f'{method} {_target(url)}: HTTP {status} redirect; not followed')
        return response
