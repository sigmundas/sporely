"""The ``save_observation`` wire: requests, answers and the send-once client
methods (sync-integrity D3).

Normative text: ``docs/plans/active/2026-12-14-d0-save-observation-contract.md``
§3 (the call and its answers), §3.4 (who retries), §3.6 (settle) and §6
(receipts). The server is sporely-web ``20261214120000_save_observation_rpc``.

**Send once.** The shared HTTP helper retries transport failures and 429s by
itself (``_request_with_transient_retry``). D0 §3.4 forbids that for a save:
the attempt scheduler (``observation_save_push``) owns every retry and every
``Retry-After`` wait, because only it knows whether an earlier delivery of
the same mutation id is still ambiguous. So these methods send exactly one
request. The one exception is an expired access token: a 401 is answered
before the function runs, so the request is resent once after a refresh.

Nothing here touches SQLite.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field

import utils.cloud_sync_impl.sync_writer as sync_writer
from utils.cloud_sync_impl.errors import CloudSyncError, CloudWriteRejectedError

SAVE_RPC = 'save_observation'
SETTLE_RPC = 'settle_save_attempt'
RELEASE_RPC = 'get_active_taxonomy_release'

# Answer statuses (D0 §3.2, §3.6).
UPDATED = 'updated'
NO_CHANGE = 'no_change'
REFUSED = 'refused'
CONFLICT = 'conflict'
RATE_LIMITED = 'rate_limited'
REPLAY = 'replay'
RECEIPT = 'receipt'
ABANDONED = 'abandoned'

ANSWER_STATUSES = frozenset({UPDATED, NO_CHANGE, REFUSED, CONFLICT, RATE_LIMITED, REPLAY, RECEIPT, ABANDONED})

# Rate-limit reasons.
SAVE_BUDGET = 'save_budget'
TAXON_RATE = 'taxon_rate'

# Error hints the scheduler branches on (D0 §3.3).
NOT_OWNER = 'not_owner'
INVALID_INPUT = 'invalid_input'
INVALID_IDENTITY = 'invalid_identity'
MUTATION_ID_REUSED = 'mutation_id_reused'
ACCOUNT_SUSPENDED = 'sporely_account_suspended'
ACCOUNT_DELETING = 'sporely_account_deleting'
UPGRADE_REQUIRED = 'sporely_upgrade_required'
SAVE_SUPPRESSED = 'sporely_save_suppressed'
PRIVACY_QUOTA = 'sporely_privacy_quota'
WRITER_REFUSALS = frozenset({ACCOUNT_SUSPENDED, ACCOUNT_DELETING, UPGRADE_REQUIRED})
#: Transaction aborts: nothing was recorded; retried with the same id.
ABORT_CODES = frozenset({'40P01', '40001'})


class SaveTransportError(CloudSyncError):
    """No answer: the request may or may not have run (an ambiguous delivery)."""


class SaveRpcMissingError(CloudSyncError):
    """The server has no ``save_observation`` (a server before D1/D4).

    D3 keeps one protocol: the desktop never falls back to a PATCH. The row
    stays pending until the server is upgraded.
    """


@dataclass(frozen=True)
class SaveRequest:
    """One ``save_observation`` call, exactly as dispatched and fingerprinted.

    ``changes`` is ``p_changes`` (scalar inputs only), ``identity`` and
    ``location`` are ``p_identity`` / ``p_location`` or ``None`` (no
    operation). A retransmission sends this same object with the same id.
    """

    cloud_id: int
    expected_row_version: int
    mutation_id: str
    changes: dict = field(default_factory=dict)
    identity: dict | None = None
    location: dict | None = None

    def params(self) -> dict:
        params = {
            'p_observation_id': wire_id(self.cloud_id),
            'p_expected_row_version': int(self.expected_row_version),
            'p_mutation_id': str(self.mutation_id),
            'p_changes': dict(self.changes or {}),
        }
        if self.identity is not None:
            params['p_identity'] = dict(self.identity)
        if self.location is not None:
            params['p_location'] = dict(self.location)
        return params

    def to_record(self) -> dict:
        return {
            'cloud_id': wire_id(self.cloud_id),
            'expected_row_version': int(self.expected_row_version),
            'mutation_id': str(self.mutation_id),
            'changes': dict(self.changes or {}),
            'identity': None if self.identity is None else dict(self.identity),
            'location': None if self.location is None else dict(self.location),
        }

    @classmethod
    def from_record(cls, record: dict) -> 'SaveRequest':
        return cls(
            cloud_id=wire_id(record['cloud_id']),
            expected_row_version=int(record['expected_row_version']),
            mutation_id=str(record['mutation_id']),
            changes=dict(record.get('changes') or {}),
            identity=record.get('identity'),
            location=record.get('location'),
        )

    @property
    def is_empty(self) -> bool:
        return not self.changes and self.identity is None and self.location is None


def wire_id(value):
    """A cloud observation id as the RPC takes it: a bigint. (A non-numeric
    id, which no real row has, is passed through unchanged.)"""
    text = str(value).strip()
    return int(text) if text.lstrip('-').isdigit() else text


def new_mutation_id() -> str:
    """A fresh random id: every attempt gets its own (D0 §6)."""
    return str(uuid.uuid4())


@dataclass(frozen=True)
class SaveAnswer:
    """A parsed answer of ``save_observation`` or ``settle_save_attempt``."""

    status: str
    row: dict | None = None
    original: dict | None = None
    reason: str | None = None
    identity_outcome: str | None = None
    release_id: str | None = None
    retry_after_seconds: int | None = None

    @property
    def original_status(self) -> str | None:
        return str((self.original or {}).get('status') or '') or None

    @classmethod
    def parse(cls, body, *, retry_after_header=None) -> 'SaveAnswer':
        if not isinstance(body, dict) or str(body.get('status') or '') not in ANSWER_STATUSES:
            raise CloudSyncError(f'save_observation: malformed answer {body!r}')
        retry = body.get('retry_after_seconds')
        if retry is None and retry_after_header is not None:
            retry = retry_after_header
        try:
            retry_seconds = max(1, int(float(retry))) if retry is not None else None
        except (TypeError, ValueError):
            retry_seconds = None
        row = body.get('row')
        original = body.get('original')
        status = str(body['status'])
        if status in {UPDATED, NO_CHANGE, CONFLICT, ABANDONED} and not (
            isinstance(row, dict) and row.get('id') is not None and row.get('row_version') is not None
        ):
            # Never acknowledge (or read back) on a malformed answer: the
            # outcome is unknown and is settled by its id (D0 §3.6).
            raise SaveTransportError(f'save_observation: {status} answer without a complete row')
        if status in {REPLAY, RECEIPT} and not (isinstance(original, dict) and original.get('status')):
            raise SaveTransportError(f'save_observation: {status} answer without its original')
        return cls(
            status=str(body['status']),
            row=dict(row) if isinstance(row, dict) else None,
            original=dict(original) if isinstance(original, dict) else None,
            reason=(str(body['reason']) if body.get('reason') is not None else None),
            identity_outcome=(
                str(body['identity_outcome']) if body.get('identity_outcome') is not None else None
            ),
            release_id=(str(body['release_id']) if body.get('release_id') is not None else None),
            retry_after_seconds=retry_seconds,
        )


def rejection_hint(error: BaseException) -> str:
    return str(getattr(error, 'hint', '') or '')


def rejection_code(error: BaseException) -> str:
    return str(getattr(error, 'code', '') or '')


def is_missing_rpc(response) -> bool:
    """PostgREST's answer for a function the schema cache does not hold."""
    try:
        body = response.json()
    except Exception:
        body = {}
    code = str((body or {}).get('code') or '') if isinstance(body, dict) else ''
    return int(getattr(response, 'status_code', 0) or 0) == 404 and code in {'PGRST202', '42883', ''}


class CloudSyncObservationSaveMixin:
    """The send-once ``save_observation`` client methods of ``SporelyCloudClient``."""

    def _send_rpc_once(self, rpc_name: str, params: dict):
        """POST one RPC, never retried here. Returns the response; raises
        ``SaveTransportError`` when no answer arrived."""
        url = f'{self._REST_BASE_URL}/rest/v1/rpc/{rpc_name}'
        body = dict(params)
        write = 'observation.save' if rpc_name == SAVE_RPC else 'observation.settle'
        ticket = sync_writer.legacy_ticket(write, account=self.user_id, method='POST', url=url, json_body=body)
        try:
            # One request; a 401 is answered before the function runs, so
            # the only resend is after it (sync_writer).
            return sync_writer.send_once(
                self._s.request, ticket, 'POST', url, account=self.user_id, json_body=body,
                timeout=self._REST_TIMEOUT, refresh=self._refresh_session_if_possible,
            )
        except sync_writer.WriteNoAnswerError as exc:
            raise SaveTransportError(f'{rpc_name}: no answer ({exc.__cause__ or exc})') from exc
        except sync_writer.WriteTicketError as exc:
            if 'redirect' in str(exc):
                raise SaveTransportError(f'{rpc_name}: {exc}') from exc
            raise

    def _save_answer(self, rpc_name: str, response) -> SaveAnswer:
        status_code = int(getattr(response, 'status_code', 0) or 0)
        try:
            body = response.json() if getattr(response, 'content', b'') or getattr(response, 'text', '') else None
        except Exception:
            body = None
        if isinstance(body, dict) and str(body.get('status') or '') in ANSWER_STATUSES:
            headers = getattr(response, 'headers', {}) or {}
            return SaveAnswer.parse(body, retry_after_header=headers.get('Retry-After'))
        if is_missing_rpc(response):
            raise SaveRpcMissingError(
                f'{rpc_name} is not available on this server: the desktop needs the '
                f'version-checked save (sporely-web D1). Nothing was written; the '
                f'observation stays pending.'
            )
        code = str(body.get('code') or '') if isinstance(body, dict) else ''
        if status_code == 429:
            # A 429 without a save answer (a gateway limit): nothing ran.
            # The scheduler waits Retry-After for this observation.
            headers = getattr(response, 'headers', {}) or {}
            return SaveAnswer.parse(
                {'status': RATE_LIMITED, 'reason': 'http_429'},
                retry_after_header=headers.get('Retry-After') or 60,
            )
        if status_code >= 500 and (not code or not code[:1].isdigit()) and code not in ABORT_CODES:
            # A gateway or server failure without a SQLSTATE: the request
            # may or may not have run (an ambiguous delivery).
            raise SaveTransportError(f'{rpc_name}: HTTP {status_code} without an answer')
        # A PostgREST error: typed, with the upload-refusal latch for the
        # writer refusals the whole upload phase must stop on.
        self._raise_write_rejection(f'RPC {rpc_name}', response)
        raise CloudSyncError(f'{rpc_name}: unexpected answer HTTP {status_code}')  # pragma: no cover

    def save_observation_rpc(self, request: SaveRequest) -> SaveAnswer:
        """Send one ``save_observation``. Raises ``SaveTransportError`` (no
        answer), ``CloudWriteRejectedError`` (a PostgREST error, with code and
        hint) or ``SaveRpcMissingError``."""
        self._check_upload_refusal()
        response = self._send_rpc_once(SAVE_RPC, request.params())
        return self._save_answer(SAVE_RPC, response)

    def settle_save_attempt_rpc(self, cloud_id, mutation_id: str) -> SaveAnswer:
        """End an attempt for good without its payload (D0 §3.6)."""
        self._check_upload_refusal()
        response = self._send_rpc_once(SETTLE_RPC, {
            'p_observation_id': wire_id(cloud_id),
            'p_mutation_id': str(mutation_id),
        })
        return self._save_answer(SETTLE_RPC, response)
