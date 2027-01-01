"""Desktop client activity reporting (``record_client_activity``).

The server RPC (sporely-web ``20260723120000_add_client_activity_tracking``,
fixed in ``20260724120000``) upserts one ``client_activity_daily`` row per
(user, UTC date, client, app version) and refreshes the profile's
``last_client`` / ``last_app_version``. The web and mobile clients call it
already; this module is the desktop's caller, with ``client='desktop_app'``.
It records only the coarse client bucket and the app version: no device id,
host name or other fingerprint.

When the desktop reports:

* ``startup``: once after launch, when a stored session exists;
* ``sign_in``: after a successful sign-in, which is also how the desktop
  switches accounts;
* ``sync``: after a cloud sync run, at most once per account and UTC day
  (and app version) once a report for that day has succeeded.

Every report is best effort. :func:`report_client_activity` never raises,
and the ``*_in_background`` helpers run it on a daemon thread so startup,
sign-in and sync never wait for it. A failed report is retried at the next
trigger. With no signed-in account (local-only use) nothing is sent.

The RPC goes through the cloud client's own write path
(``SporelyCloudClient.record_client_activity``), so it honours the client's
upload-refusal latch and the Download from Cloud write block like any other
cloud write. It never touches observation data.
"""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timezone
from typing import Callable

logger = logging.getLogger(__name__)

CLIENT_NAME = "desktop_app"
TRIGGERS = frozenset({"startup", "sign_in", "sync"})
_VERSION_MAX_LEN = 32  # the server truncates at 32 characters too

# Account -> (UTC date, app version) of its last successful report.
_reported: dict[str, tuple[str, str]] = {}
# Accounts with a report on the wire, so two triggers never send at once.
_in_flight: set[str] = set()
_lock = threading.Lock()


def _utc_today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _app_version() -> str:
    from utils.cloud_sync import _current_source_app_version

    return str(_current_source_app_version() or "").strip()[:_VERSION_MAX_LEN]


def _account_of(client: object) -> str:
    return str(getattr(client, "user_id", "") or "").strip()


def _session_still_current(account: str) -> bool:
    """True while the profile's stored session still belongs to ``account``.

    A report queued before a sign-out or an account switch is dropped
    instead of being sent with the old account's still-valid token.
    """
    from utils.cloud_sync import _normalize_cloud_user_id, _read_current_cloud_session_settings

    access, user_id, refresh = _read_current_cloud_session_settings()
    if not (access or refresh):
        return False
    return _normalize_cloud_user_id(user_id) == _normalize_cloud_user_id(account)


def report_client_activity(client: object, trigger: str) -> bool:
    """Report this desktop's activity for ``client``'s account; never raises.

    Returns True when the server recorded the report, False when nothing was
    sent (no account, the account is no longer signed in, already reported
    today, or a ``sync`` report while another is in flight) or the report
    failed. ``startup`` and ``sign_in`` always send; only ``sync`` is
    suppressed, so a failing earlier report never swallows a sign-in.
    """
    try:
        if trigger not in TRIGGERS:
            raise ValueError(f"unknown client activity trigger: {trigger!r}")
        account = _account_of(client)
        record = getattr(client, "record_client_activity", None)
        if not account or not callable(record):
            return False
        if not _session_still_current(account):
            return False
        version = _app_version()
        with _lock:
            if trigger == "sync" and (
                account in _in_flight or _reported.get(account) == (_utc_today(), version)
            ):
                return False
            _in_flight.add(account)
        sent = False
        try:
            record(CLIENT_NAME, version or None)
            sent = True
        finally:
            with _lock:
                _in_flight.discard(account)
                if sent:
                    # The server dates the row when it runs, so the date is
                    # taken after the answer (a report across UTC midnight
                    # counts for the new day).
                    _reported[account] = (_utc_today(), version)
        return True
    except Exception as exc:  # best effort by contract
        logger.info("client activity report (%s) failed: %s", trigger, exc)
        return False


def report_client_activity_in_background(
    client: object, trigger: str
) -> threading.Thread | None:
    """Run :func:`report_client_activity` on a daemon thread.

    Returns the started thread, or None when there is no account to report
    for (no thread is started then).
    """
    if not _account_of(client):
        return None
    thread = threading.Thread(
        target=report_client_activity,
        args=(client, trigger),
        name=f"client-activity-{trigger}",
        daemon=True,
    )
    thread.start()
    return thread


def _stored_session_client() -> object | None:
    from utils.cloud_sync import SporelyCloudClient

    return SporelyCloudClient.from_stored_credentials()


def report_stored_session_in_background(
    trigger: str = "startup",
    client_factory: Callable[[], object | None] | None = None,
) -> threading.Thread:
    """Load the stored session off the GUI thread, then report for it.

    Loading may refresh an expiring token (under the cloud client's refresh
    lock), so it runs on the daemon thread too. Without a stored session
    (local-only use) the thread ends without a request.
    """
    factory = client_factory or _stored_session_client

    def _run() -> None:
        try:
            client = factory()
        except Exception as exc:
            logger.info("client activity: no usable stored session: %s", exc)
            return
        if client is not None:
            report_client_activity(client, trigger)

    thread = threading.Thread(target=_run, name=f"client-activity-{trigger}", daemon=True)
    thread.start()
    return thread


def _reset_for_tests() -> None:
    with _lock:
        _reported.clear()
        _in_flight.clear()
