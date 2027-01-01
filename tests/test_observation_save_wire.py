"""The ``save_observation`` wire (sync-integrity D3, D0 §3, §3.4, §3.6, §6).

The real client's send-once methods against the shared fake cloud's
``save_observation`` / ``settle_save_attempt`` (``tests/save_observation_server``).
"""
from __future__ import annotations

import pytest
import requests

from utils import cloud_sync
from utils.cloud_sync_impl import observation_save as wire
from utils.cloud_sync_impl.errors import CloudWriteRejectedError
from utils.cloud_sync_impl.pull_only import _PULL_ONLY_BLOCKED_CLIENT_METHODS
from tests.test_sync_key_child_identity import ChildCloud, _observation, _push, _row, two_desktops  # noqa: F401
from tests.test_sync_key_observation_identity import _FakeResponse


def _linked():
    cloud = ChildCloud()
    obs_id = _observation(notes="first")
    assert _push(cloud.client(), images=False)["errors"] == []
    cloud_id = int(_row("observations", obs_id)["cloud_id"])
    return cloud, cloud_id


def _cloud_row(cloud, cloud_id):
    [row] = [r for r in cloud.tables["observations"] if r["id"] == cloud_id]
    return row


def _request(cloud_id, version, mutation_id=None, **changes):
    return wire.SaveRequest(cloud_id, version, mutation_id or wire.new_mutation_id(), changes)


def test_a_save_updates_once_and_its_retransmission_is_a_replay(two_desktops):
    cloud, cloud_id = _linked()
    client = cloud.client()
    version = _cloud_row(cloud, cloud_id)["row_version"]
    request = _request(cloud_id, version, notes="saved")

    first = client.save_observation_rpc(request)
    second = client.save_observation_rpc(request)

    assert first.status == wire.UPDATED
    assert first.row["notes"] == "saved" and first.row["row_version"] == version + 1
    assert second.status == wire.REPLAY and second.original_status == wire.UPDATED
    assert second.original["acknowledged_row_version"] == version + 1
    assert second.original["acknowledged_image"]["notes"] == "saved"
    assert _cloud_row(cloud, cloud_id)["row_version"] == version + 1


def test_a_reused_id_with_another_payload_is_refused(two_desktops):
    cloud, cloud_id = _linked()
    client = cloud.client()
    version = _cloud_row(cloud, cloud_id)["row_version"]
    request = _request(cloud_id, version, notes="saved")
    client.save_observation_rpc(request)

    with pytest.raises(CloudWriteRejectedError) as raised:
        client.save_observation_rpc(_request(cloud_id, version + 1, request.mutation_id, notes="other"))
    assert raised.value.hint == wire.MUTATION_ID_REUSED


def test_a_stale_version_is_a_conflict_with_the_current_row(two_desktops):
    cloud, cloud_id = _linked()
    client = cloud.client()
    version = _cloud_row(cloud, cloud_id)["row_version"]
    cloud.edit_elsewhere("observations", cloud_id, habitat="web")

    answer = client.save_observation_rpc(_request(cloud_id, version, notes="desktop"))

    assert answer.status == wire.CONFLICT
    assert answer.row["habitat"] == "web" and answer.row["row_version"] == version + 1
    assert _cloud_row(cloud, cloud_id)["notes"] == "first"


def test_equal_values_are_no_change_without_a_new_version(two_desktops):
    cloud, cloud_id = _linked()
    version = _cloud_row(cloud, cloud_id)["row_version"]
    answer = cloud.client().save_observation_rpc(_request(cloud_id, version, notes="first"))
    assert answer.status == wire.NO_CHANGE and answer.row["row_version"] == version


def test_the_budget_answers_429_with_retry_after_and_charges_nothing(two_desktops):
    cloud, cloud_id = _linked()
    client = cloud.client()
    cloud.saves.budget_limit = 0
    version = _cloud_row(cloud, cloud_id)["row_version"]
    request = _request(cloud_id, version, notes="later")

    answer = client.save_observation_rpc(request)

    assert answer.status == wire.RATE_LIMITED
    assert answer.reason == wire.SAVE_BUDGET and answer.retry_after_seconds == cloud.saves.retry_after_seconds
    assert len(cloud.saves.calls) == 1, "the client never retries a 429 itself (D0 §3.4)"
    cloud.saves.budget_limit = 600
    assert client.save_observation_rpc(request).status == wire.UPDATED


def test_a_transport_failure_is_raised_after_exactly_one_request(two_desktops, monkeypatch):
    cloud, cloud_id = _linked()
    client = cloud.client()
    sent = []

    def lost(method, url, **kwargs):
        sent.append(url)
        raise requests.ConnectionError("answer lost")

    monkeypatch.setattr(client._s, "request", lost)
    with pytest.raises(wire.SaveTransportError):
        client.save_observation_rpc(_request(cloud_id, 1, notes="x"))
    assert len(sent) == 1


def test_settle_abandons_an_unknown_id_and_a_late_delivery_writes_nothing(two_desktops):
    cloud, cloud_id = _linked()
    client = cloud.client()
    version = _cloud_row(cloud, cloud_id)["row_version"]
    request = _request(cloud_id, version, notes="late")

    settled = client.settle_save_attempt_rpc(cloud_id, request.mutation_id)
    late = client.save_observation_rpc(request)
    again = client.settle_save_attempt_rpc(cloud_id, request.mutation_id)

    assert settled.status == wire.ABANDONED
    assert late.status == wire.REPLAY and late.original_status == wire.ABANDONED
    assert again.status == wire.RECEIPT and again.original_status == wire.ABANDONED
    assert _cloud_row(cloud, cloud_id)["notes"] == "first"


def test_settle_returns_the_receipt_of_a_save_that_applied(two_desktops):
    cloud, cloud_id = _linked()
    client = cloud.client()
    version = _cloud_row(cloud, cloud_id)["row_version"]
    request = _request(cloud_id, version, notes="applied")
    client.save_observation_rpc(request)

    answer = client.settle_save_attempt_rpc(cloud_id, request.mutation_id)

    assert answer.status == wire.RECEIPT and answer.original_status == wire.UPDATED
    assert answer.row["notes"] == "applied"


def test_another_owners_row_is_not_owner(two_desktops):
    cloud, cloud_id = _linked()
    with pytest.raises(CloudWriteRejectedError) as raised:
        cloud.client(user_id="someone-else").save_observation_rpc(_request(cloud_id, 1, notes="x"))
    assert raised.value.hint == wire.NOT_OWNER


def test_a_server_without_the_rpc_fails_closed(two_desktops, monkeypatch):
    cloud, cloud_id = _linked()
    client = cloud.client()
    monkeypatch.setattr(client._s, "request", lambda method, url, **kw: _FakeResponse(
        404, {"code": "PGRST202", "message": "Could not find the function public.save_observation"}))
    with pytest.raises(wire.SaveRpcMissingError):
        client.save_observation_rpc(_request(cloud_id, 1, notes="x"))


def test_download_from_cloud_blocks_every_save_method():
    for name in ("save_observation_rpc", "settle_save_attempt_rpc", "_send_rpc_once"):
        assert name in _PULL_ONLY_BLOCKED_CLIENT_METHODS


def test_reads_carry_the_row_version_and_baselines_record_it(two_desktops):
    cloud, cloud_id = _linked()
    remote = cloud.client().get_observation(str(cloud_id))
    assert remote["row_version"] == _cloud_row(cloud, cloud_id)["row_version"]
    snapshot = cloud_sync._cloud_observation_snapshot(remote, [], [])
    from database.observation_sync_state import snapshot_row_version
    assert snapshot_row_version(snapshot) == remote["row_version"]


# ── Local schema (D3: row_version and the attempt on the baseline row) ─────

def test_the_baseline_row_carries_the_row_version_and_one_attempt(two_desktops):
    from database import observation_sync_state as state
    from database.schema import get_connection

    cloud, cloud_id = _linked()
    conn = get_connection()
    try:
        cursor = conn.cursor()
        local_id = cursor.execute("SELECT id FROM observations WHERE cloud_id = ?", (str(cloud_id),)).fetchone()[0]
        assert state.baseline_row_version(cursor, local_id) == _cloud_row(cloud, cloud_id)["row_version"]
        assert state.load_save_attempt(cursor, local_id) is None
        assert state.store_save_attempt(cursor, local_id, {"mutation_id": "m-1"})
        state.refresh_sync_status(cursor, local_id)
        assert state.load_save_attempt(cursor, local_id) == {"mutation_id": "m-1"}
        assert state.pending_reasons(cursor, local_id)["attempt"] is True
        status = cursor.execute("SELECT sync_status FROM observations WHERE id = ?", (local_id,)).fetchone()[0]
        assert status == "dirty", "an outstanding attempt keeps the row pending"
        assert state.observation_ids_with_attempts(cursor) == [local_id]
        state.store_save_attempt(cursor, local_id, None)
        state.refresh_sync_status(cursor, local_id)
        assert cursor.execute("SELECT sync_status FROM observations WHERE id = ?", (local_id,)).fetchone()[0] == "synced"
        conn.commit()
    finally:
        conn.close()


def test_the_owner_wide_save_pause_is_persisted(two_desktops):
    from database import observation_sync_state as state
    from database.schema import get_connection

    conn = get_connection()
    try:
        cursor = conn.cursor()
        assert state.save_paused_until(cursor) is None
        state.set_save_paused_until(cursor, "2026-12-16T12:00:00+00:00")
        conn.commit()
        assert state.save_paused_until(cursor) == "2026-12-16T12:00:00+00:00"
        state.set_save_paused_until(cursor, None)
        assert state.save_paused_until(cursor) is None
    finally:
        conn.close()
