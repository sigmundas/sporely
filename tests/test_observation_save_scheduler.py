"""The D3 save scheduler: the owner-wide budget pause and crash recovery.

D0 §3.4: a ``save_budget`` 429 stops every save of the owner, keeps the other
edits pending (not failed, not a conflict), persists one next-eligible time
and resumes on its own, so a bulk sync of more than the budget converges
without a tight loop. D0 §3.6: an attempt whose outcome is unknown is never
resent; the next sync settles it. The real client, ``push_all`` and SQLite
run against the shared fake cloud (``tests/save_observation_server``).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from database import observation_sync_state as state
from database.schema import get_connection
from utils import cloud_sync
from utils.cloud_sync_impl import observation_save_push
from tests.test_cloud_sync_interleavings import InterleavingCloud, _cloud, _desktop_edit
from tests.test_sync_key_child_identity import _observation, _push, _row, two_desktops  # noqa: F401


def _later(monkeypatch, seconds: float) -> None:
    moment = datetime.now(timezone.utc) + timedelta(seconds=seconds)
    monkeypatch.setattr(observation_save_push, "_now", lambda: moment)


def _saves(cloud) -> int:
    return len([call for call in cloud.saves.calls if call["rpc"] == "save_observation"])


def _linked_observations(count: int):
    cloud = InterleavingCloud()
    ids = [_observation(notes=f"note {n}") for n in range(count)]
    assert _push(cloud.client(), images=False)["errors"] == []
    return cloud, ids


def test_a_bulk_sync_beyond_the_budget_pauses_and_converges_without_a_tight_loop(two_desktops, monkeypatch):
    cloud, ids = _linked_observations(5)
    client = cloud.client()
    for obs_id in ids:
        _desktop_edit(obs_id, notes=f"edited {obs_id}")
    cloud.saves.budget_used.clear()
    cloud.saves.budget_limit = 3

    first = _push(client, images=False)

    assert first["errors"] == [], "a paused save is pending, not failed"
    assert first.get("save_paused_until"), "the pause is reported"
    assert _saves(cloud) == 4, "three saves fit, the fourth is answered 429, nothing more is sent"
    pending = [obs_id for obs_id in ids if _row("observations", obs_id)["sync_status"] == "dirty"]
    assert len(pending) == 2
    assert not cloud_sync.summarize_sync_issues(first["errors"])["conflicts"]

    # Before the pause ends: no save at all (no tight loop).
    second = _push(client, images=False)
    assert _saves(cloud) == 4
    assert second["errors"] == []

    # The window passes: the sync resumes on its own and converges.
    cloud.saves.budget_reset()
    _later(monkeypatch, cloud.saves.retry_after_seconds + 1)
    assert _push(client, images=False)["errors"] == []
    _push(client, images=False)
    for obs_id in ids:
        row = _row("observations", obs_id)
        assert row["sync_status"] == "synced"
        assert _cloud(cloud, str(row["cloud_id"]))["notes"] == f"edited {obs_id}"


def test_a_crash_after_the_attempt_record_is_settled_never_resent(two_desktops, monkeypatch):
    """The process dies after the attempt was persisted, before any answer:
    the next sync settles the id (``abandoned``) instead of resending the
    payload, then sends the still-due edit as a new attempt."""
    cloud, [obs_id] = _linked_observations(1)
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")

    class Crash(BaseException):
        pass

    def crash(*_args, **_kwargs):
        raise Crash()

    monkeypatch.setattr(client, "save_observation_rpc", crash)
    with pytest.raises(Crash):
        _push(client, images=False)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    conn = get_connection()
    try:
        attempt = state.load_save_attempt(conn.cursor(), obs_id)
    finally:
        conn.close()
    assert attempt is not None, "the attempt was persisted before dispatch"

    client = cloud.client()
    _push(client, images=False)  # settles
    settles = [c for c in cloud.saves.calls if c["rpc"] == "settle_save_attempt"]
    assert [c["params"]["p_mutation_id"] for c in settles] == [attempt["mutation_id"]]
    assert _saves(cloud) == 0, "the unknown-outcome payload is never resent"

    _push(client, images=False)
    _push(client, images=False)
    row = _row("observations", obs_id)
    assert _cloud(cloud, str(row["cloud_id"]))["notes"] == "desktop note"
    assert row["sync_status"] == "synced"


def test_download_from_cloud_never_settles_an_outstanding_attempt(two_desktops):
    cloud, [obs_id] = _linked_observations(1)
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.lose_response("POST", "rpc/save_observation", times=cloud_sync._SUPABASE_REQUEST_MAX_ATTEMPTS)
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(client, images=False)
    calls = len(cloud.saves.calls)

    cloud_sync.sync_all(client, sync_images=False, materialize_remote_images=False, pull_only=True)

    assert len(cloud.saves.calls) == calls, "Download from Cloud makes no save or settle call"
    assert _row("observations", obs_id)["sync_status"] == "dirty"


# ── Regressions from the D3 Codex challenge (2026-12-16) ───────────────────

def test_a_pull_applies_nothing_while_an_attempt_is_outstanding(two_desktops):
    """Finding 2: a lost answer leaves the attempt; the user reverts; Download
    from Cloud must not apply the cloud value over the revert."""
    cloud, [obs_id] = _linked_observations(1)
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop B")
    cloud.lose_response("POST", "rpc/save_observation", times=cloud_sync._SUPABASE_REQUEST_MAX_ATTEMPTS)
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(client, images=False)
    _desktop_edit(obs_id, notes="note 0")  # the revert

    cloud_sync.sync_all(client, sync_images=False, materialize_remote_images=False, pull_only=True)

    assert _row("observations", obs_id)["notes"] == "note 0"
    assert _row("observations", obs_id)["sync_status"] == "dirty"


def test_a_resend_stops_when_the_user_changed_the_unit_during_backoff(two_desktops, monkeypatch):
    """Finding 3: the cached payload is never handed over again once the user
    edited a unit it carries; the next sync settles the id."""
    cloud, [obs_id] = _linked_observations(1)
    client = cloud.client()
    _desktop_edit(obs_id, notes="first edit")
    cloud.lose_response("POST", "rpc/save_observation", times=1)
    monkeypatch.setattr(observation_save_push, "_sleep_between_deliveries",
                        lambda delivery: _desktop_edit(obs_id, notes="second edit"))

    _push(client, images=False)

    assert _saves(cloud) == 1, "no second delivery of the superseded payload"
    conn = get_connection()
    try:
        attempt = state.load_save_attempt(conn.cursor(), obs_id)
    finally:
        conn.close()
    assert attempt and attempt["state"] == observation_save_push.STATE_RECOVERY
    for _ in range(3):
        _push(client, images=False)
    row = _row("observations", obs_id)
    assert _cloud(cloud, str(row["cloud_id"]))["notes"] == "second edit"


def test_a_stale_editor_review_is_never_resolved_by_a_push(two_desktops):
    """Finding 4: a unit written from a value the row no longer held waits
    for the user; the push neither sends it nor clears the review."""
    cloud, [obs_id] = _linked_observations(1)
    conn = get_connection()
    try:
        cursor = conn.cursor()
        before = dict(zip([d[0] for d in cursor.execute("SELECT * FROM observations WHERE id = ?", (obs_id,)).description],
                          cursor.execute("SELECT * FROM observations WHERE id = ?", (obs_id,)).fetchone()))
        after = dict(before, notes="written from a stale editor")
        cursor.execute("UPDATE observations SET notes = ? WHERE id = ?", (after["notes"], obs_id))
        state.record_local_edit(cursor, obs_id, before, after, shown={"notes": "an older note"})
        conn.commit()
    finally:
        conn.close()

    _push(cloud.client(), images=False)

    assert _saves(cloud) == 0
    assert cloud_sync._observation_under_review(obs_id)


@pytest.mark.parametrize(("dependent", "dependency"), [("geography", "point"), ("assessment", "identity")])
def test_a_dependent_edit_beside_a_cloud_change_of_its_dependency_is_a_conflict(dependent, dependency):
    """Finding 5: a country for a point the web moved, an assessment for a
    taxon the web replaced, is never sent."""
    fields = {"geography": ["country_code"], "point": ["gps_latitude"],
              "assessment": ["red_list_category"], "identity": ["taxon_identity"]}
    decided = observation_save_push.classify_units({
        "local_only_fields": fields[dependent], "remote_only_fields": fields[dependency],
    })
    assert decided.decisions[dependent] == observation_save_push.DECISION_CONFLICT


def test_an_older_read_never_moves_the_acknowledged_version_back(two_desktops):
    """Finding 14."""
    cloud, [obs_id] = _linked_observations(1)
    cloud_id = str(_row("observations", obs_id)["cloud_id"])
    cloud.edit_elsewhere("observations", int(cloud_id), notes="web")
    old_remote = dict(_cloud(cloud, cloud_id), row_version=1)
    guard = cloud_sync.read_guard(obs_id)
    newer = cloud_sync._cloud_observation_snapshot(_cloud(cloud, cloud_id), [], [])
    assert cloud_sync.commit_sync_result(guard, baseline=newer)
    guard = cloud_sync.read_guard(obs_id)

    result = cloud_sync.commit_sync_result(guard, baseline=cloud_sync._cloud_observation_snapshot(old_remote, [], []))

    assert not result and result.reason == "row_version"


def test_a_receipt_without_its_image_agrees_the_sent_unit_and_keeps_the_later_edit(two_desktops, monkeypatch):
    """Codex D3-S2 finding 15 (D0 §3.6 rule 3): the answer to notes B is lost,
    its acknowledged image is gone by the settle, the desktop moved on to C
    and the web changed another field. The cloud holds the sent B: B is
    agreed as the base (no review), C stays a local change and is sent, and
    the web's edit is still pulled."""
    from utils.cloud_sync_impl import observation_save as wire

    cloud, [obs_id] = _linked_observations(1)
    client = cloud.client()
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a: None)
    _desktop_edit(obs_id, notes="B")
    real = client.save_observation_rpc

    def lost(request):
        real(request)
        raise wire.SaveTransportError("save_observation: no answer (simulated)")

    monkeypatch.setattr(client, "save_observation_rpc", lost)
    with pytest.raises(cloud_sync.CloudSyncError):
        _push(client, images=False)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    for receipt in cloud.saves.receipts.values():
        receipt["acknowledged_image"] = None
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    assert _cloud(cloud, obs_cloud_id)["notes"] == "B"
    _desktop_edit(obs_id, notes="C")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")

    client = cloud.client()
    result = _push(client, images=False)  # settles the lost attempt
    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert issues["conflicts"] == [], result["errors"]
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None
    for _round in range(3):
        _push(client, images=False)
    row = _row("observations", obs_id)
    assert _cloud(cloud, obs_cloud_id)["notes"] == "C"
    assert row["notes"] == "C"
    assert row["habitat"] == "web habitat", "the unseen web edit is still pulled"
    assert row["sync_status"] == "synced"


def test_a_receipt_without_its_image_still_takes_the_region_a_country_change_cleared(two_desktops, monkeypatch):
    """Codex RC P3: a country change clears the region on the server; after
    a lost answer whose receipt lost its image, the agreed geography takes
    the cloud's (cleared) region instead of keeping the old country's."""
    from tests.test_cloud_sync_interleavings import _pull
    from utils.cloud_sync_impl import observation_save as wire

    cloud, [obs_id] = _linked_observations(1)
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    client = cloud.client()
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=59.3, gps_longitude=18.1,
                         country_code="SE", region_id="region-se")
    _pull(client)
    assert _row("observations", obs_id)["region_id"] == "region-se"
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a: None)
    _desktop_edit(obs_id, country_code="NO")
    real = client.save_observation_rpc

    def lost(request):
        real(request)
        raise wire.SaveTransportError("save_observation: no answer (simulated)")

    monkeypatch.setattr(client, "save_observation_rpc", lost)
    with pytest.raises(cloud_sync.CloudSyncError):
        _push(client, images=False)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    for receipt in cloud.saves.receipts.values():
        receipt["acknowledged_image"] = None
    assert _cloud(cloud, obs_cloud_id)["region_id"] is None
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")

    client = cloud.client()
    for _round in range(3):
        _push(client, images=False)
        _pull(client, full=False)

    row = _row("observations", obs_id)
    assert (row["country_code"], row["region_id"]) == ("NO", None)
    assert row["habitat"] == "web habitat" and row["sync_status"] == "synced"


def test_a_receipt_without_its_image_never_takes_the_region_of_another_point(two_desktops, monkeypatch):
    """Codex re-challenge round 1, finding 14: the cloud moved to B (same
    country, B's region) before the receipt was recovered: B's region is
    never attached to this device's point A."""
    from tests.test_cloud_sync_interleavings import _pull
    from utils.cloud_sync_impl import observation_save as wire

    cloud, [obs_id] = _linked_observations(1)
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    client = cloud.client()
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=59.3, gps_longitude=18.1,
                         country_code="SE", region_id="region-se")
    _pull(client)
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a: None)
    _desktop_edit(obs_id, country_code="NO")
    real = client.save_observation_rpc

    def lost(request):
        real(request)
        raise wire.SaveTransportError("save_observation: no answer (simulated)")

    monkeypatch.setattr(client, "save_observation_rpc", lost)
    with pytest.raises(cloud_sync.CloudSyncError):
        _push(client, images=False)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    for receipt in cloud.saves.receipts.values():
        receipt["acknowledged_image"] = None
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=60.4, gps_longitude=5.3,
                         region_id="region-b")

    _push(cloud.client(), images=False)

    row = _row("observations", obs_id)
    assert row["gps_latitude"] == 59.3 and row["region_id"] != "region-b"


def test_a_receipt_without_its_image_never_baselines_an_assessment_apart_from_its_taxon(two_desktops, monkeypatch):
    """Codex re-challenge round 2, finding 3: the sent taxon is reviewed
    (the cloud moved to another), so the agreed assessment is not
    baselined apart from it; choosing the local taxon then still carries
    the assessment both copies hold."""
    from tests.test_cloud_sync_interleavings import _linked
    from utils.cloud_sync_impl import observation_save as wire

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    client = cloud.client()
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a: None)
    _desktop_edit(obs_id, genus="Mycena", red_list_category="EN")
    real = client.save_observation_rpc

    def lost(request):
        real(request)
        raise wire.SaveTransportError("save_observation: no answer (simulated)")

    monkeypatch.setattr(client, "save_observation_rpc", lost)
    with pytest.raises(cloud_sync.CloudSyncError):
        _push(client, images=False)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    for receipt in cloud.saves.receipts.values():
        receipt["acknowledged_image"] = None
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Boletus")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    assert "genus" in {row["field"] for row in detail["field_rows"]}

    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": row["field"], "choice": "local"} for row in detail["field_rows"]],
    })

    row = _cloud(cloud, obs_cloud_id)
    assert (row["genus"], row["red_list_category"]) == ("Mycena", "EN"), result
    assert _row("observations", obs_id)["red_list_category"] == "EN"
