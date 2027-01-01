"""Privacy narrowing while an observation waits for conflict review.

Target rule (sync-integrity plan §7.1.6, owner requirement 2026-12-14): a
strictly narrower visibility is never held back by a pending review, and
never overwrites a concurrent cloud edit. Today the exception exists only on
the no-baseline identity-contradiction path ("Case F",
``save_visibility_narrowing``: a versioned save of the visibility alone,
D0 §8); its quota refusal and lost-race cases are covered in
``test_cloud_sync_stage_c_review_round3``.

This file adds a concurrent edit to another field during the Case F
narrowing, and the ordinary field-conflict review, where narrowing does not
reach the cloud today (finding P1, strict xfail). The real client,
``sync_all``/``push_all`` and SQLite run against in-memory fake clouds.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from database import observation_sync_state, schema
from database.models import ObservationDB
from utils import cloud_sync
from utils.cloud_sync_impl import observation_save_push
from tests.test_cloud_sync_interleavings import InterleavingCloud
from tests.sync_state_helpers import under_review
from tests.test_cloud_sync_stage_c_review_round3 import (  # noqa: F401  (harness)
    _FakeCloud,
    _edit_locally,
    _local,
    _seed_contradictory_observation,
    _sync,
    env,
)
from tests.test_sync_key_child_identity import (
    ChildCloud,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)


# ── Case F: the existing exception, with a concurrent edit to another field ──

class _ConcurrentNotesCloud(_FakeCloud):
    """The web saves the notes after the sync's read, right before the
    desktop's narrowing save (the version moves with it)."""

    armed = False

    def __init__(self):
        super().__init__()
        self.narrowing_saves = 0
        self._save = self.save_observation_rpc
        self.save_observation_rpc = self._save_after_web_edit

    def _save_after_web_edit(self, request):
        params = request.params()
        if params.get("p_changes") == {"visibility": "private"}:
            self.narrowing_saves += 1
            if self.armed:
                self.armed = False
                row = self.rows[str(params["p_observation_id"])]
                row["notes"] = "web note"
                row["row_version"] = int(row.get("row_version") or 1) + 1
        return self._save(request)


def test_case_f_narrowing_beside_a_concurrent_web_edit_stops_and_shows_the_audience(env):
    """D0 §8 under D3: the web edit moved the row's version, so the
    narrowing save conflicts. It stops instead of landing: the web edit and
    the still-public audience stay, the review reports the audience found,
    and the same edit is not sent again automatically."""
    cloud = _ConcurrentNotesCloud()
    local_id, cloud_id = _seed_contradictory_observation(cloud)
    cloud.rows[cloud_id]["visibility"] = "public"
    _sync(cloud)
    assert under_review(_local(local_id))

    _edit_locally(local_id, sharing_scope="private")
    cloud.armed = True
    result = _sync(cloud)

    assert cloud.rows[cloud_id]["visibility"] == "public", "the stopped narrowing wrote nothing"
    assert cloud.rows[cloud_id]["notes"] == "web note", "the web edit is untouched"
    local = _local(local_id)
    assert local["sync_status"] == "dirty"
    assert under_review(local)
    assert local.get("sync_error_code") == "privacy_narrowing_stopped"
    assert any("cloud visibility is public" in str(e) for e in result.get("errors") or []), result["errors"]
    stored = cloud_sync._load_cloud_observation_snapshot(cloud_id)
    if stored:
        assert json.loads(stored)["observation"].get("notes") != "web note", (
            "the unseen web note was not baselined by the narrowing"
        )
    _sync(cloud)
    assert cloud.narrowing_saves == 1, "a stopped narrowing is not restarted for the same edit"


# ── Ordinary field-conflict review (finding P1, fixed 2026-12-17) ──────────
#
# Owner approval 2026-12-17: a narrowing reaches the cloud in every review
# state, as a versioned save of ``visibility`` alone, never deciding or
# baselining another unit and never passing an outstanding attempt or a 429
# stop.

def _public_with_a_notes_conflict() -> tuple[InterleavingCloud, int, str]:
    cloud = InterleavingCloud()
    obs_id = _observation(notes="first note", sharing_scope="public")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    # The user's own edits (B2 records their intents; D0 §8 needs the
    # visibility one).
    ObservationDB.update_observation(obs_id, notes="desktop note", sharing_scope="private")
    assert _row("observations", obs_id)["sync_status"] == "dirty"
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    return cloud, obs_id, obs_cloud_id


def _cloud_row(cloud: ChildCloud, obs_cloud_id: str) -> dict:
    [row] = [r for r in cloud.rows("observations") if str(r["id"]) == obs_cloud_id]
    return row


def _save_changes(cloud) -> list[dict]:
    return [c["params"].get("p_changes") for c in cloud.saves.calls if c["rpc"] == "save_observation"]


def _baseline(obs_cloud_id: str) -> dict:
    raw = cloud_sync._load_cloud_observation_snapshot(obs_cloud_id) or "{}"
    return json.loads(raw).get("observation") or {}


def _later(monkeypatch, seconds: float) -> None:
    moment = datetime.now(timezone.utc) + timedelta(seconds=seconds)
    monkeypatch.setattr(observation_save_push, "_now", lambda: moment)


def test_narrowing_reaches_the_cloud_while_a_field_conflict_waits_for_review(two_desktops):
    cloud, obs_id, obs_cloud_id = _public_with_a_notes_conflict()
    baseline_before = _baseline(obs_cloud_id)

    result = _push(cloud.client(), images=False)

    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], "the notes conflict is reviewed"
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note", "the conflict is not pushed over"
    assert under_review(_row("observations", obs_id))
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "private", (
        "the owner made the observation private, and the review does not hold that back"
    )
    assert _save_changes(cloud) == [{"visibility": "private"}], "the visibility alone, nothing else"
    assert _baseline(obs_cloud_id) == baseline_before, "no unit is baselined by the narrowing"
    local = _row("observations", obs_id)
    assert (local["notes"], local["sharing_scope"]) == ("desktop note", "private")
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None

    # The next sync finds nothing to narrow and keeps the notes undecided.
    _push(cloud.client(), images=False)
    assert _save_changes(cloud) == [{"visibility": "private"}]
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note"
    assert under_review(_row("observations", obs_id))


def test_narrowing_reaches_the_cloud_beside_an_unread_review_of_the_save_classifier(two_desktops):
    """The cloud row is unchanged, so no preflight runs; the save's own
    classifier holds the notes, written from a stale editor, for the user
    (``unread_review``). The narrowing still lands, versioned at that
    classification's read; the notes are neither sent nor decided."""
    cloud = InterleavingCloud()
    obs_id = _observation(notes="first note", sharing_scope="public")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    conn = schema.get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM observations WHERE id = ?", (obs_id,))
        before = dict(zip([d[0] for d in cursor.description], cursor.fetchone()))
        cursor.execute("UPDATE observations SET notes = ? WHERE id = ?", ("stale editor note", obs_id))
        observation_sync_state.record_local_edit(
            cursor, obs_id, before, dict(before, notes="stale editor note"), shown={"notes": "an older note"},
        )
        conn.commit()
    finally:
        conn.close()
    ObservationDB.update_observation(obs_id, sharing_scope="private")
    baseline_before = _baseline(obs_cloud_id)

    result = _push(cloud.client(), images=False)

    assert cloud_sync.summarize_sync_issues(result["errors"])["conflicts"], result["errors"]
    assert _save_changes(cloud) == [{"visibility": "private"}]
    row = _cloud_row(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "first note")
    assert _baseline(obs_cloud_id) == baseline_before
    assert under_review(_row("observations", obs_id))


def test_a_web_widening_after_the_narrowing_is_not_narrowed_again(two_desktops):
    """D0 §8: a landed narrowing ends its edit. A later web widening is a
    new cloud change: the push does not narrow it again automatically, and
    the user is told the cloud audience."""
    cloud, obs_id, obs_cloud_id = _public_with_a_notes_conflict()
    client = cloud.client()
    _push(client, images=False)
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "private"
    cloud.edit_elsewhere("observations", int(obs_cloud_id), visibility="public")

    result = _push(client, images=False)

    assert _save_changes(cloud) == [{"visibility": "private"}], "no second narrowing for the same edit"
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "public", "the web edit is not overwritten"
    assert any("cloud visibility is public" in str(e) for e in result["errors"]), result["errors"]
    assert under_review(_row("observations", obs_id))
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note"


def test_a_lost_narrowing_answer_is_settled_by_the_next_sync_never_resent(two_desktops, monkeypatch):
    """Restart window: the narrowing landed, its answer was lost. The next
    sync settles the attempt (the receipt) instead of resending it; the
    review stays open and nothing else is decided."""
    monkeypatch.setattr(observation_save_push, "_sleep_between_deliveries", lambda delivery: None)
    cloud, obs_id, obs_cloud_id = _public_with_a_notes_conflict()
    client = cloud.client()
    cloud.lose_response("POST", "rpc/save_observation", times=observation_save_push.MAX_DELIVERIES)

    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(client, images=False)
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "private"
    attempt = cloud_sync.load_outstanding_save_attempt(obs_id)
    assert attempt is not None and attempt.get("scope") == cloud_sync.SCOPE_VISIBILITY_ONLY
    deliveries = len(_save_changes(cloud))

    _push(client, images=False)

    assert len(_save_changes(cloud)) == deliveries, "the unknown-outcome narrowing is never resent"
    settles = [c for c in cloud.saves.calls if c["rpc"] == "settle_save_attempt"]
    assert [c["params"]["p_mutation_id"] for c in settles] == [attempt["mutation_id"]]
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None
    assert under_review(_row("observations", obs_id))

    _push(client, images=False)
    assert len(_save_changes(cloud)) == deliveries, "the landed narrowing is not sent again"
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note"
    assert under_review(_row("observations", obs_id))


def test_a_rate_limited_narrowing_waits_for_its_retry_time(two_desktops, monkeypatch):
    """A ``taxon_rate`` 429 stops the narrowing until ``Retry-After``: the
    next sync sends nothing before it, then resends the same request once."""
    cloud, obs_id, obs_cloud_id = _public_with_a_notes_conflict()
    client = cloud.client()
    cloud.answer("POST", "rpc/save_observation", 429,
                 {"status": "rate_limited", "reason": "taxon_rate", "retry_after_seconds": 30},
                 headers={"Retry-After": "30"})

    _push(client, images=False)
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "public"
    attempt = cloud_sync.load_outstanding_save_attempt(obs_id)
    assert attempt is not None and attempt["state"] == cloud_sync.STATE_WAITING

    _push(client, images=False)
    assert len(_save_changes(cloud)) == 0, "nothing reached the server before the retry time"

    _later(monkeypatch, 31)
    _push(client, images=False)
    calls = [c["params"] for c in cloud.saves.calls if c["rpc"] == "save_observation"]
    assert [c["p_mutation_id"] for c in calls] == [attempt["mutation_id"]], "the same request, once"
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "private"
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note"
    assert under_review(_row("observations", obs_id))


def test_the_owner_save_pause_holds_the_narrowing(two_desktops, monkeypatch):
    """A persisted ``save_budget`` pause stops every save of the owner, the
    narrowing under review included; it goes out once the pause ends."""
    cloud, obs_id, obs_cloud_id = _public_with_a_notes_conflict()
    client = cloud.client()
    cloud_sync._set_save_pause(60)

    _push(client, images=False)
    assert _save_changes(cloud) == []
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "public"

    _later(monkeypatch, 61)
    _push(client, images=False)
    assert _save_changes(cloud) == [{"visibility": "private"}]
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "private"


def test_a_concurrent_cloud_visibility_change_is_never_overwritten_by_a_pending_narrowing(two_desktops):
    """Safety bound, today and after P1 is fixed: the narrowing never
    overwrites a visibility the cloud changed after the sync's read."""
    cloud, obs_id, obs_cloud_id = _public_with_a_notes_conflict()
    client = cloud.client()
    remote_rows = client.list_remote_observations()  # the sync's read: public
    cloud.edit_elsewhere("observations", int(obs_cloud_id), visibility="friends")

    cloud_sync.push_all(
        client, sync_images=False, prepare_images_cb=None, remote_obs=remote_rows,
        sync_calibrations=False, full_pull=False, verify_stamped_measurements=False,
    )

    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "friends"
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note"
    assert _row("observations", obs_id)["sharing_scope"] == "private", "the local choice is kept"
    assert _row("observations", obs_id)["sync_status"] == "dirty"


# ── Regressions from the Codex challenge of this change (2026-12-17) ───────

def test_a_compatible_identity_adoption_never_takes_the_wider_cloud_audience(env):
    """Finding 5: without a baseline, a compatible identity is adopted from
    the cloud before the push; the adoption once copied the whole cloud row,
    the audience included, so the user's narrowing was silently lost. Now
    the visibility stays local, is reviewed, and the narrowing lands."""
    from tests.test_cloud_sync_no_baseline_identity_contradiction import _seed_partial_local_identification

    cloud = _FakeCloud()
    local_id, cloud_id = _seed_partial_local_identification(cloud, local_genus="Conocybe", local_species="")
    cloud.rows[cloud_id]["visibility"] = "public"
    _edit_locally(local_id, sharing_scope="private")

    _sync(cloud)

    assert _local(local_id)["sharing_scope"] == "private", "the local choice is never overwritten"
    assert cloud.rows[cloud_id]["visibility"] == "private"


def test_a_stopped_narrowing_survives_a_later_review_of_the_unit(two_desktops):
    """Finding 6 (first path): a later review recording other reasons for
    the visibility unit no longer erases the stop, so the same edit is not
    narrowed again."""
    cloud, obs_id, obs_cloud_id = _public_with_a_notes_conflict()
    client = cloud.client()
    remote_rows = client.list_remote_observations()
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")  # the version moves
    cloud_sync.push_all(
        client, sync_images=False, prepare_images_cb=None, remote_obs=remote_rows,
        sync_calibrations=False, full_pull=False, verify_stamped_measurements=False,
    )
    assert _save_changes(cloud) == [{"visibility": "private"}], "sent once and stopped (conflict)"
    conn = schema.get_connection()
    try:
        observation_sync_state.record_review(conn.cursor(), obs_id, ["visibility"], reasons=["push_blocked", "no_baseline"])
        conn.commit()
    finally:
        conn.close()

    _push(client, images=False)

    assert _save_changes(cloud) == [{"visibility": "private"}], "the stopped edit is not narrowed again"
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "public"


def test_a_paused_narrowing_reports_the_pause_not_an_error(two_desktops):
    """Finding 9: the owner's pause holding the narrowing is reported as the
    pause (``save_paused_until``), not as a failed narrowing."""
    cloud, obs_id, _obs_cloud_id = _public_with_a_notes_conflict()
    cloud_sync._set_save_pause(60)

    result = _push(cloud.client(), images=False)

    assert result.get("save_paused_until")
    assert not any("privacy narrowing" in str(e) for e in result["errors"]), result["errors"]


def test_measurement_reconciliation_holds_a_reviewed_observation_whose_narrowing_did_not_land(
        two_desktops, tmp_path):
    """Finding 2: the post-push measurement repair pass uploaded a measurement
    of an observation whose narrowing had just stopped (still public). It
    now leaves such an observation's children alone."""
    from tests.test_sync_key_child_identity import _image, _measurement

    cloud = InterleavingCloud()
    obs_id = _observation(notes="first note", sharing_scope="public")
    image_id = _image(obs_id, tmp_path, image_type="microscope")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    assert _row("images", image_id)["cloud_id"]
    ObservationDB.update_observation(obs_id, notes="desktop note", sharing_scope="private")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    _measurement(image_id)
    cloud.answer("POST", "rpc/save_observation", 400, {
        "code": "23514", "message": "Free Sporely accounts can keep up to 20 privacy slot observations.",
        "hint": "sporely_privacy_quota",
    })

    _push(cloud.client(), images=False)

    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "public", "the narrowing was refused"
    assert cloud.rows("spore_measurements") == [], "no measurement went out under the public audience"
