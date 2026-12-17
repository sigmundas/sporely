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

import pytest

from utils import cloud_sync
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
    _set,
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


# ── Ordinary field-conflict review (finding P1) ─────────────────────────────

def _public_with_a_notes_conflict() -> tuple[ChildCloud, int, str]:
    cloud = ChildCloud()
    obs_id = _observation(notes="first note", sharing_scope="public")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    _set("observations", obs_id, notes="desktop note", sharing_scope="private", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    return cloud, obs_id, obs_cloud_id


def _cloud_row(cloud: ChildCloud, obs_cloud_id: str) -> dict:
    [row] = [r for r in cloud.rows("observations") if str(r["id"]) == obs_cloud_id]
    return row


@pytest.mark.xfail(strict=True, reason="finding P1: narrowing waits behind an ordinary field-conflict review")
def test_narrowing_reaches_the_cloud_while_a_field_conflict_waits_for_review(two_desktops):
    cloud, obs_id, obs_cloud_id = _public_with_a_notes_conflict()

    result = _push(cloud.client(), images=False)

    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], "the notes conflict is reviewed"
    assert _cloud_row(cloud, obs_cloud_id)["notes"] == "web note", "the conflict is not pushed over"
    assert under_review(_row("observations", obs_id))
    assert _cloud_row(cloud, obs_cloud_id)["visibility"] == "private", (
        "the owner made the observation private, but it stays public until the review"
    )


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
