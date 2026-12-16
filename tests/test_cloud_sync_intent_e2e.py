"""The per-unit intent rules, end to end on today's sync (D0 revision 5.2).

Spec: ``docs/plans/active/2026-12-14-sync-intent-spec.md``; the reference
model is ``tests/sync_spec/intent_model.py``. These tests drive the real
client, ``push_all``, ``pull_all`` and SQLite through the B4 interleaving
fake. A test that fails on today's code is ``xfail(strict=True)`` naming the
spec rule; B2 or C1 removes the marker when it implements the rule. Each
xfail was run with ``--runxfail`` and fails at its invariant assertion.

As in the B4 harness, each race has a safety test and a ``..._converges``
test.
"""
from __future__ import annotations

import pytest

from tests.test_cloud_sync_interleavings import (
    _cloud,
    _converged,
    _desktop_edit,
    _linked,
    _pull,
    _sync_until_quiet,
)
from tests.test_cloud_sync_races import _lost_patch
from tests.test_sync_key_child_identity import _push, _row, two_desktops  # noqa: F401


# ── Same-field revert after an unknown outcome (spec §3.3, B2 check #1) ──────

def _revert_after_a_lost_answer():
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    _lost_patch(cloud, client)              # the server holds "desktop note"; no answer
    _desktop_edit(obs_id, notes="first note")   # the user reverts before the next sync
    return cloud, client, obs_id, obs_cloud_id


@pytest.mark.xfail(strict=True, reason="intent spec §3.3, §9 decision 2: before D3 no attempt is "
                                       "settled (no deadline); D3's receipts settle the lost write")
def test_a_same_field_revert_after_a_lost_answer_is_never_overwritten(two_desktops):
    """Before D3 the outcome is unknown: the revert is kept and reviewed (B2).

    Neither side is overwritten while the user decides, and the review
    survives every later sync, a full pull included.

    Today's code has neither the settlement deadline nor a review store, so
    ``sync_status`` stands in for the review here. When B2 removes this
    marker, it must also advance its clock past the deadline (spec §3.3),
    assert that the attempt retired and that the stored review holds both
    values, and then resolve the review and check convergence, as the model
    test ``test_a_same_field_revert_after_a_lost_answer_goes_to_review_then_resolves``
    does.
    """
    cloud, client, obs_id, obs_cloud_id = _revert_after_a_lost_answer()

    _push(client, images=False)
    _pull(client, full=False)

    assert _row("observations", obs_id)["notes"] == "first note", "the pull applied the lost write"
    assert _cloud(cloud, obs_cloud_id)["notes"] == "desktop note", "the revert was sent without a choice"

    _sync_until_quiet(client)

    assert _row("observations", obs_id)["notes"] == "first note"
    assert _cloud(cloud, obs_cloud_id)["notes"] == "desktop note"
    assert _row("observations", obs_id)["sync_status"] == "dirty", "the review is durable"


def test_a_same_field_revert_after_a_lost_answer_converges(two_desktops):
    """Intent spec §3.3 with D3's server receipt (D0 §6, §7.3): the next sync
    settles the lost attempt (its receipt proves "desktop note" landed), the
    reverted local note reads as a new local change against that
    acknowledged baseline, and the following save sends it. No user choice."""
    cloud, client, obs_id, obs_cloud_id = _revert_after_a_lost_answer()
    calls_before = len(cloud.saves.calls)

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="first note")
    later = cloud.saves.calls[calls_before:]
    assert [c["rpc"] for c in later][:1] == ["settle_save_attempt"], "the lost attempt is settled first"
    assert [c["params"]["p_changes"] for c in later if c["rpc"] == "save_observation"] == [
        {"notes": "first note"}
    ], "then the revert is sent once, as a new save"


# ── Lossless date (spec §5, fourth challenge C1 #3) ──────────────────────────

def test_a_notes_only_sync_keeps_the_local_time_of_day(two_desktops):
    """Bound: today's push sends only the day and stores no change locally."""
    cloud, obs_id, obs_cloud_id = _linked(date="2026-12-14 15:20:00", notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")

    _sync_until_quiet(client)

    assert _row("observations", obs_id)["date"] == "2026-12-14 15:20:00"
    assert str(_cloud(cloud, obs_cloud_id)["date"])[:10] == "2026-12-14"
    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note")   # the acknowledgement happened


@pytest.mark.xfail(strict=True, reason="intent spec §5: lossless date apply is C1's (field "
                                       "registry); the pull still applies the cloud day over the time")
def test_a_cloud_day_change_keeps_the_local_time_of_day(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(date="2026-12-14 15:20:00")
    client = cloud.client()
    cloud.edit_elsewhere("observations", int(obs_cloud_id), date="2026-12-15")

    _sync_until_quiet(client)

    assert _row("observations", obs_id)["date"] == "2026-12-15 15:20:00"


# ── Assessment bound to its taxon (spec §4.1, fourth challenge C1 #1) ───────

def _assessment_edit_beside_a_web_reidentification():
    cloud, obs_id, obs_cloud_id = _linked(
        genus="Amanita", species="muscaria", red_list_category=None,
    )
    client = cloud.client()
    _desktop_edit(obs_id, red_list_category="VU")           # assessed for Amanita muscaria
    cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), genus="Boletus", species="edulis",
    )
    return cloud, client, obs_id, obs_cloud_id


@pytest.mark.xfail(strict=True, reason="intent spec §4.1: B2 records the identity context; the "
                                       "classifier that uses it is C1/C2's, the push D3's")
def test_an_assessment_for_a_replaced_taxon_never_lands_beside_the_new_taxon(two_desktops):
    """Its final assertions also hold if no sync runs at all: today's code has
    no review store to observe. When B2/C1 removes this marker, it must also
    assert the stored assessment review (cloud identity Boletus edulis, cloud
    assessment empty, the local VU), resolve it, and check the local, cloud
    and baseline values, as the model test
    ``test_resolving_a_dependent_locally_binds_it_to_the_taxon_the_dialog_showed``
    does."""
    cloud, client, obs_id, obs_cloud_id = _assessment_edit_beside_a_web_reidentification()

    _sync_until_quiet(client)

    remote = _cloud(cloud, obs_cloud_id)
    assert (remote["genus"], remote["species"]) == ("Boletus", "edulis")
    assert remote.get("red_list_category") is None, (
        "the cloud holds the Amanita assessment beside Boletus edulis"
    )
    assert _row("observations", obs_id)["red_list_category"] == "VU", "the user's edit is kept"
    assert _row("observations", obs_id)["sync_status"] == "dirty", "it waits for the user's choice"
