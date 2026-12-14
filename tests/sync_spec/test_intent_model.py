"""The reference model of per-unit edit intents, checked against the open
findings and, exhaustively, against the invariants.

Spec: ``docs/plans/active/2026-12-14-sync-intent-spec.md``. Each named test
cites the finding it pins (D0 §13/§14 in
``docs/plans/active/2026-12-14-d0-save-observation-contract.md``).
"""
from __future__ import annotations

import itertools

import pytest

from tests.sync_spec.intent_model import (
    UNITS,
    Row,
    acknowledge,
    apply_lossless,
    begin_send,
    classify,
    merge_eq,
    payload,
    sync_round,
    under_review,
    user_edit,
)

IDENTITY_A = ("Amanita", "muscaria", 101, "sporely_v2", None, None, None, None)
IDENTITY_B = ("Boletus", "edulis", 202, "sporely_v2", None, None, None, None)
POINT_A = (60.10, 10.20, None, None, "manual", "acquired")
POINT_B = (60.50, 10.60, None, None, "manual", "acquired")
POINT_C = (61.00, 11.00, None, None, "manual", "acquired")


def _synced(**values) -> tuple[Row, dict]:
    """A clean row whose local, base and cloud all hold ``values``."""
    state = {unit: None for unit in UNITS} | values
    return Row(local=dict(state), base=dict(state)), dict(state)


# ── B2 check: findings 1–3 (D0 §13) ─────────────────────────────────────────

def test_a_same_field_revert_after_an_unknown_outcome_is_pushed():
    """B2 #1: send B, the user reverts to A, the answer is lost (or a crash)."""
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    decisions = classify(row, cloud)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    row = user_edit(row, "notes", "A")              # the revert, while the push runs
    cloud = {**cloud, **sent}                        # the server applied B; no answer

    row, cloud = sync_round(row, cloud)

    assert cloud["notes"] == "A", "the revert reached the cloud"
    assert row.local["notes"] == "A" and not row.pending


def test_unchanged_columns_carried_by_a_push_are_not_intents():
    """B2 #2: only the edited unit is sent; a later web edit to another field is
    applied, never sent to review."""
    row, cloud = _synced(notes="A", habitat="H")
    row = user_edit(row, "notes", "B")
    decisions = classify(row, cloud)
    assert payload(row, cloud, decisions) == {"notes": "B"}

    cloud = {**cloud, "habitat": "web H"}
    row, cloud = sync_round(row, cloud)

    assert row.local["habitat"] == "web H" and not row.review


def test_a_half_applied_identity_goes_to_review():
    """B2 #3: the name landed but not the tuple; never applied automatically."""
    row, cloud = _synced(identity=IDENTITY_A)
    row = user_edit(row, "identity", IDENTITY_B)
    decisions = classify(row, cloud)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    half = ("Boletus", "edulis", 101, "sporely_v2", None, None, None, None)
    cloud = {**cloud, "identity": half}              # name PATCH landed, identity RPC failed

    decisions = classify(row, cloud)

    assert decisions["identity"].kind == "conflict"
    assert row.local["identity"] == IDENTITY_B


# ── Fourth challenge, C1 (D0 §14.1) ─────────────────────────────────────────

def test_an_assessment_edit_for_a_replaced_taxon_goes_to_review():
    """C1 #1: a Red List edit for taxon A never lands beside the web's taxon B."""
    row, cloud = _synced(identity=IDENTITY_A, assessment=(None, None))
    row = user_edit(row, "assessment", ("VU", '{"NO": "VU"}'))
    cloud = {**cloud, "identity": IDENTITY_B, "assessment": (None, None)}

    row, cloud = sync_round(row, cloud)

    assert cloud["assessment"] == (None, None), "never sent beside the wrong taxon"
    assert "assessment" in row.review
    assert row.local["assessment"] == ("VU", '{"NO": "VU"}'), "the user's edit is kept"


def test_an_assessment_and_its_identity_edited_together_travel_together():
    row, cloud = _synced(identity=IDENTITY_A, assessment=(None, None))
    row = user_edit(row, "identity", IDENTITY_B)
    row = user_edit(row, "assessment", ("LC", '{"NO": "LC"}'))

    row, cloud = sync_round(row, cloud)

    assert cloud["identity"] == IDENTITY_B and cloud["assessment"] == ("LC", '{"NO": "LC"}')
    assert not row.pending


def test_a_country_for_a_moved_point_goes_to_review():
    """C1 #2: geography decided for point A never lands on the web's point B."""
    row, cloud = _synced(point=POINT_A, geography=("NO", "3401"))
    row = user_edit(row, "geography", ("SE", None))
    cloud = {**cloud, "point": POINT_B, "geography": (None, None)}

    row, cloud = sync_round(row, cloud)

    assert cloud["geography"] == (None, None)
    assert "geography" in row.review


def test_a_country_acknowledged_for_point_b_never_settles_beside_a_later_point_c():
    """C1 #2, the desktop side: the user moves on before the answer."""
    row, cloud = _synced(point=POINT_A, geography=("NO", "3401"))
    row = user_edit(row, "point", POINT_B)
    row = user_edit(row, "geography", ("SE", None))
    decisions = classify(row, cloud)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    row = user_edit(row, "point", POINT_C)           # before the answer
    cloud = {**cloud, **sent}

    row = acknowledge(row, decisions, sent, cloud, review=False)

    assert row.local["point"] == POINT_C, "the newer move is kept"
    assert "point" in row.intents, "and still pending"


def test_the_local_time_of_day_survives_every_acknowledgement():
    """C1 #3: the cloud stores only the day."""
    row, cloud = _synced(date="2026-12-14", notes="A")
    row.local["date"] = "2026-12-14 15:20:00"        # stored locally with a time
    row = user_edit(row, "notes", "B")

    row, cloud = sync_round(row, cloud)

    assert row.local["date"] == "2026-12-14 15:20:00"


def test_a_cloud_date_change_keeps_the_local_time_of_day():
    assert apply_lossless("date", "2026-12-14 15:20:00", "2026-12-15") == "2026-12-15 15:20:00"


@pytest.mark.parametrize("local_lat", [59.9999992, 60.0])
def test_the_non_transitive_tolerance_never_invents_an_edit(local_lat):
    """C1 #4: local and cloud each within tolerance of the base, not of each other."""
    base = (60.0, 10.0, None, None, "manual", "acquired")
    local = (local_lat, 10.0, None, None, "manual", "acquired")
    remote = (60.0000008, 10.0, None, None, "manual", "acquired")
    row = Row(local={u: None for u in UNITS} | {"point": local},
              base={u: None for u in UNITS} | {"point": base})
    cloud = {u: None for u in UNITS} | {"point": remote}

    row, cloud = sync_round(row, cloud)

    assert row.local["point"] == remote, "no intent: the cloud's point is taken exactly"
    assert not row.pending
    assert classify(row, cloud)["point"].kind == "unchanged"


def test_narrowing_needs_the_users_visibility_edit():
    """C1 #5: a narrower local value is evidence of nothing without an intent."""
    row, cloud = _synced(visibility="public")
    row.local["visibility"] = "private"              # not a user edit (no intent)

    row, cloud = sync_round(row, cloud)

    assert cloud["visibility"] == "public"
    assert row.local["visibility"] == "public"


def test_a_narrowing_goes_through_a_review_alone():
    row, cloud = _synced(visibility="public", notes="A")
    row = user_edit(row, "notes", "desktop note")
    row = user_edit(row, "visibility", "private")
    cloud = {**cloud, "notes": "web note"}           # a notes conflict opens a review

    row, cloud = sync_round(row, cloud)

    assert cloud["visibility"] == "private", "narrowed despite the review"
    assert cloud["notes"] == "web note", "the conflict is not pushed over"
    assert "notes" in row.review


def test_a_narrowing_never_overrides_a_concurrent_cloud_audience():
    row, cloud = _synced(visibility="public")
    row = user_edit(row, "visibility", "private")
    cloud = {**cloud, "visibility": "friends"}

    row, cloud = sync_round(row, cloud)

    assert cloud["visibility"] == "friends"
    assert "visibility" in row.review


def test_a_widening_intent_against_a_narrower_cloud_is_a_conflict():
    row, cloud = _synced(visibility="public")
    row = user_edit(row, "visibility", "friends")
    cloud = {**cloud, "visibility": "private"}

    row, cloud = sync_round(row, cloud)

    assert cloud["visibility"] == "private", "never widened implicitly"
    assert "visibility" in row.review


def test_a_reduced_save_after_a_refusal_never_overwrites_a_newer_web_edit():
    """D1 #9: the follow-up is classified against the current row."""
    row, cloud = _synced(notes="A", identity=IDENTITY_A)
    row = user_edit(row, "notes", "B")
    row = user_edit(row, "identity", IDENTITY_B)
    decisions = classify(row, cloud)
    row = begin_send(row, decisions, payload(row, cloud, decisions))
    # refused, answer lost; the web edits the notes meanwhile
    cloud = {**cloud, "notes": "C"}

    decisions = classify(row, cloud)

    assert decisions["notes"].kind == "conflict"
    assert "notes" not in payload(row, cloud, decisions)


# ── Acknowledgement against a live row ──────────────────────────────────────

def test_an_older_acknowledgement_never_consumes_a_newer_intent():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    decisions = classify(row, cloud)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    row = user_edit(row, "notes", "C")
    cloud = {**cloud, **sent}

    row = acknowledge(row, decisions, sent, cloud, review=False)

    assert row.base["notes"] == "B"
    assert row.local["notes"] == "C" and row.intents["notes"].value == "C"
    row, cloud = sync_round(row, cloud)
    assert cloud["notes"] == "C" and not row.pending


def test_a_cloud_value_is_never_applied_over_an_edit_made_during_the_pull():
    row, cloud = _synced(notes="A")
    cloud = {**cloud, "notes": "web"}
    decisions = classify(row, cloud)
    row = user_edit(row, "notes", "desktop")         # made after classification

    row = acknowledge(row, decisions, {}, cloud, review=False)

    assert row.local["notes"] == "desktop"
    assert row.base["notes"] == "A", "the base stays: a real two-sided change"
    assert classify(row, cloud)["notes"].kind == "conflict"


# ── Exhaustive invariants for a scalar unit ─────────────────────────────────

VALUES = ("A", "B", "C")


def _scenarios():
    for base, local, remote in itertools.product(VALUES, repeat=3):
        for has_intent in (False, True):
            if not has_intent and local != base:
                continue                 # no intent means no local change (spec §6)
            for presend in (None, *VALUES):
                if presend is not None and not has_intent:
                    continue
                yield base, local, remote, has_intent, presend


@pytest.mark.parametrize("base,local,remote,has_intent,presend", list(_scenarios()))
def test_scalar_invariants(base, local, remote, has_intent, presend):
    row = Row(local={u: None for u in UNITS} | {"notes": base},
              base={u: None for u in UNITS} | {"notes": base})
    if has_intent:
        row = user_edit(row, "notes", local)
    if presend is not None:
        row.presend["notes"] = (0, presend)
    cloud = {u: None for u in UNITS} | {"notes": remote}

    decision = classify(row, cloud)["notes"]
    effective_base = presend if presend is not None and remote == presend else base

    # Classification.
    if decision.kind == "apply_remote":
        assert not has_intent
    if has_intent:
        assert decision.kind in {"send", "shared_same", "conflict"}
    if decision.kind == "send":
        assert remote == effective_base

    # One round with no interference.
    after, cloud_after = sync_round(row, cloud)
    if has_intent:
        kept = (
            cloud_after["notes"] == local and after.local["notes"] == local
            and "notes" not in after.intents
        ) or ("notes" in after.review and after.local["notes"] == local)
        assert kept, "a user edit is either in the cloud or held for review"
        if remote not in (effective_base, local):
            assert cloud_after["notes"] == remote, "a concurrent cloud value is never overwritten"
    else:
        assert after.local["notes"] == cloud_after["notes"] == remote
        assert not after.pending


@pytest.mark.parametrize("base,local,remote,has_intent,presend", list(_scenarios()))
def test_scalar_lost_answer_then_quiet_rounds_converge_or_review(base, local, remote, has_intent, presend):
    row = Row(local={u: None for u in UNITS} | {"notes": base},
              base={u: None for u in UNITS} | {"notes": base})
    if has_intent:
        row = user_edit(row, "notes", local)
    if presend is not None:
        row.presend["notes"] = (0, presend)
    cloud = {u: None for u in UNITS} | {"notes": remote}

    row, cloud = sync_round(row, cloud, lose_answer=True)
    for _ in range(3):
        row, cloud = sync_round(row, cloud)

    assert ("notes" in row.review) or (row.local["notes"] == cloud["notes"] and not row.pending)


def test_merge_equality_is_the_wire_equality_for_dates():
    assert merge_eq("date", "2026-12-14 15:20:00", "2026-12-14")
    assert not merge_eq("date", "2026-12-14", "2026-12-15")


def test_under_review_follows_any_conflict():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    cloud = {**cloud, "notes": "C"}
    assert under_review(row, classify(row, cloud))
