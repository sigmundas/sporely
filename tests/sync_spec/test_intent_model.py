"""The reference model of per-unit edit intents (spec revision 5.2).

Spec: ``docs/plans/active/2026-12-14-sync-intent-spec.md``. Named tests pin
the open findings (D0 §13/§14) and every trace from the Codex challenges of
revisions 5, 5.1 and 5.2; each trace was reproduced on the model it was
found in before it was fixed. The scalar enumeration checks the exact
decision, the outcome (cloud, local, base, intents, attempt, review, held)
and a later edit for every small state; mutation tests prove that the
decision and outcome checks each reject a wrong classifier, and that the
outcome check rejects a wrong acknowledgement.
"""
from __future__ import annotations

import itertools

import pytest

from tests.sync_spec import intent_model as model
from tests.sync_spec.intent_model import (
    NOT_READ,
    SETTLE_AFTER,
    UNITS,
    UNKNOWN,
    Row,
    Stale,
    acknowledge,
    apply_lossless,
    begin_send,
    classify,
    merge_eq,
    migrate,
    resolve,
    server_write,
    settle_attempt_read_only,
    sync_round,
    user_edit,
)

IDENTITY_A = ("Amanita", "muscaria", "fluesopp", 101, "sporely_v2", None, None, None, None)
IDENTITY_B = ("Boletus", "edulis", "steinsopp", 202, "sporely_v2", None, None, None, None)
IDENTITY_C = ("Cantharellus", "cibarius", "kantarell", 303, "sporely_v2", None, None, None, None)
POINT_P = (60.10, 10.20, None, None, "manual", "acquired")
POINT_Q = (60.50, 10.60, None, None, "manual", "acquired")
POINT_C = (61.00, 11.00, None, None, "manual", "acquired")
PHONE_POINT = (60.10, 10.20, 120.0, 8.0, "device_gps", "acquired")
CLEAR = (None, None)


def _synced(**values) -> tuple[Row, dict]:
    state = {unit: None for unit in UNITS} | values
    local = {unit: model.projection(unit, value) for unit, value in state.items()}
    return Row(local=local, base=dict(state)), dict(state)


def _quiet(row, cloud, rounds=4, classifier=classify):
    for _ in range(rounds):
        row, cloud = sync_round(row, cloud, classifier=classifier)
    return row, cloud


def _resolve(row, unit, choice):
    """A resolution from a dialog that shows the row's current review."""
    return resolve(row, unit, choice, shown_local=row.local[unit], shown=row.review[unit])


def _write(cloud, cls):
    """The server's answer to a classification's save, read unchanged since."""
    return server_write(cloud, cls.payload, expected=cls.read)[0]


def _send(row, cloud):
    """Classify and record the attempt; returns the frozen classification."""
    cls = classify(row, cloud)
    return begin_send(row, cls), cls


# ── Lost answers and ambiguous outcomes (spec §3.3; Codex rev 5 #1) ─────────

def test_a_same_field_revert_after_a_lost_answer_goes_to_review_then_resolves():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    row, cloud = sync_round(row, cloud, lose_answer=True)   # the server holds B
    row = user_edit(row, "notes", "A")                      # the user reverts

    row, cloud = sync_round(row, cloud)

    assert cloud["notes"] == "B" and row.local["notes"] == "A" and row.attempt is None
    assert row.review["notes"].remote == "B", "the outcome is unknown before D3: the user decides"
    row = _resolve(row, "notes", "local")
    row, cloud = _quiet(row, cloud)
    assert cloud["notes"] == row.local["notes"] == "A" and not row.pending


def test_a_web_revert_after_a_lost_answer_is_never_republished():
    row, cloud = _synced(visibility="private")
    row = user_edit(row, "visibility", "public")
    row, cloud = sync_round(row, cloud, lose_answer=True)
    cloud = {**cloud, "visibility": "private"}               # the web makes it private again

    row, cloud = _quiet(row, cloud)

    assert cloud["visibility"] == "private"
    assert "visibility" in row.review


def test_a_crash_before_dispatch_never_makes_a_web_choice_look_agreed():
    row, cloud = _synced(visibility="public")
    row = user_edit(row, "visibility", "friends")
    row, cloud = sync_round(row, cloud, crash_before_dispatch=True)
    row = user_edit(row, "visibility", "public")             # superseded
    cloud = {**cloud, "visibility": "friends"}               # the web chose friends itself

    row, cloud = _quiet(row, cloud)

    assert cloud["visibility"] == "friends"
    assert "visibility" in row.review


def test_a_lost_answer_that_converged_settles_without_review():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    row, cloud = sync_round(row, cloud, lose_answer=True)

    row, cloud = sync_round(row, cloud)

    assert cloud["notes"] == row.local["notes"] == "B" and not row.pending


# ── Rev 5.1 #3: a pre-D3 write can land after recovery ─────────────────────

def test_an_attempt_is_not_settled_while_its_request_could_still_commit():
    """Rev 5.1 #3. Early settlement, then the late write, lost the user's choice."""
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    row, cls = _send(row, cloud)                             # dispatched at t=0; no answer yet

    early, _ = sync_round(row, cloud, now=SETTLE_AFTER / 2)
    assert model.snapshot(early) == model.snapshot(row), "the row waits for the deadline"
    assert not early.review, "nothing for the user to resolve yet"

    cloud = _write(cloud, cls)                               # the late commit, inside the window
    stale_read = dict(cloud)
    assert model.snapshot(settle_attempt_read_only(early, stale_read, read_started_at=SETTLE_AFTER / 2)) \
        == model.snapshot(early), "only a read that started after the deadline settles"
    row, cloud = sync_round(early, cloud, now=SETTLE_AFTER)

    assert cloud["notes"] == row.local["notes"] == "B" and not row.pending


def test_a_pending_attempt_blocks_every_other_save_of_the_row():
    row, cloud = _synced(notes="A", habitat="oak")
    row = user_edit(row, "notes", "B")
    row, _cls = _send(row, cloud)
    row = user_edit(row, "habitat", "birch")

    assert classify(row, cloud).waiting
    with pytest.raises(AssertionError):
        begin_send(row, classify(row, cloud))


# ── Acknowledgement evidence and guards (Codex rev 5 #2, #6; 5.1 #1, #2) ────

def test_a_partial_answer_never_touches_units_it_does_not_cover():
    row, cloud = _synced(notes="A", habitat="oak", date="2026-12-14")
    row = user_edit(row, "notes", "B")
    row, cloud = sync_round(row, cloud, evidence="sent")

    assert row.local["habitat"] == "oak" and row.base["habitat"] == "oak"
    assert row.local["date"] == "2026-12-14" and "notes" not in row.intents
    assert row.pending and "habitat" in row.held, "a full read must still cover them"
    row, cloud = sync_round(row, cloud)
    assert not row.pending


def test_an_answer_that_misses_a_sent_unit_keeps_the_attempt():
    """Rev 5.2 round 1 #4: evidence for one sent unit retired the whole attempt."""
    row, cloud = _synced(visibility="private", notes="A")
    row = user_edit(user_edit(row, "visibility", "public"), "notes", "B")
    row, cls = _send(row, cloud)
    cloud = _write(cloud, cls)

    before = model.snapshot(row)
    row = acknowledge(row, cls, {"notes": "B"}, {"notes"}, row.attempt.attempt_id)
    assert model.snapshot(row) == before

    cloud = {**cloud, "visibility": "private"}               # the web makes it private again
    row, cloud = _quiet(row, cloud)
    assert cloud["visibility"] == "private" and "visibility" in row.review


def test_a_sent_only_answer_holds_what_it_cannot_see():
    """Rev 5.2 round 1 #11: the region the server cleared and a cloud change
    seen at classification were forgotten by a sent-only answer."""
    row, cloud = _synced(point=POINT_P, geography="NO", region="3401", habitat="oak")
    row = user_edit(row, "geography", "SE")
    row, cloud = sync_round(row, {**cloud, "habitat": "birch"}, evidence="sent")

    assert cloud["region"] is None and row.local["region"] == "3401" and row.pending
    row, cloud = _quiet(row, cloud)
    assert row.local["region"] is None and row.local["habitat"] == "birch" and not row.pending


@pytest.mark.parametrize("unit,initial,target,web", [
    ("visibility", {"visibility": "public"}, "friends", {"visibility": "private"}),
    ("assessment", {"identity": IDENTITY_A, "assessment": CLEAR}, ("VU", "{}"), {"identity": IDENTITY_B}),
    ("geography", {"point": POINT_P, "geography": "NO"}, "SE", {"point": POINT_Q, "geography": "DK"}),
    ("notes", {"notes": "A", "habitat": "oak"}, "B", {"habitat": "birch"}),
])
def test_a_web_write_between_the_read_and_the_save_refuses_the_save(unit, initial, target, web):
    """Rev 5.2 round 1 #2: the save carries the read as its precondition."""
    row, cloud = _synced(**initial)
    row = user_edit(row, unit, target)
    row, cls = _send(row, cloud)
    cloud = {**cloud, **web}

    after, refused = server_write(cloud, cls.payload, expected=cls.read)
    assert refused and after == cloud

    row, cloud = _quiet(row, cloud)
    assert cloud[unit] == {**initial, **web}.get(unit) and row.pending


def test_a_stale_answer_is_ignored():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    row, cls = _send(row, cloud)

    before = model.snapshot(row)
    row = acknowledge(row, cls, _write(cloud, cls), set(UNITS), row.attempt.attempt_id + 999)

    assert model.snapshot(row) == before


def test_only_one_save_is_outstanding():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    cls = classify(row, cloud)
    row = begin_send(row, cls)
    with pytest.raises(AssertionError):
        begin_send(row, cls)


def test_an_older_acknowledgement_never_consumes_a_newer_intent():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    row, cls = _send(row, cloud)
    row = user_edit(row, "notes", "C")
    answer = _write(cloud, cls)

    row = acknowledge(row, cls, answer, set(UNITS), row.attempt.attempt_id)

    assert row.base["notes"] == "B" and row.local["notes"] == "C"
    row, cloud = _quiet(row, answer)
    assert cloud["notes"] == "C" and not row.pending


def test_an_edit_between_classification_and_the_pre_send_record_is_never_sent_or_consumed():
    """Rev 5.1 #2 (begin_send took the intent ids from the row) and rev 5.2
    round 1 #3 (a superseded widening was still dispatched)."""
    row, cloud = _synced(visibility="private")
    row = user_edit(row, "visibility", "public")
    cls = classify(row, cloud)
    row = user_edit(row, "visibility", "private")            # the user changes their mind

    with pytest.raises(Stale):
        begin_send(row, cls)
    row, cloud = _quiet(row, cloud)
    assert cloud["visibility"] == "private" and not row.pending


def test_a_cloud_value_is_never_applied_over_an_edit_made_during_the_pull():
    row, cloud = _synced(notes="A")
    cloud = {**cloud, "notes": "web"}
    cls = classify(row, cloud)
    row = user_edit(row, "notes", "desktop")

    row = acknowledge(row, cls, cloud, set(UNITS))

    assert row.local["notes"] == "desktop" and row.base["notes"] == "A"
    assert classify(row, cloud).decisions["notes"].kind == "conflict"


def test_a_delayed_pull_acknowledgement_is_ignored():
    """Rev 5.1 #1: an unguarded pull acknowledgement lowered the base under a
    live intent, and the narrowing then widened the web's private choice."""
    row, cloud = _synced(visibility="private")
    first = classify(row, cloud)
    cloud = {**cloud, "visibility": "public"}
    second = classify(row, cloud)
    row = acknowledge(row, second, cloud, set(UNITS))        # public is installed
    row = user_edit(row, "visibility", "friends")
    cloud = {**cloud, "visibility": "private"}               # the web makes it private

    before = model.snapshot(row)
    row = acknowledge(row, first, first.read, set(UNITS))    # the older pull answers last
    assert model.snapshot(row) == before

    row, cloud = _quiet(row, cloud)
    assert cloud["visibility"] == "private" and "visibility" in row.review


def test_out_of_order_classifications_acknowledge_only_the_first():
    row, cloud = _synced(notes="A", habitat="oak")
    first = classify(row, cloud)
    cloud = {**cloud, "habitat": "birch"}
    second = classify(row, cloud)

    row = acknowledge(row, second, cloud, set(UNITS))
    after_second = model.snapshot(row)
    row = acknowledge(row, first, first.read, set(UNITS))

    assert model.snapshot(row) == after_second and row.local["habitat"] == "birch"


def test_a_pull_acknowledgement_is_ignored_while_an_attempt_is_outstanding():
    row, cloud = _synced(notes="A", habitat="oak")
    pull = classify(row, {**cloud, "habitat": "birch"})
    row = user_edit(row, "notes", "B")
    row, _cls = _send(row, cloud)

    before = model.snapshot(row)
    row = acknowledge(row, pull, pull.read, set(UNITS))

    assert model.snapshot(row) == before


def test_an_older_acknowledgement_never_clears_a_newer_review():
    """Rev 5.2 round 1 #1: a stale editor's review was removed by an older
    shared_same acknowledgement, and the next sync widened private to friends."""
    row, cloud = _synced(visibility="public")
    row = user_edit(row, "visibility", "private")
    cloud = {**cloud, "visibility": "private"}
    cls = classify(row, cloud)
    row = user_edit(row, "visibility", "friends", seen={"visibility": "public"})
    assert row.review["visibility"].remote is NOT_READ

    row = acknowledge(row, cls, cloud, set(UNITS))
    row, cloud = _quiet(row, cloud)

    assert cloud["visibility"] == "private" and "visibility" in row.review


def test_a_classification_is_not_recorded_after_the_base_moved():
    row, cloud = _synced(notes="A", habitat="oak")
    row = user_edit(row, "notes", "B")
    stale = classify(row, cloud)
    row, cloud = sync_round(row, cloud)                      # another round answered first
    assert cloud["notes"] == "B"

    with pytest.raises(Stale):
        begin_send(row, stale)


# ── Rev 5.1 #4: dependencies against the value the save installs ───────────

def test_an_assessment_edit_for_a_replaced_taxon_goes_to_review():
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "assessment", ("VU", '{"NO": "VU"}'))
    cloud = {**cloud, "identity": IDENTITY_B}

    row, cloud = _quiet(row, cloud)

    assert cloud["assessment"] == CLEAR and "assessment" in row.review


def test_an_editor_left_open_across_a_pull_records_the_taxon_it_showed():
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    cloud = {**cloud, "identity": IDENTITY_B}
    row, cloud = sync_round(row, cloud)                       # the pull installs B locally
    row = user_edit(row, "assessment", ("VU", "{}"), seen={"identity": IDENTITY_A})

    row, cloud = _quiet(row, cloud)

    assert cloud["assessment"] == CLEAR and "assessment" in row.review


def test_an_assessment_decided_for_the_old_taxon_never_travels_with_the_new_one():
    """Rev 5.1 #4: the companion check compared the context with the remote
    taxon, which still was the old one."""
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "identity", IDENTITY_B, companions={"assessment": CLEAR})
    row = user_edit(row, "assessment", ("VU", "{}"), seen={"identity": IDENTITY_A})   # a stale editor

    row, cloud = _quiet(row, cloud)

    assert cloud["identity"] == IDENTITY_A and cloud["assessment"] == CLEAR
    assert "assessment" in row.review


def test_a_new_taxon_never_carries_an_assessment_made_for_the_old_one():
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "assessment", ("VU", "{}"))
    row = user_edit(row, "identity", IDENTITY_B)             # no companion assessment

    row, cloud = _quiet(row, cloud)

    assert cloud["assessment"] == CLEAR, "never sent beside the new taxon"
    assert cloud["identity"] == IDENTITY_A, "held with it: no writes beside manual work"
    assert "assessment" in row.review

    row = _resolve(row, "assessment", "remote")             # drop the old taxon's assessment
    row, cloud = _quiet(row, cloud)
    assert cloud["identity"] == IDENTITY_B and cloud["assessment"] == CLEAR
    assert not row.pending


def test_a_taxon_replacement_clears_the_assessment_by_default():
    """Rev 5.1 #4: a replacement without the assessment is refused by D0 §4.4."""
    row, cloud = _synced(identity=IDENTITY_A, assessment=("VU", "{}"))
    row = user_edit(row, "identity", IDENTITY_B)

    assert classify(row, cloud).payload == {"identity": IDENTITY_B, "assessment": CLEAR}
    row, cloud = _quiet(row, cloud)

    assert cloud["identity"] == IDENTITY_B and cloud["assessment"] == CLEAR
    assert row.local["assessment"] == CLEAR and not row.pending


def test_the_server_refuses_a_replacement_without_an_assessment():
    before = {"identity": IDENTITY_A, "assessment": CLEAR}
    _cloud, refused = server_write(before, {"identity": IDENTITY_B}, expected=before)
    assert refused


def test_an_identity_and_its_assessment_travel_together():
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "identity", IDENTITY_B, companions={"assessment": ("LC", "{}")})

    row, cloud = _quiet(row, cloud)

    assert cloud["identity"] == IDENTITY_B and cloud["assessment"] == ("LC", "{}")
    assert not row.pending


def test_an_assessment_on_an_unchanged_taxon_is_sent_alone():
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "assessment", ("NT", "{}"))

    assert classify(row, cloud).payload == {"assessment": ("NT", "{}")}


def test_a_move_keeps_its_explicit_country_even_when_it_equals_the_old_one():
    row, cloud = _synced(point=POINT_P, geography="NO", region="3401")
    row = user_edit(row, "point", POINT_Q, companions={"geography": "NO"})

    row, cloud = _quiet(row, cloud)

    assert cloud["point"] == POINT_Q and cloud["geography"] == "NO" and cloud["region"] is None
    assert not row.pending


def test_a_move_without_a_country_clears_it():
    row, cloud = _synced(point=POINT_P, geography="NO", region="3401")
    row = user_edit(row, "point", POINT_Q)

    row, cloud = _quiet(row, cloud)

    assert cloud["geography"] is None and cloud["region"] is None
    assert row.local["geography"] is None and row.local["region"] is None and not row.pending


def test_a_country_for_a_moved_point_goes_to_review():
    row, cloud = _synced(point=POINT_P, geography="NO")
    row = user_edit(row, "geography", "SE")
    cloud = {**cloud, "point": POINT_Q, "geography": None}

    row, cloud = _quiet(row, cloud)

    assert cloud["geography"] is None and "geography" in row.review


def test_a_dependency_edit_before_the_pre_send_record_forces_a_new_classification():
    row, cloud = _synced(point=POINT_P, geography="NO")
    row = user_edit(row, "point", POINT_Q, companions={"geography": "SE"})
    cls = classify(row, cloud)
    row = user_edit(row, "point", POINT_C)                    # before the record

    with pytest.raises(Stale):
        begin_send(row, cls)
    row, cloud = _quiet(row, cloud)
    assert "geography" in row.review and cloud["point"] == POINT_P, (
        "the country decided for Q is never sent beside C"
    )


def test_a_dependency_edit_after_the_pre_send_record_never_settles_the_old_country_beside_it():
    row, cloud = _synced(point=POINT_P, geography="NO")
    row = user_edit(row, "point", POINT_Q, companions={"geography": "SE"})
    row, cls = _send(row, cloud)
    row = user_edit(row, "point", POINT_C)                    # before the answer
    answer = _write(cloud, cls)
    row = acknowledge(row, cls, answer, set(UNITS), row.attempt.attempt_id)

    row, cloud = _quiet(row, answer)

    assert cloud["point"] == POINT_C and cloud["geography"] is None and not row.pending


def test_a_dependency_edit_after_a_lost_answer_reviews_the_old_country():
    row, cloud = _synced(point=POINT_P, geography="NO")
    row = user_edit(row, "point", POINT_Q, companions={"geography": "SE"})
    row, cloud = sync_round(row, cloud, lose_answer=True)    # Q and SE landed
    row = user_edit(row, "geography", "DK", seen={"point": POINT_Q})
    row = user_edit(row, "point", POINT_C)

    row, cloud = _quiet(row, cloud)

    assert cloud["point"] == POINT_Q and cloud["geography"] == "SE"
    assert {"point", "geography"} <= set(row.review)


def test_a_country_edit_on_a_phone_point_is_not_a_dependency_move():
    row, cloud = _synced(point=PHONE_POINT, geography=None)
    row = user_edit(row, "geography", "NO")

    row, cloud = _quiet(row, cloud)

    assert cloud["geography"] == "NO" and cloud["point"] == PHONE_POINT and not row.pending


def test_a_provenance_change_never_makes_a_country_conflict():
    """A country is decided for coordinates, not for the provenance pair."""
    row, cloud = _synced(point=POINT_P, geography=None)
    row = user_edit(row, "geography", "NO")
    cloud = {**cloud, "point": (60.10, 10.20, None, None, "manual", "estimated")}   # the web's pair edit

    row, cloud = _quiet(row, cloud)

    assert cloud["geography"] == "NO" and not row.pending


def test_a_sent_only_answer_settles_the_sent_unit_without_a_dependency_review():
    """Rev 5.1 missing transition: a pre-D3 answer covers only the sent
    units; a dependency it omits is not a move."""
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "assessment", ("VU", "{}"))
    row, cls = _send(row, cloud)
    cloud = _write(cloud, cls)

    row = acknowledge(row, cls, {"assessment": cloud["assessment"]}, {"assessment"}, row.attempt.attempt_id)

    assert not row.review and not row.intents and row.attempt is None


def test_region_is_never_sent():
    with pytest.raises(ValueError):
        user_edit(_synced()[0], "region", "3401")


# ── Rev 5.1 #5: companions, review and narrowing ────────────────────────────

def test_a_converged_unit_leaves_review_while_another_still_conflicts():
    """Rev 5.2 round 1 #7: the notes review kept offering an obsolete cloud value."""
    row, cloud = _synced(notes="A", habitat="oak")
    row = user_edit(user_edit(row, "notes", "B"), "habitat", "pine")
    row, cloud = sync_round(row, {**cloud, "notes": "C", "habitat": "birch"})
    row, cloud = sync_round(row, {**cloud, "notes": "B"})     # the web agrees on notes

    assert "notes" not in row.review and "habitat" in row.review
    row = _resolve(row, "habitat", "remote")
    row, cloud = _quiet(row, cloud)
    assert row.local["notes"] == cloud["notes"] == "B" and not row.pending


def test_a_review_never_consumes_a_companion_before_its_parent_moves():
    """Rev 5.1 #5: the companion country was consumed under review, and the
    move later landed without it."""
    row, cloud = _synced(point=POINT_P, geography="NO", notes="A")
    row = user_edit(row, "point", POINT_Q, companions={"geography": "NO"})
    row = user_edit(row, "notes", "desktop")
    cloud = {**cloud, "notes": "web"}

    row, cloud = sync_round(row, cloud)
    assert "geography" in row.intents and "point" in row.intents

    row = _resolve(row, "notes", "remote")
    row, cloud = _quiet(row, cloud)

    assert cloud["point"] == POINT_Q and cloud["geography"] == "NO" and not row.pending


def test_a_conflict_is_recorded_before_the_narrowing_is_dispatched():
    """Rev 5.1 #5: the conflict reached review only with the answer."""
    row, cloud = _synced(visibility="public", notes="A")
    row = user_edit(row, "notes", "desktop")
    row = user_edit(row, "visibility", "private")
    cloud = {**cloud, "notes": "web"}

    row, cloud = sync_round(row, cloud, lose_answer=True)
    assert row.review["notes"].remote == "web", "durable before dispatch"

    cloud = {**cloud, "notes": "A"}                           # the web returns to the base
    row, cloud = _quiet(row, cloud)

    assert cloud["visibility"] == "private" and cloud["notes"] == "A"
    assert "notes" in row.review and "visibility" not in row.intents


def test_a_narrowing_goes_through_a_review_alone():
    row, cloud = _synced(visibility="public", notes="A", identity=IDENTITY_A)
    row = user_edit(row, "notes", "desktop note")
    row = user_edit(row, "identity", IDENTITY_B, companions={"assessment": CLEAR})
    row = user_edit(row, "visibility", "private")
    cloud = {**cloud, "notes": "web note", "habitat": "birch"}

    row, cloud = sync_round(row, cloud)

    assert cloud["visibility"] == "private"
    assert cloud["notes"] == "web note" and cloud["identity"] == IDENTITY_A, "only visibility"
    assert "assessment" not in row.review and {"identity", "assessment"} <= set(row.intents)
    assert row.local["habitat"] is None and "habitat" in row.held, "held, and the row stays pending"


def test_a_narrowing_never_overrides_a_concurrent_cloud_audience():
    row, cloud = _synced(visibility="public")
    row = user_edit(row, "visibility", "private")
    cloud = {**cloud, "visibility": "friends"}

    row, cloud = _quiet(row, cloud)

    assert cloud["visibility"] == "friends" and "visibility" in row.review


def test_an_ambiguous_narrowing_under_review_is_not_resent():
    row, cloud = _synced(visibility="public", notes="A")
    row = user_edit(row, "visibility", "friends")
    row, cloud = sync_round(row, cloud, lose_answer=True)     # friends landed, answer lost
    row = user_edit(row, "visibility", "private")
    row = user_edit(row, "notes", "desktop")
    cloud = {**cloud, "notes": "web"}

    row, cloud = sync_round(row, cloud)

    assert cloud["visibility"] == "friends", "the cloud audience moved from the base: held"


def test_a_widening_intent_against_a_narrower_cloud_is_a_conflict():
    row, cloud = _synced(visibility="public")
    row = user_edit(row, "visibility", "friends")
    cloud = {**cloud, "visibility": "private"}

    row, cloud = _quiet(row, cloud)

    assert cloud["visibility"] == "private" and "visibility" in row.review


# ── Review lifecycle (Codex rev 5 #5; rev 5.1 #7) ───────────────────────────

def test_a_review_clears_when_both_sides_converge():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    cloud = {**cloud, "notes": "C"}
    row, cloud = sync_round(row, cloud)
    assert "notes" in row.review
    cloud = {**cloud, "notes": "B"}                          # the web chooses B too

    row, cloud = _quiet(row, cloud)

    assert not row.pending


def test_a_cloud_only_change_held_by_a_review_keeps_the_row_pending_and_lands_after_the_choice():
    """Rev 5.1 missing transition: the held habitat left the row clean."""
    row, cloud = _synced(notes="A", habitat="oak")
    row = user_edit(row, "notes", "B")
    cloud = {**cloud, "notes": "C", "habitat": "birch"}
    row, cloud = sync_round(row, cloud)
    assert row.local["habitat"] == "oak", "held while the review is open (rule 7.1.6)"
    assert row.held == {"habitat"}, "the held cloud value keeps the row pending by itself"

    row = _resolve(row, "notes", "remote")
    row, cloud = _quiet(row, cloud)

    assert row.local["habitat"] == "birch" and row.local["notes"] == "C" and not row.pending


def test_an_editor_left_open_across_a_pull_never_overwrites_the_value_it_did_not_show():
    """Rev 5.1 #7: the pull installed C under the open editor."""
    row, cloud = _synced(notes="A")
    cloud = {**cloud, "notes": "C"}
    row, cloud = sync_round(row, cloud)
    row = user_edit(row, "notes", "B", seen={"notes": "A"})

    row, cloud = _quiet(row, cloud)

    assert cloud["notes"] == "C" and "notes" in row.review
    assert row.review["notes"].remote == "C"


def test_a_stale_review_dialog_is_rejected():
    """Rev 5.1 #7: a resolution read the cloud's current value, which the
    dialog never showed."""
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    cloud = {**cloud, "notes": "C"}
    row, cloud = sync_round(row, cloud)
    shown = row.review["notes"]
    cloud = {**cloud, "notes": "D"}
    row, cloud = sync_round(row, cloud)                      # the review now shows D

    with pytest.raises(Stale):
        resolve(row, "notes", "local", shown_local="B", shown=shown)
    with pytest.raises(Stale):
        resolve(row, "notes", "local", shown_local="other", shown=row.review["notes"])

    row = resolve(row, "notes", "local", shown_local="B", shown=row.review["notes"])
    row, cloud = _quiet(row, cloud)
    assert cloud["notes"] == "B" and not row.pending


def test_a_dialog_that_showed_another_taxon_cannot_resolve_the_assessment():
    """Rev 5.2 round 1 #5: only the review's dependency changed."""
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "assessment", ("VU", "{}"))
    row, cloud = sync_round(row, {**cloud, "identity": IDENTITY_B})
    shown = row.review["assessment"]
    row, cloud = sync_round(row, {**cloud, "identity": IDENTITY_C})

    with pytest.raises(Stale):
        resolve(row, "assessment", "local", shown_local=("VU", "{}"), shown=shown)


def test_choosing_the_cloud_assessment_keeps_it_beside_the_new_taxon():
    """Rev 5.2 round 1 #6: the replacement default cleared the chosen value."""
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "identity", IDENTITY_B, companions={"assessment": ("VU", "{}")})
    row, cloud = sync_round(row, {**cloud, "assessment": ("EN", "{}")})
    assert row.review["assessment"].dependencies == (("identity", IDENTITY_B),)

    row = _resolve(row, "assessment", "remote")
    row, cloud = _quiet(row, cloud)

    assert cloud["identity"] == IDENTITY_B and cloud["assessment"] == ("EN", "{}") and not row.pending


def test_a_review_cannot_be_resolved_while_an_attempt_is_outstanding():
    """Rev 5.2 round 1 #14: the resolution made the narrowing's answer stale."""
    row, cloud = _synced(notes="A", visibility="public")
    row = user_edit(user_edit(row, "notes", "B"), "visibility", "friends")
    row, cls = _send(row, {**cloud, "notes": "C"})
    assert cls.payload == {"visibility": "friends"} and "notes" in row.review

    with pytest.raises(Stale):
        _resolve(row, "notes", "remote")


def test_a_resolution_against_a_cloud_value_that_moved_again_conflicts_again():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    cloud = {**cloud, "notes": "C"}
    row, cloud = sync_round(row, cloud)
    row = _resolve(row, "notes", "local")                     # the user keeps B over C
    cloud = {**cloud, "notes": "D"}                          # the web moves on before the next sync

    row, cloud = _quiet(row, cloud)

    assert cloud["notes"] == "D" and row.review["notes"].remote == "D"


def test_a_review_without_a_read_cloud_value_cannot_be_resolved():
    row = migrate({u: None for u in UNITS} | {"notes": "local"}, {u: None for u in UNITS})
    assert row.review["notes"].remote is NOT_READ
    with pytest.raises(Stale):
        _resolve(row, "notes", "local")


def test_a_companion_written_from_a_stale_value_goes_to_review():
    """Rev 5.2 round 1 #8: a companion bypassed the stale-editor guard."""
    row, cloud = _synced(point=POINT_P, geography="NO")
    seen = dict(row.local)
    row, cloud = sync_round(row, {**cloud, "geography": "DK"})   # the pull installs DK under the dialog
    row = user_edit(row, "point", POINT_P[:4] + ("manual", "estimated"), seen=seen,
                    companions={"geography": "SE"})

    row, cloud = _quiet(row, cloud)

    assert cloud["geography"] == "DK" and "geography" in row.review


def test_resolving_a_dependent_locally_binds_it_to_the_taxon_the_dialog_showed():
    row, cloud = _synced(identity=IDENTITY_A, assessment=CLEAR)
    row = user_edit(row, "assessment", ("VU", "{}"))
    cloud = {**cloud, "identity": IDENTITY_B}
    row, cloud = sync_round(row, cloud)
    assert row.review["assessment"].dependencies == (("identity", IDENTITY_B),)

    row = _resolve(row, "assessment", "local")                # VU holds for Boletus edulis
    row, cloud = _quiet(row, cloud)

    assert cloud["identity"] == IDENTITY_B and cloud["assessment"] == ("VU", "{}") and not row.pending


# ── Rev 5.1 #6: the point unit ──────────────────────────────────────────────

def test_a_provenance_edit_keeps_the_phone_altitude_and_accuracy():
    """Rev 5.1 #6: the pair edit replaced the point and erased the phone's measurements."""
    row, cloud = _synced(point=PHONE_POINT, geography="NO", region="3401")
    row = user_edit(row, "point", (60.10, 10.20, None, None, "manual", "acquired"))

    assert classify(row, cloud).payload == {"point": ("annotate", (60.10, 10.20), ("manual", "acquired"))}
    row, cloud = _quiet(row, cloud)

    assert cloud["point"] == (60.10, 10.20, 120.0, 8.0, "manual", "acquired")
    assert cloud["geography"] == "NO" and cloud["region"] == "3401" and not row.pending


def test_an_annotation_for_a_moved_point_is_refused_and_reviewed():
    row, cloud = _synced(point=PHONE_POINT)
    row = user_edit(row, "point", (60.10, 10.20, None, None, "manual", "acquired"))
    cls = classify(row, cloud)
    row = begin_send(row, cls)
    moved = {**cloud, "point": POINT_Q}                       # the web moved it before the write

    for expected in (cls.read, moved):                        # the row version, and annotate's own binding
        after, refused = server_write(moved, cls.payload, expected=expected)
        assert refused and after == moved

    row, moved = _quiet(row, moved)
    assert moved["point"] == POINT_Q and "point" in row.review


def test_a_country_change_clears_the_region():
    """Rev 5.1 #6: the simulated server kept the region of the old country."""
    row, cloud = _synced(point=POINT_P, geography="NO", region="3401")
    row = user_edit(row, "geography", "SE")

    row, cloud = _quiet(row, cloud)

    assert cloud["geography"] == "SE" and cloud["region"] is None and row.local["region"] is None


def test_the_server_compares_a_move_exactly():
    """Rev 5.1 #6: a move inside the merge tolerance kept the region."""
    moved = (60.10 + 5e-7, 10.20, None, None, "manual", "acquired")
    before = {"point": POINT_P, "geography": "NO", "region": "3401"}
    cloud, refused = server_write(before, {"point": ("set_point", moved)}, expected=before)
    assert not refused and cloud["region"] is None and cloud["geography"] is None


def test_the_server_refuses_a_preserve_only_unit_and_no_payload_carries_one():
    """Rev 5.2 round 1 #17: nothing checked that region is never written."""
    before = {"point": POINT_P, "region": "3401"}
    assert server_write(before, {"region": None}, expected=before)[1]
    row, cloud = _synced(point=POINT_P, geography="NO", region="3401")
    for edit in ({"point": POINT_Q}, {"geography": "SE"}, {"point": POINT_P[:4] + ("manual", "estimated")}):
        [(unit, value)] = edit.items()
        assert "region" not in classify(user_edit(row, unit, value), cloud).payload


def test_a_pair_edit_is_an_annotation_even_when_the_coordinates_drifted_inside_the_tolerance():
    """Rev 5.2 round 1 #9: local and cloud each within the tolerance of the
    base, not of each other; the pair edit became a destructive set_point."""
    def at(lat, source="device_gps", altitude=None):
        return (lat, 10.0, altitude, None, source, "acquired")

    base = {u: None for u in UNITS} | {"point": at(60.0, altitude=120.0), "geography": "NO", "region": "N"}
    row = migrate({u: model.projection(u, v) for u, v in base.items()} | {"point": at(59.9999992)}, base)
    cloud = dict(base, point=at(60.0000008, altitude=120.0))
    row = user_edit(row, "point", at(59.9999992, "manual"))

    assert classify(row, cloud).payload["point"][0] == "annotate"
    row, cloud = _quiet(row, cloud)
    assert cloud["point"] == at(60.0000008, "manual", 120.0)
    assert cloud["geography"] == "NO" and cloud["region"] == "N" and not row.pending


def test_a_coordinate_edit_is_a_move():
    row, cloud = _synced(point=POINT_P, geography="NO", region="3401")
    row = user_edit(row, "point", POINT_Q, companions={"geography": "SE"})
    row = user_edit(row, "point", POINT_Q[:4] + ("manual", "estimated"))   # a later pair edit keeps the move

    assert classify(row, cloud).payload["point"][0] == "set_point"
    row, cloud = _quiet(row, cloud)
    assert cloud["point"] == POINT_Q[:4] + ("manual", "estimated") and cloud["geography"] == "SE"


def test_a_country_is_checked_against_the_coordinates_the_annotation_keeps():
    """Rev 5.2 round 1 #10: the context was checked against the intent's
    coordinates, but annotate keeps the cloud's."""
    def at(lat, status="acquired"):
        return (lat, 10.0, None, None, "manual", status)

    row, cloud = _synced(point=at(60.0000016), geography="NO")
    seen = dict(row.local)
    row = user_edit(row, "geography", "SE", seen=seen | {"point": at(60.0)})   # decided for 60.0
    row = user_edit(row, "point", at(60.0000016, "estimated"))                  # a pair edit

    row, cloud = _quiet(row, cloud)
    assert cloud["geography"] == "NO" and "geography" in row.review


# ── Lossless date (C1 #3) ────────────────────────────────────────────────────

def test_the_local_time_of_day_survives_every_acknowledgement():
    row, cloud = _synced(date="2026-12-14", notes="A")
    row.local["date"] = "2026-12-14 15:20:00"
    row = user_edit(row, "notes", "B")

    row, cloud = _quiet(row, cloud)

    assert row.local["date"] == "2026-12-14 15:20:00"


def test_a_cloud_date_change_keeps_the_local_time_of_day():
    assert apply_lossless("date", "2026-12-14 15:20:00", "2026-12-15") == "2026-12-15 15:20:00"


def test_a_day_edit_from_a_stale_editor_keeps_the_newer_time():
    """Rev 5.2 round 1 #12: the stale editor's 09:00 overwrote 18:00."""
    row, cloud = _synced(date="2026-12-14")
    row = user_edit(row, "date", "2026-12-14 09:00")
    seen = dict(row.local)
    row = user_edit(row, "date", "2026-12-14 18:00")
    row = user_edit(row, "date", "2026-12-15 09:00", seen=seen)

    row, cloud = _quiet(row, cloud)

    assert row.local["date"] == "2026-12-15 18:00" and cloud["date"] == "2026-12-15"


def test_a_time_only_edit_is_not_an_intent():
    row, cloud = _synced(date="2026-12-14")
    row.local["date"] = "2026-12-14 09:00:00"
    row = user_edit(row, "date", "2026-12-14 15:00:00")
    cloud = {**cloud, "date": "2026-12-15"}

    row, cloud = _quiet(row, cloud)

    assert row.local["date"] == "2026-12-15 15:00:00" and not row.pending


@pytest.mark.parametrize("local_lat", [59.9999992, 60.0])
def test_the_non_transitive_tolerance_never_invents_an_edit(local_lat):
    base = (60.0, 10.0, None, None, "manual", "acquired")
    remote = (60.0000008, 10.0, None, None, "manual", "acquired")
    row = Row(local={u: None for u in UNITS} | {"point": (local_lat, 10.0, None, None, "manual", "acquired")},
              base={u: None for u in UNITS} | {"point": base})
    cloud = {u: None for u in UNITS} | {"point": remote}

    row, cloud = _quiet(row, cloud)

    assert row.local["point"] == remote and not row.pending


def test_a_converged_intent_is_consumed_only_by_an_answer_equal_to_it():
    """Rev 5.1 missing transition: the comparator is not transitive."""
    user_point = (60.0, 10.0, None, None, "manual", "acquired")
    read_point = (60.0000008, 10.0, None, None, "manual", "acquired")
    answer_point = (60.0000016, 10.0, None, None, "manual", "acquired")
    row, cloud = _synced(point=(59.0, 10.0, None, None, "manual", "acquired"))
    row = user_edit(row, "point", user_point)
    cls = classify(row, {**cloud, "point": read_point})
    assert cls.decisions["point"].kind == "shared_same"

    row = acknowledge(row, cls, {**cloud, "point": answer_point}, set(UNITS))

    assert "point" in row.intents and row.local["point"] == user_point
    assert row.base["point"] == cloud["point"], "the base keeps its predecessor"

    row, cloud = _quiet(row, {**cloud, "point": answer_point, "geography": "NO"})
    assert cloud["point"] == answer_point and cloud["geography"] == "NO", "no destructive move"
    assert "point" in row.review


# ── Refusal follow-up (D1 #9) ───────────────────────────────────────────────

def test_a_follow_up_after_an_unknown_outcome_never_overwrites_a_newer_web_edit():
    row, cloud = _synced(notes="A", identity=IDENTITY_A)
    row = user_edit(row, "notes", "B")
    row = user_edit(row, "identity", IDENTITY_B, companions={"assessment": CLEAR})
    row, cloud = sync_round(row, cloud, crash_before_dispatch=True)
    cloud = {**cloud, "notes": "C"}

    row, cloud = _quiet(row, cloud)

    assert cloud["notes"] == "C" and "notes" in row.review


# ── Migration (spec §6; rev 5 #8, rev 5.1 missing transitions) ─────────────

def test_a_legacy_local_difference_without_a_usable_base_is_reviewed_never_sent():
    row = migrate({u: None for u in UNITS} | {"habitat": "new habitat"}, None)
    cloud = {u: None for u in UNITS} | {"habitat": "old habitat"}

    row, cloud = _quiet(row, cloud)

    assert cloud["habitat"] == "old habitat" and "habitat" in row.review
    assert row.local["habitat"] == "new habitat"


def test_a_settlement_holds_a_default_it_cannot_decide():
    """Rev 5.2 round 1 #11: settlement installed taxon B and left the old
    assessment on a clean row."""
    row, cloud = _synced(identity=IDENTITY_A, assessment=("VU", "{}"))
    row, cloud = sync_round(user_edit(row, "identity", IDENTITY_B), cloud, lose_answer=True)

    row = settle_attempt_read_only(row, cloud)

    assert row.local["identity"] == IDENTITY_B and row.pending and "assessment" in row.held
    row, cloud = sync_round(row, cloud)
    assert row.local["assessment"] == CLEAR and not row.pending


def test_a_row_without_a_base_is_read_before_it_counts_as_clean():
    """Rev 5.2 round 1 #15: a wholly or partly missing base started clean,
    and an absent key was taken as a known NULL."""
    local = {u: None for u in UNITS}
    assert migrate(local, None).pending
    partial = {u: None for u in UNITS if u != "notes"}
    row = migrate(local, partial)
    assert row.base["notes"] is UNKNOWN and row.pending

    row, cloud = _quiet(row, local | {"notes": "web"})
    assert row.local["notes"] is None and "notes" in row.review


def test_a_missing_base_compares_local_projections():
    """Rev 5.1: the phone's altitude made every phone point a conflict."""
    row = migrate({u: None for u in UNITS} | {"point": model.projection("point", PHONE_POINT)}, None)
    cloud = {u: None for u in UNITS} | {"point": PHONE_POINT}

    row, cloud = _quiet(row, cloud)

    assert not row.pending and row.base["point"] == PHONE_POINT


def test_a_preserve_only_unit_never_enters_review():
    """Rev 5.1: an unknown base sent the region to review."""
    row = migrate({u: None for u in UNITS} | {"region": "1"}, None)
    cloud = {u: None for u in UNITS} | {"region": "2"}

    row, cloud = _quiet(row, cloud)

    assert not row.pending and row.local["region"] == "2"


def test_a_legacy_dirty_unit_is_reviewed_once_and_clean_units_are_not():
    base = {u: None for u in UNITS} | {"notes": "A", "habitat": "oak", "point": PHONE_POINT, "region": "1"}
    local = {u: model.projection(u, v) for u, v in base.items()} | {"notes": "edited", "region": "2"}
    row = migrate(local, base)

    assert set(row.review) == {"notes"} and not row.intents
    row, cloud = _quiet(row, dict(base))
    assert cloud["notes"] == "A" and set(row.review) == {"notes"}

    row = _resolve(row, "notes", "local")
    row, cloud = _quiet(row, cloud)
    assert cloud["notes"] == "edited" and not row.pending


def test_a_clean_legacy_row_has_nothing_pending_and_an_unlinked_one_goes_to_the_create_path():
    base = {u: None for u in UNITS} | {"notes": "A", "date": "2026-12-14"}
    local = dict(base) | {"date": "2026-12-14 15:20:00"}
    assert not migrate(local, base).pending
    assert migrate(local, None, linked=False) is None


# ── Exhaustive scalar enumeration with an exact oracle ──────────────────────

VALUES = ("A", "B", "C")


def _scenarios():
    for base, local, remote in itertools.product((*VALUES, UNKNOWN), VALUES, VALUES):
        for in_review in (False, True):
            yield base, local, remote, False, None, in_review
            yield base, local, remote, True, None, in_review
            for attempt in VALUES:
                yield base, local, remote, True, attempt, in_review


def _expected(base, local, remote, has_intent, attempt, in_review) -> str:
    """The decision after any settlement: the spec's rules, restated directly."""
    if attempt is not None:                                  # settlement converged, or reviewed
        return "unchanged" if remote == local else "conflict"
    if not has_intent:
        if in_review or base is UNKNOWN:
            return "shared_same" if remote == local else "conflict"
        return "unchanged" if remote == base else "apply_remote"
    if remote == local:
        return "shared_same"
    if in_review:
        return "conflict"
    return "send" if remote == base else "conflict"


def _row_for(base, local, has_intent, attempt, in_review) -> Row:
    before = local if base is UNKNOWN else base
    row = Row(local={u: None for u in UNITS} | {"notes": before},
              base={u: None for u in UNITS} | {"notes": base})
    if attempt is not None:                                  # the sent intent has its own id
        row = user_edit(row, "notes", attempt)
        sent_id = row.intents["notes"].intent_id
        row.attempt = model.Attempt(row.next_id, row.base_revision, (("notes", sent_id, attempt),))
        row.next_id += 1
    if has_intent:
        row = user_edit(row, "notes", local)
    else:
        row.local["notes"] = local                           # a local value with no intent
    if in_review:                                            # e.g. a stale editor, or migration
        row.review["notes"] = model.ReviewEntry(NOT_READ)
    return row


def check_decision(classifier, base, local, remote, has_intent, attempt, in_review) -> None:
    row = _row_for(base, local, has_intent, attempt, in_review)
    cloud = {u: None for u in UNITS} | {"notes": remote}
    got = classifier(settle_attempt_read_only(row, cloud), cloud).decisions["notes"].kind
    assert got == _expected(base, local, remote, has_intent, attempt, in_review)


def _assert_settled(row, cloud, value) -> None:
    """Cloud, local and base agree on ``value``, nothing is left, and a later
    edit lands (a wrong base would make it conflict)."""
    assert cloud["notes"] == row.local["notes"] == row.base["notes"] == value
    assert not row.pending and row.attempt is None and not row.intents and not row.held
    later, cloud = _quiet(user_edit(row, "notes", "Z"), cloud)
    assert cloud["notes"] == later.local["notes"] == later.base["notes"] == "Z" and not later.pending


def check_outcome(classifier, base, local, remote, has_intent, attempt, in_review) -> None:
    row = _row_for(base, local, has_intent, attempt, in_review)
    cloud = {u: None for u in UNITS} | {"notes": remote}
    expected = _expected(base, local, remote, has_intent, attempt, in_review)

    after, cloud_after = sync_round(row, cloud, classifier=classifier)

    if expected in ("unchanged", "apply_remote", "shared_same"):
        _assert_settled(after, cloud_after, remote)
    elif expected == "send":
        _assert_settled(after, cloud_after, local)
    else:
        assert cloud_after["notes"] == remote, "a concurrent cloud value is never overwritten"
        assert after.local["notes"] == local and after.base["notes"] is base
        assert after.attempt is None and "notes" in after.review
        assert after.review["notes"].remote == remote
        for choice, value in (("local", local), ("remote", remote)):
            chosen, c = _quiet(_resolve(after, "notes", choice), cloud_after, classifier=classifier)
            _assert_settled(chosen, c, value)


SCENARIOS = list(_scenarios())


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_scalar_states_reach_exactly_the_specified_decision(scenario):
    check_decision(classify, *scenario)


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_scalar_states_reach_exactly_the_specified_outcome(scenario):
    check_outcome(classify, *scenario)


def _mutant(rewrite):
    def decide(row, remote):
        return {u: rewrite(row, u, d) for u, d in model.decide_units(row, remote).items()}
    return lambda row, remote: classify(row, remote, decide=decide)


MUTANTS = {
    "every intent to review": _mutant(
        lambda row, u, d: model.Decision("conflict", d.intent_id) if row.intents.get(u) else d),
    "every conflict with an intent is sent": _mutant(
        lambda row, u, d: model.Decision("send", d.intent_id) if d.kind == "conflict" and row.intents.get(u) else d),
    "review ignored when the cloud moved": _mutant(
        lambda row, u, d: model.Decision("apply_remote") if d.kind == "conflict" and not row.intents.get(u) else d),
}


def _caught(check, classifier) -> int:
    caught = 0
    for scenario in SCENARIOS:
        try:
            check(classifier, *scenario)
        except AssertionError:
            caught += 1
    return caught


@pytest.mark.parametrize("name", sorted(MUTANTS))
@pytest.mark.parametrize("check", [check_decision, check_outcome], ids=["decision", "outcome"])
def test_the_enumeration_rejects_a_wrong_model(name, check):
    assert _caught(check, MUTANTS[name]) > 0, f"{check.__name__} accepts the mutant {name!r}"


@pytest.mark.parametrize("mutation", ["keeps the predecessor base", "keeps the attempt", "forgets held units"])
def test_the_outcome_check_rejects_a_wrong_acknowledgement(monkeypatch, mutation):
    """Rev 5.2 round 1 #16: the outcome check accepted a broken baseline."""
    good = model.acknowledge

    def broken(row, *args):
        out = good(row, *args)
        if out is row:
            return out
        if mutation == "keeps the predecessor base":
            out.base = dict(row.base)
        elif mutation == "keeps the attempt":
            out.attempt = row.attempt
        else:
            out.held = set()
        return out

    monkeypatch.setattr(model, "acknowledge", broken)
    if mutation == "forgets held units":                     # only multi-unit rounds hold anything
        for named in (test_a_sent_only_answer_holds_what_it_cannot_see,
                      test_a_cloud_only_change_held_by_a_review_keeps_the_row_pending_and_lands_after_the_choice):
            with pytest.raises(AssertionError):
                named()
        return
    assert _caught(check_outcome, classify) > 0


def test_merge_equality_is_the_wire_equality_for_dates():
    assert merge_eq("date", "2026-12-14 15:20:00", "2026-12-14")
    assert not merge_eq("date", "2026-12-14", "2026-12-15")
