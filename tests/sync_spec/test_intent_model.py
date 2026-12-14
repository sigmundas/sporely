"""The reference model of per-unit edit intents (spec revision 5.1).

Spec: ``docs/plans/active/2026-12-14-sync-intent-spec.md``. Named tests pin
the open findings (D0 §13/§14) and every trace from the Codex challenge of
revision 5; the scalar enumeration checks exact decisions and outcomes for
every small state (not only invariants), and a mutation test proves the
enumeration rejects a model that sends every intent to review.
"""
from __future__ import annotations

import itertools

import pytest

from tests.sync_spec import intent_model as model
from tests.sync_spec.intent_model import (
    UNITS,
    UNKNOWN,
    Row,
    acknowledge,
    apply_lossless,
    begin_send,
    classify,
    merge_eq,
    payload,
    resolve,
    settle_attempt_read_only,
    sync_round,
    user_edit,
)

IDENTITY_A = ("Amanita", "muscaria", "fluesopp", 101, "sporely_v2", None, None, None, None)
IDENTITY_B = ("Boletus", "edulis", "steinsopp", 202, "sporely_v2", None, None, None, None)
POINT_P = (60.10, 10.20, None, None, "manual", "acquired")
POINT_Q = (60.50, 10.60, None, None, "manual", "acquired")
POINT_C = (61.00, 11.00, None, None, "manual", "acquired")
PHONE_POINT = (60.10, 10.20, 120.0, 8.0, "device_gps", "acquired")


def _synced(**values) -> tuple[Row, dict]:
    state = {unit: None for unit in UNITS} | values
    local = {unit: model.projection(unit, value) for unit, value in state.items()}
    return Row(local=local, base=dict(state)), dict(state)


def _quiet(row, cloud, rounds=3):
    for _ in range(rounds):
        row, cloud = sync_round(row, cloud)
    return row, cloud


# ── Lost answers and ambiguous outcomes (spec §3.3; Codex rev 5 #1) ─────────

def test_a_same_field_revert_after_a_lost_answer_goes_to_review_then_resolves():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    row, cloud = sync_round(row, cloud, lose_answer=True)   # the server holds B
    row = user_edit(row, "notes", "A")                      # the user reverts

    row, cloud = sync_round(row, cloud)

    assert cloud["notes"] == "B" and row.local["notes"] == "A"
    assert "notes" in row.review, "the outcome is unknown before D3: the user decides"
    row = resolve(row, "notes", "local", cloud)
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


# ── Acknowledgement evidence and guards (Codex rev 5 #2, #6) ────────────────

def test_a_partial_answer_never_touches_units_it_does_not_cover():
    row, cloud = _synced(notes="A", habitat="oak", date="2026-12-14")
    row = user_edit(row, "notes", "B")
    row, cloud = sync_round(row, cloud, evidence="sent")

    assert row.local["habitat"] == "oak" and row.base["habitat"] == "oak"
    assert row.local["date"] == "2026-12-14" and not row.pending


def test_a_unit_changed_after_the_read_is_not_acknowledged():
    row, cloud = _synced(notes="A", habitat="oak")
    row = user_edit(row, "habitat", "birch")
    decisions = classify(row, cloud)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    row = user_edit(row, "notes", "desktop")                 # after the read
    answer = {**cloud, **sent, "notes": "web"}               # the web wrote notes meanwhile

    row = acknowledge(row, row.attempt.attempt_id, decisions, cloud, answer, set(UNITS))

    assert row.base["notes"] == "A", "no evidence the classified notes still stand"
    assert model.classify(row, answer)["notes"].kind == "conflict"


def test_a_stale_answer_is_ignored():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    decisions = classify(row, cloud)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    stale_id = row.attempt.attempt_id

    before = model.snapshot(row)
    row = acknowledge(row, stale_id + 999, decisions, cloud, {**cloud, **sent}, set(UNITS))

    assert model.snapshot(row) == before


def test_only_one_save_is_outstanding():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    decisions = classify(row, cloud)
    row = begin_send(row, decisions, payload(row, cloud, decisions))
    with pytest.raises(AssertionError):
        begin_send(row, decisions, {"notes": "B"})


def test_an_older_acknowledgement_never_consumes_a_newer_intent():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    decisions = classify(row, cloud)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    row = user_edit(row, "notes", "C")
    answer = {**cloud, **sent}

    row = acknowledge(row, row.attempt.attempt_id, decisions, cloud, answer, set(UNITS))

    assert row.base["notes"] == "B" and row.local["notes"] == "C"
    row, cloud = _quiet(row, answer)
    assert cloud["notes"] == "C" and not row.pending


def test_a_cloud_value_is_never_applied_over_an_edit_made_during_the_pull():
    row, cloud = _synced(notes="A")
    cloud = {**cloud, "notes": "web"}
    decisions = classify(row, cloud)
    row = user_edit(row, "notes", "desktop")

    row = acknowledge(row, None, decisions, cloud, cloud, set(UNITS))

    assert row.local["notes"] == "desktop" and row.base["notes"] == "A"
    assert classify(row, cloud)["notes"].kind == "conflict"


# ── Dependencies (C1 #1, #2; Codex rev 5 #3, #4, #9) ─────────────────────────

def test_an_assessment_edit_for_a_replaced_taxon_goes_to_review():
    row, cloud = _synced(identity=IDENTITY_A, assessment=(None, None))
    row = user_edit(row, "assessment", ("VU", '{"NO": "VU"}'))
    cloud = {**cloud, "identity": IDENTITY_B}

    row, cloud = _quiet(row, cloud)

    assert cloud["assessment"] == (None, None) and "assessment" in row.review


def test_an_editor_left_open_across_a_pull_records_the_taxon_it_showed():
    row, cloud = _synced(identity=IDENTITY_A, assessment=(None, None))
    cloud = {**cloud, "identity": IDENTITY_B}
    row, cloud = sync_round(row, cloud)                       # the pull installs B locally
    row = user_edit(row, "assessment", ("VU", "{}"), seen={"identity": IDENTITY_A})

    row, cloud = _quiet(row, cloud)

    assert cloud["assessment"] == (None, None) and "assessment" in row.review


def test_a_new_taxon_never_carries_an_assessment_made_for_the_old_one():
    row, cloud = _synced(identity=IDENTITY_A, assessment=(None, None))
    row = user_edit(row, "assessment", ("VU", "{}"))
    row = user_edit(row, "identity", IDENTITY_B)             # no companion assessment

    row, cloud = _quiet(row, cloud)

    assert cloud["assessment"] == (None, None), "never sent beside the new taxon"
    assert cloud["identity"] == IDENTITY_A, "held with it: no writes beside manual work"
    assert "assessment" in row.review

    row = resolve(row, "assessment", "remote", cloud)       # drop the old taxon's assessment
    row, cloud = _quiet(row, cloud)
    assert cloud["identity"] == IDENTITY_B and cloud["assessment"] == (None, None)
    assert not row.pending


def test_an_identity_and_its_assessment_travel_together():
    row, cloud = _synced(identity=IDENTITY_A, assessment=(None, None))
    row = user_edit(row, "identity", IDENTITY_B, companions={"assessment": ("LC", "{}")})

    row, cloud = _quiet(row, cloud)

    assert cloud["identity"] == IDENTITY_B and cloud["assessment"] == ("LC", "{}")
    assert not row.pending


def test_a_move_keeps_its_explicit_country_even_when_it_equals_the_old_one():
    row, cloud = _synced(point=POINT_P, geography="NO", region="3401")
    row = user_edit(row, "point", POINT_Q, companions={"geography": "NO"})

    row, cloud = _quiet(row, cloud)

    assert cloud["point"] == POINT_Q and cloud["geography"] == "NO" and cloud["region"] is None
    assert not row.pending


def test_a_country_for_a_moved_point_goes_to_review():
    row, cloud = _synced(point=POINT_P, geography="NO")
    row = user_edit(row, "geography", "SE")
    cloud = {**cloud, "point": POINT_Q, "geography": None}

    row, cloud = _quiet(row, cloud)

    assert cloud["geography"] is None and "geography" in row.review


def test_a_later_move_without_a_country_holds_the_earlier_country_for_review():
    row, cloud = _synced(point=POINT_P, geography="NO")
    row = user_edit(row, "point", POINT_Q, companions={"geography": "SE"})
    decisions = classify(row, cloud)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    row = user_edit(row, "point", POINT_C)                    # before the answer
    answer = model.server_write(cloud, sent)
    row = acknowledge(row, row.attempt.attempt_id, decisions, cloud, answer, set(UNITS))

    row, cloud = _quiet(row, answer)

    assert cloud["point"] == POINT_C
    assert cloud["geography"] != "SE" or "geography" in row.review, (
        "the country decided for Q never settles beside C without a decision"
    )


def test_a_country_edit_on_a_phone_point_is_not_a_dependency_move():
    row, cloud = _synced(point=PHONE_POINT, geography=None)
    row = user_edit(row, "geography", "NO")

    row, cloud = _quiet(row, cloud)

    assert cloud["geography"] == "NO" and cloud["point"] == PHONE_POINT and not row.pending


def test_region_is_never_sent():
    with pytest.raises(ValueError):
        user_edit(_synced()[0], "region", "3401")


# ── Review lifecycle (Codex rev 5 #5) ───────────────────────────────────────

def test_a_review_clears_when_both_sides_converge():
    row, cloud = _synced(notes="A")
    row = user_edit(row, "notes", "B")
    cloud = {**cloud, "notes": "C"}
    row, cloud = sync_round(row, cloud)
    assert "notes" in row.review
    cloud = {**cloud, "notes": "B"}                          # the web chooses B too

    row, cloud = _quiet(row, cloud)

    assert not row.pending


def test_a_cloud_only_change_held_by_a_review_lands_after_the_choice():
    row, cloud = _synced(notes="A", habitat="oak")
    row = user_edit(row, "notes", "B")
    cloud = {**cloud, "notes": "C", "habitat": "birch"}
    row, cloud = sync_round(row, cloud)
    assert row.local["habitat"] == "oak", "held while the review is open (rule 7.1.6)"

    row = resolve(row, "notes", "remote", cloud)
    row, cloud = _quiet(row, cloud)

    assert row.local["habitat"] == "birch" and row.local["notes"] == "C" and not row.pending


# ── Narrowing (C1 #5; Codex rev 5 #7) ────────────────────────────────────────

def test_narrowing_needs_the_users_visibility_edit():
    row, cloud = _synced(visibility="public")
    row.local["visibility"] = "private"                      # not a user edit

    row, cloud = _quiet(row, cloud)

    assert cloud["visibility"] == "public" and row.local["visibility"] == "public"


def test_a_narrowing_goes_through_a_review_alone():
    row, cloud = _synced(visibility="public", notes="A", identity=IDENTITY_A)
    row = user_edit(row, "notes", "desktop note")
    row = user_edit(row, "identity", IDENTITY_B, companions={"assessment": (None, None)})
    row = user_edit(row, "visibility", "private")
    cloud = {**cloud, "notes": "web note"}

    row, cloud = sync_round(row, cloud)

    assert cloud["visibility"] == "private"
    assert cloud["notes"] == "web note" and cloud["identity"] == IDENTITY_A, "only visibility"
    assert "assessment" not in row.review and "identity" in row.intents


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


# ── Lossless date (C1 #3) ────────────────────────────────────────────────────

def test_the_local_time_of_day_survives_every_acknowledgement():
    row, cloud = _synced(date="2026-12-14", notes="A")
    row.local["date"] = "2026-12-14 15:20:00"
    row = user_edit(row, "notes", "B")

    row, cloud = _quiet(row, cloud)

    assert row.local["date"] == "2026-12-14 15:20:00"


def test_a_cloud_date_change_keeps_the_local_time_of_day():
    assert apply_lossless("date", "2026-12-14 15:20:00", "2026-12-15") == "2026-12-15 15:20:00"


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


# ── Refusal follow-up (D1 #9) and migration (Codex rev 5 #8) ────────────────

def test_a_follow_up_after_an_unknown_outcome_never_overwrites_a_newer_web_edit():
    row, cloud = _synced(notes="A", identity=IDENTITY_A)
    row = user_edit(row, "notes", "B")
    row = user_edit(row, "identity", IDENTITY_B, companions={"assessment": (None, None)})
    row, cloud = sync_round(row, cloud, crash_before_dispatch=True)
    cloud = {**cloud, "notes": "C"}

    row, cloud = _quiet(row, cloud)

    assert cloud["notes"] == "C" and "notes" in row.review


def test_a_legacy_local_difference_without_a_usable_base_is_reviewed_never_sent():
    row = Row(local={u: None for u in UNITS} | {"habitat": "new habitat"},
              base={u: None for u in UNITS} | {"habitat": UNKNOWN})
    cloud = {u: None for u in UNITS} | {"habitat": "old habitat"}

    row, cloud = _quiet(row, cloud)

    assert cloud["habitat"] == "old habitat" and "habitat" in row.review
    assert row.local["habitat"] == "new habitat"


# ── Exhaustive scalar enumeration with an exact oracle ──────────────────────

VALUES = ("A", "B", "C")


def _scenarios():
    for base, local, remote in itertools.product(VALUES, repeat=3):
        yield base, local, remote, False, None
        for attempt in (None, *VALUES):
            yield base, local, remote, True, attempt


def _expected(base, local, remote, has_intent, attempt) -> str:
    if not has_intent:
        return "unchanged" if remote == base else "apply_remote"
    if remote == local:
        return "shared_same"
    if attempt is not None:
        return "conflict"
    return "send" if remote == base else "conflict"


def _row_for(base, local, has_intent, attempt) -> Row:
    row = Row(local={u: None for u in UNITS} | {"notes": base},
              base={u: None for u in UNITS} | {"notes": base})
    if has_intent:
        row = user_edit(row, "notes", local)
    if attempt is not None:
        row.attempt = model.Attempt(999, row.base_revision, (("notes", row.intents["notes"].intent_id, attempt),))
    return row


def check_scalar(classify_fn, base, local, remote, has_intent, attempt) -> None:
    row = _row_for(base, local, has_intent, attempt)
    cloud = {u: None for u in UNITS} | {"notes": remote}
    assert classify_fn(row, cloud)["notes"].kind == _expected(base, local, remote, has_intent, attempt)

    after, cloud_after = sync_round(settle_attempt_read_only(row, cloud), cloud)
    expected = _expected(base, local, remote, has_intent, attempt)
    if expected in ("unchanged", "apply_remote", "shared_same"):
        assert after.local["notes"] == cloud_after["notes"] == remote and not after.pending
    elif expected == "send":
        assert cloud_after["notes"] == after.local["notes"] == local and not after.pending
    else:
        assert cloud_after["notes"] == remote, "a concurrent cloud value is never overwritten"
        assert after.local["notes"] == local and "notes" in after.review
        chose_local, c = _quiet(resolve(after, "notes", "local", cloud_after), cloud_after)
        assert c["notes"] == chose_local.local["notes"] == local and not chose_local.pending
        chose_remote, c = _quiet(resolve(after, "notes", "remote", cloud_after), cloud_after)
        assert c["notes"] == chose_remote.local["notes"] == remote and not chose_remote.pending


@pytest.mark.parametrize("base,local,remote,has_intent,attempt", list(_scenarios()))
def test_scalar_states_reach_exactly_the_specified_outcome(base, local, remote, has_intent, attempt):
    check_scalar(classify, base, local, remote, has_intent, attempt)


def test_the_enumeration_rejects_a_model_that_reviews_every_intent():
    def everything_to_review(row, cloud):
        decisions = classify(row, cloud)
        return {u: (model.Decision("conflict", d.intent_id) if row.intents.get(u) else d)
                for u, d in decisions.items()}

    caught = 0
    for scenario in _scenarios():
        try:
            check_scalar(everything_to_review, *scenario)
        except AssertionError:
            caught += 1
    assert caught > 0


def test_merge_equality_is_the_wire_equality_for_dates():
    assert merge_eq("date", "2026-12-14 15:20:00", "2026-12-14")
    assert not merge_eq("date", "2026-12-14", "2026-12-15")
