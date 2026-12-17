"""D3 stage 2: the one conflict-resolution executor on ``save_observation``.

Sync-integrity audit §7.3 and §8 items 8, 9, 11, 12, 14 to 16: Keep local,
Keep cloud, Merge and the dialog's plan are presets of ``resolve_conflict``.
Media runs first; then one version-checked save carries every observation
field decision, and its acknowledgement ends the review. The real client,
``push_all``, the executor and SQLite run against the interleaving fake cloud
(D0 server double, ``tests/save_observation_server.py``).
"""
from __future__ import annotations

import pytest

from tests.sync_state_helpers import under_review
from tests.test_cloud_sync_interleavings import (
    _cloud,
    _linked,
)
from tests.test_sync_key_child_identity import (
    _push,
    _row,
    _set,
    two_desktops,  # noqa: F401  (fixture)
)
from utils import cloud_sync


def _saves(cloud) -> list[dict]:
    return [r["payload"] for r in cloud.requests if r["path"] == "rpc/save_observation"]


def _notes_conflict():
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    client = cloud.client()
    assert _push(client, images=False)["errors"], "the conflict is reviewed"
    assert under_review(_row("observations", obs_id))
    return cloud, client, obs_id, obs_cloud_id


@pytest.mark.parametrize(("preset", "notes"), [
    ("keep_local", "desktop note"), ("merge", "desktop note"), ("keep_cloud", "web note"),
])
def test_every_preset_ends_the_review_with_at_most_one_save(two_desktops, preset, notes):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    cloud.requests.clear()

    result = cloud_sync.resolve_conflict(client, obs_id, preset, cloud_id=obs_cloud_id)

    assert result["settled"], result
    assert _cloud(cloud, obs_cloud_id)["notes"] == notes
    assert _row("observations", obs_id)["notes"] == notes
    assert not under_review(_row("observations", obs_id))
    assert cloud.writes("observations") == [], "no PATCH or POST of the observation row"
    saves = _saves(cloud)
    if preset == "keep_cloud":
        assert saves == [], "the cloud's choice needs no write"
    else:
        assert [set(save["p_changes"]) for save in saves] == [{"notes"}]
        assert saves[0]["p_expected_row_version"] is not None


def test_a_cloud_change_after_the_read_writes_nothing_more_and_keeps_the_review(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    cloud.at("before", "POST", "rpc/save_observation", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="second web habitat",
    ))

    with pytest.raises(cloud_sync.ResolutionConflictError, match="reopen"):
        cloud_sync.resolve_conflict(client, obs_id, "keep_local", cloud_id=obs_cloud_id)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "web note"
    assert _cloud(cloud, obs_cloud_id)["habitat"] == "second web habitat"
    local = _row("observations", obs_id)
    assert local["notes"] == "desktop note"
    assert under_review(local), "the review stays open for the user to reopen"
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None


def test_a_plan_unit_chosen_from_both_sides_is_refused_before_any_write(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.requests.clear()

    with pytest.raises(cloud_sync.CloudSyncError, match="same side"):
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
            "baseline": detail["plan_baseline"],
            "items": [
                {"kind": "field", "field": "ai_selected_service", "choice": "local"},
                {"kind": "field", "field": "ai_selected_taxon_id", "choice": "cloud"},
            ],
        })
    assert _saves(cloud) == [] and cloud.writes("observations") == []


def test_an_automatic_choice_never_decides_a_unit_changed_on_both_sides():
    baseline = {"id": "1", "notes": "base"}
    local = {"id": 1, "notes": "desktop"}
    remote = {"id": "1", "notes": "web", "row_version": 2}
    unit = cloud_sync.field_unit("notes")

    automatic, open_automatic = cloud_sync.resolution_classification(
        local, remote, baseline, {unit: cloud_sync.CHOICE_LOCAL}, automatic={unit},
    )
    chosen, open_chosen = cloud_sync.resolution_classification(
        local, remote, baseline, {unit: cloud_sync.CHOICE_LOCAL},
    )

    assert automatic.decisions[unit] == cloud_sync.DECISION_CONFLICT and open_automatic == {unit}
    assert chosen.decisions[unit] == cloud_sync.DECISION_SEND and open_chosen == set()


def test_an_unknown_local_country_at_an_unmoved_point_takes_the_cloud_country():
    changes = {
        "local_payload": {"country_code": None},
        "local_only_fields": ["country_code"],
    }
    assert cloud_sync.classify_units(changes).decisions["geography"] == cloud_sync.DECISION_APPLY_REMOTE
    moved = {**changes, "local_only_fields": ["country_code", "gps_latitude"]}
    assert cloud_sync.classify_units(moved).decisions["geography"] == cloud_sync.DECISION_SEND


def test_a_tuple_enrichment_restates_the_cloud_assessment():
    """Adding a provider tuple to the same concept is no new taxon: the
    assessment the server requires with it (D0 §4.4) is the cloud's own."""
    requested = {
        "genus": "Flammulina", "species": "fennae", "common_name": None,
        "selected_sporely_taxon_id": 12, "taxon_identity_state": "sporely_v2",
        "taxon_identity_source_system": "nortaxa", "taxon_identity_namespace": "nortaxa_taxon_id",
        "taxon_identity_external_id": "502", "taxon_identity_raw_external_id": "NBIC:502",
    }
    remote = {"genus": "Flammulina", "species": "fennae", "selected_sporely_taxon_id": 12,
              "taxon_identity_state": "sporely_v2"}
    assert cloud_sync._same_taxon(requested, remote)
    assert cloud_sync._same_taxon({**requested, "common_name": "vinterskjellsopp"}, remote), (
        "a name edit of the same concept keeps its assessment"
    )
    assert not cloud_sync._same_taxon({**requested, "selected_sporely_taxon_id": 13}, remote)
    unresolved = {**requested, "selected_sporely_taxon_id": None, "taxon_identity_state": None}
    plain = {"genus": "Flammulina", "species": "fennae"}
    assert cloud_sync._same_taxon({**unresolved, "taxon_identity_source_system": None,
                                   "taxon_identity_namespace": None, "taxon_identity_external_id": None,
                                   "taxon_identity_raw_external_id": None, "genus": " flammulina "}, plain)
    assert not cloud_sync._same_taxon({**unresolved, "taxon_identity_source_system": None,
                                       "taxon_identity_namespace": None, "taxon_identity_external_id": None,
                                       "taxon_identity_raw_external_id": None, "species": "velutipes"}, plain)


def test_a_same_concept_save_restates_the_cloud_provider_tuple():
    """A web provider edit on the same concept is invisible to the identity
    key: a desktop name edit must not replace the cloud's tuple (Codex 6)."""
    local = {"id": 1, "genus": "Flammulina", "species": "fennae", "common_name": "ny",
             "sporely_taxon_id": None}
    remote = {"id": "5", "row_version": 3, "genus": "Flammulina", "species": "fennae",
              "selected_sporely_taxon_id": 12, "taxon_identity_state": "sporely_v2",
              "taxon_identity_source_system": "nortaxa", "taxon_identity_namespace": "nortaxa_taxon_id",
              "taxon_identity_external_id": "502", "taxon_identity_raw_external_id": "NBIC:502",
              "red_list_category": "LC", "red_list_categories_json": {"NO": "LC"}}
    operation = {"genus": "Flammulina", "species": "fennae", "common_name": "ny",
                 "action": "set_sporely", "sporely_taxon_id": 12,
                 "provider": {"source_system": "sporely", "namespace": "sporely_taxon_id",
                              "external_id": "12", "raw_external_id": None}}
    import utils.cloud_sync_impl.observation_save_push as push

    original = push.build_identity_operation
    try:
        push.build_identity_operation = lambda _local: dict(operation)
        request, carried = push.build_save_request(local, remote, {"identity"}, explicit=True)
    finally:
        push.build_identity_operation = original
    assert "identity" in carried
    assert request.identity["provider"]["source_system"] == "nortaxa"
    assert request.identity["provider"]["external_id"] == "502"
    assert request.changes["red_list_category"] == "LC", "the same concept keeps its assessment"


def test_the_automatic_plan_leaves_out_a_unit_changed_on_both_sides():
    """Codex D3-S2 finding 12: a desktop genus and a web species are one
    identity unit changed on both sides; the gate's automatic plan does not
    split it (which the executor would refuse), it leaves it in review."""
    detail = {"automatic_decisions": {"fields": [
        {"field": "genus", "action": "push_local"},
        {"field": "species", "action": "pull_cloud"},
        {"field": "notes", "action": "push_local"},
    ]}, "plan_baseline": {}}
    plan = cloud_sync._build_plan_from_automatic_decisions(detail)
    assert [item["field"] for item in plan["items"]] == ["notes"]


@pytest.mark.parametrize(("choice", "kept"), [("cloud", False), ("local", True)])
def test_a_guess_only_choice_is_applied_and_ends_the_review(two_desktops, choice, kept):
    """Codex D3-S2 finding 13: the guess is no save input, but the user's
    choice for it is kept: the cloud's side is applied locally through the
    pull's guess rule (which derives it from the names until C3), or the
    desktop's guess stays; either way the review ends and nothing is sent."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Mycena", species="pura", species_guess="Mycena rosea")
    _set("observations", obs_id, species_guess="Mycena galericulata", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species_guess="Mycena haematopus")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    assert [row["field"] for row in detail["field_rows"]] == ["species_guess"]
    cloud.requests.clear()

    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": "species_guess", "choice": choice}],
    })

    assert result["settled"], result
    assert (_row("observations", obs_id)["species_guess"] == "Mycena galericulata") is kept
    assert not under_review(_row("observations", obs_id))
    assert _saves(cloud) == [] and cloud.writes("observations") == []
    assert _cloud(cloud, obs_cloud_id)["species_guess"] == "Mycena haematopus"


def test_a_resolution_finished_by_a_later_settle_keeps_its_review_and_media_decisions(two_desktops, monkeypatch):
    """Codex D3-S2 finding 10: a resolution whose save waits (a clean 429) is
    finished by a later sync. What the acknowledgement needs is persisted
    with the attempt: the review it leaves, the plan's accepted asymmetry and
    undecided images, and the child work read before the media step."""
    from utils.cloud_sync_impl import observation_save as wire

    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    real = client.save_observation_rpc
    answers = iter(["429"])

    def wait_once(request):
        if next(answers, None) == "429":
            return wire.SaveAnswer.parse({"status": "rate_limited", "retry_after_seconds": 1,
                                          "reason": "taxon_rate"})
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", wait_once)
    asymmetry = {"local_only_images": [], "cloud_only_images": [],
                 "local_only_measurements": [{"local_id": 7}], "cloud_only_measurements": []}
    start = cloud_sync.read_guard(obs_id)
    remote = client.get_observation(obs_cloud_id)
    outcome = cloud_sync.save_resolution(
        client, obs_id, obs_cloud_id, remote, {"notes": cloud_sync.CHOICE_LOCAL},
        review_after={"images"}, start=start,
        resolution={"snapshot": {"accepted_asymmetry": asymmetry, "withhold_image_ids": {"c9"}}},
    )
    assert outcome.status == "pending"
    attempt = cloud_sync.load_outstanding_save_attempt(obs_id)
    assert attempt["review_after"] == ["images"]
    assert attempt["resolution_snapshot"] == {"accepted_asymmetry": asymmetry, "withhold_image_ids": ["c9"]}
    assert attempt["child_pending"] == start.child_pending

    stored = []
    real_store = cloud_sync._store_remote_snapshot

    def spy(*args, **kwargs):
        stored.append({k: kwargs.get(k) for k in ("accepted_asymmetry", "withhold_image_ids")})
        return real_store(*args, **kwargs)

    monkeypatch.setattr("utils.cloud_sync_impl.baseline._store_remote_snapshot", spy)
    cloud_sync.update_save_attempt(obs_id, attempt["mutation_id"], not_before=None)
    _push(client, images=False)

    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None
    assert stored and stored[0] == {"accepted_asymmetry": asymmetry, "withhold_image_ids": {"c9"}}
    assert _cloud(cloud, obs_cloud_id)["notes"] == "desktop note"



def _proven_linked_rename_beside_a_notes_conflict():
    """A proven, linked observation whose stored baseline predates identity
    change detection (its identity unknown), renamed by hand on this device
    (the local concept dropped) beside a notes conflict."""
    import json

    from tests.test_cloud_sync_interleavings import InterleavingCloud
    from tests.test_sync_key_child_identity import _observation

    cloud = InterleavingCloud()
    obs_id = _observation(notes="first note")
    _set("observations", obs_id, sporely_taxon_id=4242, taxon_identity_state="sporely_v2",
         taxon_identity_proof="taxonomy_v2_artifact")
    assert _push(cloud.client(), images=False)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    assert _cloud(cloud, obs_cloud_id)["selected_sporely_taxon_id"] == 4242
    snapshot = json.loads(cloud_sync._load_cloud_observation_snapshot(obs_cloud_id))
    snapshot["observation"].pop("taxon_identity")
    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, json.dumps(snapshot))
    _set("observations", obs_id, genus="Mycena", species="pura", species_guess=None,
         sporely_taxon_id=None, taxon_identity_state=None, taxon_identity_proof=None,
         notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    client = cloud.client()
    assert _push(client, images=False)["errors"], "the notes conflict is reviewed"
    assert _cloud(cloud, obs_cloud_id)["selected_sporely_taxon_id"] == 4242
    return cloud, client, obs_id, obs_cloud_id


def _resolve_rename_and_notes(cloud, client, obs_id, obs_cloud_id, *, automatic: bool):
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.requests.clear()
    flag = {"automatic": True} if automatic else {}
    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [
            {"kind": "field", "field": "genus", "choice": "local", **flag},
            {"kind": "field", "field": "species", "choice": "local", **flag},
            {"kind": "field", "field": "notes", "choice": "local"},
        ],
    })
    return _saves(cloud)


def test_an_automatic_identity_choice_keeps_the_explicit_clear_rule(two_desktops):
    """Codex contract review (rule 28): only a user's choice of this device's
    identity sets the explicit-clear rule aside. A choice of the gate's
    automatic plan (no user saw it) carries a one-sided local identity
    change the way the ordinary push does: a concept the cloud holds is
    never dropped unless the rule allows it (here the baseline is unknown)."""
    cloud, client, obs_id, obs_cloud_id = _proven_linked_rename_beside_a_notes_conflict()

    saves = _resolve_rename_and_notes(cloud, client, obs_id, obs_cloud_id, automatic=True)

    assert saves and all("p_identity" not in save for save in saves), saves
    assert all("red_list_category" not in save["p_changes"] for save in saves), (
        "the assessment never travels without its identity"
    )
    assert _cloud(cloud, obs_cloud_id)["selected_sporely_taxon_id"] == 4242


def test_a_users_identity_choice_still_sets_the_explicit_clear_rule_aside(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _proven_linked_rename_beside_a_notes_conflict()

    saves = _resolve_rename_and_notes(cloud, client, obs_id, obs_cloud_id, automatic=False)

    [save] = saves
    assert save["p_identity"]["action"] == "clear" and save["p_identity"]["genus"] == "Mycena"
    row = _cloud(cloud, obs_cloud_id)
    assert row["selected_sporely_taxon_id"] is None and row["genus"] == "Mycena"


def test_an_assessment_is_never_chosen_for_an_identity_left_undecided():
    """Codex challenge of the contract fixes: a dependent travels alone only
    when its dependency is unchanged; a one-sided identity change the plan
    leaves undecided (withheld) holds the assessment chosen for it."""
    baseline = {"id": "1", "genus": "Cortinarius", "species": "violaceus",
                "red_list_category": "VU", "notes": "base"}
    local = {"id": 1, "genus": "Mycena", "species": "pura", "red_list_category": "EN", "notes": "desktop"}
    remote = {**baseline, "notes": "web", "row_version": 2}
    assessment = cloud_sync.field_unit("red_list_category")
    notes = cloud_sync.field_unit("notes")
    identity = cloud_sync.field_unit("genus")

    chosen, review = cloud_sync.resolution_classification(
        local, remote, baseline, {assessment: cloud_sync.CHOICE_LOCAL, notes: cloud_sync.CHOICE_LOCAL},
    )

    assert chosen.decisions[identity] == cloud_sync.DECISION_WITHHELD
    assert chosen.decisions[assessment] == cloud_sync.DECISION_CONFLICT and assessment in review
    assert chosen.decisions[notes] == cloud_sync.DECISION_SEND


def test_an_assessment_edit_with_its_identity_unchanged_still_travels_alone():
    baseline = {"id": "1", "genus": "Cortinarius", "species": "violaceus",
                "red_list_category": "VU", "notes": "base"}
    local = {**baseline, "id": 1, "red_list_category": "EN", "notes": "desktop"}
    remote = {**baseline, "notes": "web", "row_version": 2}
    assessment = cloud_sync.field_unit("red_list_category")

    chosen, _review = cloud_sync.resolution_classification(
        local, remote, baseline, {assessment: cloud_sync.CHOICE_LOCAL},
    )

    assert chosen.decisions[assessment] == cloud_sync.DECISION_SEND


def test_a_taxon_chosen_without_its_changed_assessment_keeps_both_in_review():
    """Codex challenge, second round: a sent identity replaces the
    assessment on the server, so a local assessment change the resolution
    leaves undecided would be cleared on both sides. The pair stays in
    review instead."""
    baseline = {"id": "1", "genus": "Cortinarius", "species": "violaceus",
                "red_list_category": "LC", "notes": "base"}
    local = {"id": 1, "genus": "Mycena", "species": "pura", "red_list_category": "EN", "notes": "base"}
    remote = {**baseline, "row_version": 2}
    identity = cloud_sync.field_unit("genus")
    assessment = cloud_sync.field_unit("red_list_category")

    automatic, review = cloud_sync.resolution_classification(
        local, remote, baseline, {identity: cloud_sync.CHOICE_LOCAL}, automatic={identity},
    )
    assert automatic.decisions[identity] == cloud_sync.DECISION_CONFLICT
    assert {identity, assessment} <= review

    # A user's choice of the taxon decides it (D0 §4.4 then governs the
    # assessment the replacement carries).
    chosen, review = cloud_sync.resolution_classification(
        local, remote, baseline, {identity: cloud_sync.CHOICE_LOCAL},
    )
    assert chosen.decisions[identity] == cloud_sync.DECISION_SEND and identity not in review


def test_a_chosen_taxon_with_a_locally_cleared_assessment_settles_the_review(two_desktops):
    """Codex challenge, third round: the dialog offers the genus alone. A
    user's choice of the local taxon settles the review; it never waits for
    an assessment choice the dialog cannot make."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, genus="Mycena", red_list_category=None, sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius")
    client = cloud.client()
    assert _push(client, images=False)["errors"]
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.requests.clear()

    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": row["field"], "choice": "local"}
                  for row in detail["field_rows"]],
    })

    assert result["settled"], result
    [save] = _saves(cloud)
    assert save["p_identity"]["genus"] == "Mycena"
    assert save["p_changes"]["red_list_category"] is None
    row = _cloud(cloud, obs_cloud_id)
    assert row["genus"] == "Mycena" and row["red_list_category"] is None
    # The assessment the resolution did not choose waits for ordinary sync,
    # which finds nothing left to send.
    _push(client, images=False)
    assert len(_saves(cloud)) == 1
    local = _row("observations", obs_id)
    assert not under_review(local) and local["sync_status"] == "synced"
