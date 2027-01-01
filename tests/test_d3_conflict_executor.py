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


def test_a_cloud_change_after_the_read_comes_back_as_a_review(two_desktops):
    """R4: Apply rebases onto the comparison; a cloud change of the decided
    unit after it is never overwritten unseen: the ordinary sync finds both
    sides changed and reviews the unit again."""
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="second web note")

    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": "notes", "choice": "local"}],
    })

    assert not result["settled"], result
    assert _cloud(cloud, obs_cloud_id)["notes"] == "second web note"
    local = _row("observations", obs_id)
    assert local["notes"] == "desktop note"
    assert under_review(local), "the new cloud value is the user's to decide"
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


_NORTAXA = {"taxon_identity_source_system": "nortaxa", "taxon_identity_namespace": "nortaxa_taxon_id",
            "taxon_identity_external_id": "53157", "taxon_identity_raw_external_id": "NBIC:53157"}
_SPORELY = {"taxon_identity_source_system": "sporely", "taxon_identity_namespace": "sporely_taxon_id",
            "taxon_identity_external_id": "625075", "taxon_identity_raw_external_id": None}
_NO_TUPLE = dict.fromkeys(_NORTAXA)


@pytest.mark.parametrize(("local_tuple", "cloud_tuple", "resolves", "species", "kept"), [
    (_NORTAXA, _NORTAXA, True, "geophylla", True),
    (_SPORELY, _NORTAXA, True, "geophylla", True),
    (_SPORELY, _NO_TUPLE, True, "geophylla", True),
    (_SPORELY, _NORTAXA, False, "geophylla", False),
    (_SPORELY, _NORTAXA, True, "rimosa", False),
    (_SPORELY, _NO_TUPLE, True, "rimosa", False),
])
def test_naming_the_concept_of_an_unresolved_cloud_taxon_keeps_its_assessment_and_tuple(
    monkeypatch, local_tuple, cloud_tuple, resolves, species, kept,
):
    """The owner's 34 observations (2026-12-24): the cloud holds the taxon by
    its provider id or only its name, the desktop also by its Sporely concept.
    That is the same taxon: its red list category is restated, and the cloud's
    provider tuple stays. Another taxon still clears the assessment."""
    import utils.cloud_sync_impl.installed_taxonomy as installed
    import utils.cloud_sync_impl.observation_save_push as push

    monkeypatch.setattr(installed, "_installed_release_resolves_tuple", lambda *_args: resolves)
    local = {"id": 1, "genus": "Inocybe", "species": "geophylla", "sporely_taxon_id": 625075,
             "taxon_identity_state": "sporely_v2", "red_list_category": "LC", **local_tuple,
             "taxon_identity_proof": "external_id_resolution" if local_tuple is _NORTAXA
             else "taxonomy_v2_artifact"}
    remote = {"id": "5", "row_version": 1, "genus": "Inocybe", "species": species,
              "selected_sporely_taxon_id": None,
              "taxon_identity_state": "external_unresolved" if cloud_tuple is _NORTAXA else None, **cloud_tuple,
              "red_list_category": "LC", "red_list_categories_json": {"NO": "LC"}}

    request, carried = push.build_save_request(local, remote, {"identity"})

    assert "identity" in carried
    assert (request.identity["action"], request.identity["sporely_taxon_id"]) == ("set_sporely", 625075)
    assert request.changes["red_list_category"] == ("LC" if kept else None)
    assert push.dependency_replaces_dependent("identity", local, remote) is not kept
    provider = request.identity["provider"]
    if kept and cloud_tuple is _NORTAXA:
        assert (provider["source_system"], provider["external_id"]) == ("nortaxa", "53157")
        assert request.identity["fallback"] == "external_unresolved"
    elif local_tuple is _SPORELY:
        assert provider["source_system"] == "sporely"


def test_the_same_provider_id_keeps_the_identifier_the_cloud_received():
    """The desktop holds the same NorTaxa id without its original form: the
    cloud's ``NBIC:53157`` is restated, never blanked."""
    import utils.cloud_sync_impl.observation_save_push as push

    local = {"id": 1, "genus": "Inocybe", "species": "geophylla", "sporely_taxon_id": 625075,
             "taxon_identity_state": "sporely_v2", "taxon_identity_proof": "external_id_resolution",
             **_NORTAXA, "taxon_identity_raw_external_id": None}
    remote = {"id": "5", "row_version": 1, "genus": "Inocybe", "species": "geophylla",
              "selected_sporely_taxon_id": None, "taxon_identity_state": "external_unresolved", **_NORTAXA}

    request, _carried = push.build_save_request(local, remote, {"identity"})

    assert request.identity["provider"]["external_id"] == "53157"
    assert request.identity["provider"]["raw_external_id"] == "NBIC:53157"


@pytest.mark.parametrize(("species", "kept"), [("geophylla", True), ("rimosa", False)])
def test_a_refused_concept_with_another_common_name_keeps_the_assessment(species, kept):
    """The retry after a refused concept sends only the name. Another common
    name is no other taxon, so the cloud's red list category stays."""
    import utils.cloud_sync_impl.observation_save_push as push

    local = {"id": 1, "genus": "Inocybe", "species": "geophylla", "common_name": "silketrevlesopp",
             "sporely_taxon_id": 625075, "taxon_identity_state": "sporely_v2",
             "taxon_identity_proof": "taxonomy_v2_artifact", **_SPORELY}
    remote = {"id": "5", "row_version": 1, "genus": "Inocybe", "species": species,
              "common_name": "silky fibrecap", "selected_sporely_taxon_id": None, "taxon_identity_state": None,
              **_NO_TUPLE, "red_list_category": "VU", "red_list_categories_json": {"NO": "VU"}}

    request, _carried = push.build_save_request(local, remote, {"identity"}, withhold_identity=True)

    assert request.identity["action"] == "clear"
    assert request.changes["red_list_category"] == ("VU" if kept else None)
    assert request.changes["red_list_categories_json"] == ({"NO": "VU"} if kept else None)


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


def test_a_users_identity_choice_still_sets_the_explicit_clear_rule_aside(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _proven_linked_rename_beside_a_notes_conflict()

    saves = _resolve_rename_and_notes(cloud, client, obs_id, obs_cloud_id, automatic=False)

    [save] = saves
    assert save["p_identity"]["action"] == "clear" and save["p_identity"]["genus"] == "Mycena"
    row = _cloud(cloud, obs_cloud_id)
    assert row["selected_sporely_taxon_id"] is None and row["genus"] == "Mycena"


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


# ── Codex challenge of the release candidate: dependents travel with their
#    dependency (resolution side) ─────────────────────────────────────────

def _resolve_rows(cloud, client, obs_id, obs_cloud_id, choice: str, *, only=None):
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.requests.clear()
    return cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": row["field"], "choice": choice}
                  for row in detail["field_rows"] if only is None or row["field"] in only],
    })


def _finalize(cloud, obs_id, obs_cloud_id):
    return cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )


def test_a_chosen_local_taxon_carries_its_changed_local_assessment(two_desktops):
    """Codex RC finding 1: choosing the local taxon in the dialog (which has
    no assessment row) carries the assessment the desktop changed with it."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, genus="Mycena", red_list_category="EN", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius")
    client = cloud.client()
    assert _push(client, images=False)["errors"]

    result = _resolve_rows(cloud, client, obs_id, obs_cloud_id, "local")

    assert result["settled"], result
    [save] = _saves(cloud)
    assert save["p_identity"]["genus"] == "Mycena"
    assert save["p_changes"]["red_list_category"] == "EN"
    assert _cloud(cloud, obs_cloud_id)["red_list_category"] == "EN"
    assert _row("observations", obs_id)["red_list_category"] == "EN"
    _push(client, images=False)
    local = _row("observations", obs_id)
    assert not under_review(local) and local["sync_status"] == "synced"


def test_a_chosen_cloud_taxon_takes_the_cloud_assessment_with_it(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, genus="Mycena", red_list_category="EN", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius", red_list_category="VU")
    client = cloud.client()
    assert _push(client, images=False)["errors"]

    result = _resolve_rows(cloud, client, obs_id, obs_cloud_id, "cloud")

    assert result["settled"], result
    local = _row("observations", obs_id)
    assert (local["genus"], local["red_list_category"]) == ("Cortinarius", "VU")
    assert _cloud(cloud, obs_cloud_id)["red_list_category"] == "VU"
    _push(client, images=False)
    assert _saves(cloud) == [], "the old taxon's assessment is never sent onto the cloud's taxon"
    assert not under_review(_row("observations", obs_id))


def _moved_point_conflict():
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _set("observations", obs_id, gps_latitude=51.10, gps_longitude=10.40, country_code="DE",
         sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=52.37, gps_longitude=4.90,
                         country_code="NL", region_id=None)
    client = cloud.client()
    assert _push(client, images=False)["errors"]
    return cloud, client, obs_id, obs_cloud_id


def test_a_chosen_local_point_carries_its_changed_local_country(two_desktops):
    """Codex RC finding 2: the desktop's point travels with its country."""
    cloud, client, obs_id, obs_cloud_id = _moved_point_conflict()

    result = _resolve_rows(cloud, client, obs_id, obs_cloud_id, "local")

    assert result["settled"], result
    row = _cloud(cloud, obs_cloud_id)
    assert (row["gps_latitude"], row["country_code"]) == (51.10, "DE")
    assert _row("observations", obs_id)["country_code"] == "DE"


def test_a_chosen_cloud_point_takes_the_cloud_country_with_it(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _moved_point_conflict()

    result = _resolve_rows(cloud, client, obs_id, obs_cloud_id, "cloud")

    assert result["settled"], result
    local = _row("observations", obs_id)
    assert (local["gps_latitude"], local["country_code"]) == (52.37, "NL")
    _push(client, images=False)
    assert _cloud(cloud, obs_cloud_id)["country_code"] == "NL"


def test_a_point_sent_without_a_move_never_takes_the_cloud_country_by_default():
    """Codex RC finding 2, second case: a ``set_point`` at the cloud's own
    coordinates (a provenance choice) keeps the server's country, so the
    acknowledgement has no server default to apply over a pending desktop
    country correction."""
    import utils.cloud_sync_impl.observation_save_push as push

    local = {"id": 1, "gps_latitude": 60.1, "gps_longitude": 10.2, "country_code": "SE",
             "location_source": "manual", "location_status": "acquired"}
    remote = {"id": "5", "row_version": 3, "gps_latitude": 60.1, "gps_longitude": 10.2,
              "country_code": "NO", "location_source": "image_exif", "location_status": "acquired"}
    defaults: set[str] = set()

    request, _carried = push.build_save_request(local, remote, {"point"}, explicit=True, defaults=defaults)

    assert request.location["op"] == "set_point" and "country_code" not in request.location
    assert "geography" not in defaults
    moved: set[str] = set()
    push.build_save_request({**local, "gps_latitude": 61.0}, remote, {"point"}, explicit=True,
                            defaults=moved)
    assert "geography" in moved, "a move clears the country on the server"


def test_an_automatic_taxon_keeps_an_assessment_both_sides_agree_on(two_desktops):
    """Codex RC finding 3: a shared-same assessment is never cleared by the
    automatic plan's taxon."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC",
                                          notes="first note")
    _set("observations", obs_id, genus="Mycena", red_list_category="EN", notes="desktop note",
         sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="EN", notes="web note")
    client = cloud.client()
    assert _push(client, images=False)["errors"]

    _finalize(cloud, obs_id, obs_cloud_id)

    assert _cloud(cloud, obs_cloud_id)["red_list_category"] == "EN"
    assert _row("observations", obs_id)["red_list_category"] == "EN"


def test_an_automatic_cloud_taxon_never_lets_the_old_assessment_follow_it(two_desktops):
    """Codex RC finding 4: the cloud's taxon is not applied under a pending
    local assessment of the old taxon; the pair stays reviewable, and
    resolving the other conflict sends no assessment onto the new taxon."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC",
                                          notes="first note")
    _set("observations", obs_id, red_list_category="EN", notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius", notes="web note")
    client = cloud.client()
    assert _push(client, images=False)["errors"]

    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)

    assert errors == [] and len(manual) == 1, (manual, errors)
    assert _row("observations", obs_id)["red_list_category"] == "EN"
    fields = {row["field"] for row in manual[0]["detail"]["field_rows"]}
    assert "genus" in fields and "notes" in fields, fields
    _resolve_rows(cloud, client, obs_id, obs_cloud_id, "local", only={"notes"})
    _push(client, images=False)
    _push(client, images=False)
    assert _cloud(cloud, obs_cloud_id)["red_list_category"] != "EN", "EN is never sent onto Cortinarius"
    assert _row("observations", obs_id)["red_list_category"] == "EN"
    assert "genus" in {row["field"] for row in
                       cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)["field_rows"]}


@pytest.mark.parametrize(("choice", "expected"), [("local", ("Mycena", "EN")), ("cloud", ("Amanita", "VU"))])
def test_a_held_taxon_and_assessment_pair_is_reviewable(two_desktops, choice, expected):
    """Codex RC finding 5: the automatic plan never holds a pair the dialog
    cannot show. The taxon becomes a manual row; its choice carries the
    assessment of the same side."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, genus="Mycena", red_list_category="EN", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="VU")
    client = cloud.client()
    assert _push(client, images=False)["errors"]

    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)

    assert errors == [] and len(manual) == 1, (manual, errors)
    assert "genus" in {row["field"] for row in manual[0]["detail"]["field_rows"]}
    result = _resolve_rows(cloud, client, obs_id, obs_cloud_id, choice)
    assert result["settled"], result
    _push(client, images=False)
    local, row = _row("observations", obs_id), _cloud(cloud, obs_cloud_id)
    assert (local["genus"], local["red_list_category"]) == expected
    assert (row["genus"], row["red_list_category"]) == expected
    assert not under_review(local)


@pytest.mark.parametrize(("choice", "expected"), [("local", ("Amanita", "EN")), ("cloud", ("Cortinarius", "LC"))])
def test_ordinary_sync_never_moves_a_local_assessment_onto_the_clouds_new_taxon(two_desktops, choice, expected):
    """The ordinary-sync form of Codex RC finding 4: the pull applied the
    web's taxon under the desktop's assessment of the old one, and the next
    push sent that assessment alone onto the new taxon. The pull now holds
    the taxon with the pending assessment; the pair is reviewable."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, red_list_category="EN")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius")
    client = cloud.client()

    _sync_until_quiet(client)

    assert (_cloud(cloud, obs_cloud_id)["genus"], _cloud(cloud, obs_cloud_id)["red_list_category"]) == (
        "Cortinarius", "LC")
    assert _row("observations", obs_id)["red_list_category"] == "EN"
    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)
    assert errors == [] and len(manual) == 1, (manual, errors)
    result = _resolve_rows(cloud, client, obs_id, obs_cloud_id, choice)
    assert result["settled"], result
    _sync_until_quiet(client)
    local, row = _row("observations", obs_id), _cloud(cloud, obs_cloud_id)
    assert (local["genus"], local["red_list_category"]) == expected
    assert (row["genus"], row["red_list_category"]) == expected
    assert not under_review(local) and local["sync_status"] == "synced"


@pytest.mark.parametrize(("choice", "expected"), [("local", (60.10, "SE")), ("cloud", (52.37, "NL"))])
def test_ordinary_sync_never_moves_a_local_country_onto_the_clouds_new_point(two_desktops, choice, expected):
    from tests.test_cloud_sync_interleavings import _desktop_edit, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _desktop_edit(obs_id, country_code="SE")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=52.37, gps_longitude=4.90,
                         country_code="NL", region_id=None)
    client = cloud.client()

    _sync_until_quiet(client)

    assert _cloud(cloud, obs_cloud_id)["country_code"] == "NL"
    assert _row("observations", obs_id)["country_code"] == "SE"
    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)
    assert errors == [] and len(manual) == 1, (manual, errors)
    result = _resolve_rows(cloud, client, obs_id, obs_cloud_id, choice)
    assert result["settled"], result
    _sync_until_quiet(client)
    local, row = _row("observations", obs_id), _cloud(cloud, obs_cloud_id)
    assert (local["gps_latitude"], local["country_code"]) == expected
    assert (row["gps_latitude"], row["country_code"]) == expected
    assert not under_review(local) and local["sync_status"] == "synced"


# ── Codex re-challenge, round 1 ─────────────────────────────────────────

def test_ordinary_push_carries_an_assessment_both_sides_agree_on(two_desktops):
    """Round 1, finding 1: the push's taxon replacement never clears an
    assessment both sides changed alike."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, genus="Mycena", red_list_category="EN")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="EN")
    client = cloud.client()

    _sync_until_quiet(client)

    row, local = _cloud(cloud, obs_cloud_id), _row("observations", obs_id)
    assert (row["genus"], row["red_list_category"]) == ("Mycena", "EN")
    assert (local["genus"], local["red_list_category"]) == ("Mycena", "EN")


def test_ordinary_push_never_clears_a_cloud_assessment_under_a_new_local_taxon(two_desktops):
    """Round 1, finding 1: a cloud-only assessment correction beside a local
    taxon replacement is reviewed (the taxon row), never cleared unseen."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, genus="Mycena")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="VU")
    client = cloud.client()

    _sync_until_quiet(client)

    assert _cloud(cloud, obs_cloud_id)["red_list_category"] == "VU"
    assert _cloud(cloud, obs_cloud_id)["genus"] == "Amanita"
    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)
    assert errors == [] and "genus" in {r["field"] for r in manual[0]["detail"]["field_rows"]}


def test_ordinary_push_carries_a_country_both_sides_agree_on_with_a_move(two_desktops):
    from tests.test_cloud_sync_interleavings import _desktop_edit, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _desktop_edit(obs_id, gps_latitude=59.30, gps_longitude=18.10, country_code="SE")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), country_code="SE")
    client = cloud.client()

    _sync_until_quiet(client)

    row = _cloud(cloud, obs_cloud_id)
    assert (row["gps_latitude"], row["country_code"]) == (59.30, "SE")
    assert _row("observations", obs_id)["country_code"] == "SE"


def test_merge_decides_a_shown_dependent_pair_from_this_device(two_desktops):
    """Round 1, findings 2 and 12, under R4: the comparison shows the local
    taxon with the cloud's assessment correction as rows; Merge (this
    device's side of every row) sends the local taxon, and this device's
    side of an assessment it never changed is the old taxon's, cleared with
    the replacement as the row shows (D0 §4.4). Decided whole, never half."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC",
                                          notes="first")
    _set("observations", obs_id, genus="Mycena", notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="VU", notes="web")
    client = cloud.client()
    _push(client, images=False)

    result = cloud_sync.resolve_conflict(client, obs_id, "merge", cloud_id=obs_cloud_id)

    assert result["settled"], result
    row = _cloud(cloud, obs_cloud_id)
    assert (row["genus"], row["red_list_category"], row["notes"]) == ("Mycena", None, "desktop")
    assert not under_review(_row("observations", obs_id))


def test_the_pull_never_makes_the_clouds_assessment_look_local(two_desktops):
    """Round 1, finding 3: the pull does not apply the cloud's assessment
    under this device's new taxon, so a later choice of the local taxon
    never carries it as if this device had assessed it."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, genus="Boletus")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius", red_list_category="VU")
    client = cloud.client()

    _sync_until_quiet(client)
    assert _row("observations", obs_id)["red_list_category"] == "LC"
    _resolve_rows(cloud, client, obs_id, obs_cloud_id, "local")

    row = _cloud(cloud, obs_cloud_id)
    assert row["genus"] == "Boletus" and row["red_list_category"] is None


@pytest.mark.parametrize(("local_assessment", "expected_local"), [(None, "EN"), ("VU", "VU")])
def test_a_same_taxon_rename_takes_the_cloud_assessment_only_over_no_local_edit(
        two_desktops, local_assessment, expected_local):
    """Round 1, finding 4, and round 2, finding 1: a rename of the same taxon
    restates the cloud's assessment. It is taken locally when this device
    did not change the assessment (a cloud correction is never pushed back
    later); a pending local assessment is never overwritten by it."""
    from tests.test_cloud_sync_interleavings import _desktop_edit

    cloud, obs_id, obs_cloud_id = _linked(genus="Mycena", species="pura", red_list_category="LC",
                                          notes="first")
    edit = {"genus": "MYCENA"}
    if local_assessment:
        edit["red_list_category"] = local_assessment
    _desktop_edit(obs_id, **edit)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="EN")
    client = cloud.client()

    for _round in range(2):
        _push(client, images=False)
    _desktop_edit(obs_id, notes="later")
    _push(client, images=False)

    assert _row("observations", obs_id)["red_list_category"] == expected_local
    assert _cloud(cloud, obs_cloud_id)["red_list_category"] == "EN", "the cloud correction is never reversed"


def test_a_refused_identity_keeps_the_pending_local_assessment():
    """Round 1, finding 6: the name-only follow-up clears the cloud's
    assessment (a replacement by name), but this device's own assessment of
    the refused taxon stays local and pending."""
    import utils.cloud_sync_impl.observation_save_push as push

    local = {"id": 1, "genus": "Mycena", "species": "pura", "common_name": None, "red_list_category": "EN"}
    remote = {"id": "5", "row_version": 3, "genus": "Amanita", "species": "muscaria", "common_name": None,
              "selected_sporely_taxon_id": None, "taxon_identity_state": None, "red_list_category": "LC"}
    defaults: set[str] = set()
    request, _carried = push.build_save_request(local, remote, {"identity", "assessment"},
                                                withhold_identity=True, defaults=defaults)
    assert request.identity["action"] == "clear" and request.changes["red_list_category"] is None
    assert "assessment" not in defaults


def test_a_provenance_change_at_the_same_point_never_holds_a_local_country(two_desktops):
    """Round 1, finding 13: the cloud's provenance pair at the same point
    replaces no country, so the pull does not hold it."""
    from utils.cloud_sync_impl.observation_save_push import hold_dependencies_of_local_dependents

    changes = {"local_only_fields": ["country_code"],
               "remote_only_fields": ["location_source", "location_status"], "conflict_fields": []}
    assert hold_dependencies_of_local_dependents(changes) == set()
    moved = {"local_only_fields": ["country_code"],
             "remote_only_fields": ["gps_latitude", "location_source"], "conflict_fields": []}
    assert hold_dependencies_of_local_dependents(moved) == {"gps_latitude", "location_source"}


def test_a_country_edit_during_a_save_keeps_the_point_it_was_made_for(two_desktops, monkeypatch):
    """Round 1, finding 5: a notes save carries the cloud's move A->B for
    acknowledgement; a country correction made for A during the save keeps
    B from being applied under it."""
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO",
                                          notes="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=60.50, gps_longitude=10.60)
    client = cloud.client()
    real = client.save_observation_rpc

    def edit_during(request):
        from tests.test_cloud_sync_interleavings import _desktop_edit
        _desktop_edit(obs_id, country_code="SE")
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", edit_during)
    _push(client, images=False)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)

    local = _row("observations", obs_id)
    assert (local["gps_latitude"], local["country_code"]) == (60.10, "SE")
    client = cloud.client()
    _push(client, images=False)
    row = _cloud(cloud, obs_cloud_id)
    assert not (row["gps_latitude"] == 60.50 and row["country_code"] == "SE"), (
        "the country made for A never lands on B")


# ── Codex re-challenge, round 2 ─────────────────────────────────────────

def test_a_pull_before_the_push_keeps_an_assessment_both_sides_agree_on(two_desktops):
    """Round 2, finding 2: a pull before the push never baselines the
    agreed assessment under this device's pending taxon, so the push still
    carries it instead of clearing it as the old taxon's."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _pull, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, genus="Mycena", red_list_category="EN")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="EN")
    client = cloud.client()

    _pull(client)
    _sync_until_quiet(client)

    row, local = _cloud(cloud, obs_cloud_id), _row("observations", obs_id)
    assert (row["genus"], row["red_list_category"]) == ("Mycena", "EN")
    assert local["red_list_category"] == "EN"


def test_the_pull_never_splits_an_assessment_across_two_taxa(two_desktops):
    """Round 2, finding 4: a held pair is held whole; the cloud's
    per-country assessment never lands beside this device's category."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _pull

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, red_list_category="EN")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Boletus",
                         red_list_categories_json={"NO": "VU"})
    client = cloud.client()

    _pull(client)

    local = _row("observations", obs_id)
    assert local["genus"] == "Amanita" and local["red_list_category"] == "EN"
    assert "VU" not in str(local.get("red_list_categories_json") or "")


def test_a_restated_concept_needs_the_sporely_namespace():
    """Round 2, finding 12."""
    import utils.cloud_sync_impl.observation_save_push as push

    remote = {"selected_sporely_taxon_id": 222}
    sporely = {"action": "set_external_unresolved",
               "provider": {"source_system": "sporely", "namespace": "sporely_taxon_id", "external_id": "222"}}
    other = {**sporely, "provider": {**sporely["provider"], "namespace": "other"}}
    assert push._restates_cloud_concept(sporely, remote)
    assert not push._restates_cloud_concept(other, remote)


def test_a_point_moved_during_a_save_never_takes_the_clouds_country(two_desktops, monkeypatch):
    """Round 2, finding 5: a cloud country correction waiting for the
    acknowledgement is not applied to a point the user moved meanwhile."""
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO",
                                          notes="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), country_code="FI")
    client = cloud.client()
    real = client.save_observation_rpc

    def move_during(request):
        from tests.test_cloud_sync_interleavings import _desktop_edit
        _desktop_edit(obs_id, gps_latitude=59.30, gps_longitude=18.10)
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", move_during)
    _push(client, images=False)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    assert _row("observations", obs_id)["country_code"] != "FI"
    _push(cloud.client(), images=False)
    assert _cloud(cloud, obs_cloud_id)["country_code"] == "FI", "the correction is never cleared unseen"


# ── Codex re-challenge, round 3 (dependents) ────────────────────────────

def test_a_second_pull_keeps_the_baseline_the_first_kept(two_desktops):
    """Round 3, D1."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _pull, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, genus="Mycena", red_list_category="EN")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="EN")
    client = cloud.client()

    _pull(client)
    _pull(client)
    _sync_until_quiet(client)

    row = _cloud(cloud, obs_cloud_id)
    assert (row["genus"], row["red_list_category"]) == ("Mycena", "EN")


def test_an_unrelated_automatic_save_never_baselines_an_agreed_assessment_of_contested_taxa(two_desktops):
    """Round 3, D2."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC",
                                          notes="first")
    _set("observations", obs_id, genus="Mycena", red_list_category="EN", notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Boletus", red_list_category="EN")
    client = cloud.client()
    _push(client, images=False)

    _finalize(cloud, obs_id, obs_cloud_id)
    from tests.test_cloud_sync_interleavings import _baseline
    assert _baseline(obs_cloud_id)["red_list_category"] == "LC"
    result = _resolve_rows(cloud, client, obs_id, obs_cloud_id, "local")

    assert result["settled"], result
    row = _cloud(cloud, obs_cloud_id)
    assert (row["genus"], row["red_list_category"]) == ("Mycena", "EN")


def test_the_pull_never_assembles_a_taxon_neither_side_chose(two_desktops):
    """Round 3, D3: a web species beside a desktop genus is one identity
    unit changed on both sides; it is reviewed, never combined."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _sync_until_quiet

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, genus="Mycena", red_list_category="EN")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species="rubra", red_list_category="EN")
    client = cloud.client()

    _sync_until_quiet(client)

    row, local = _cloud(cloud, obs_cloud_id), _row("observations", obs_id)
    assert (row["genus"], row["species"]) == ("Amanita", "rubra")
    assert (local["genus"], local["species"]) == ("Mycena", "muscaria")
    fields = {r["field"] for r in cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)["field_rows"]}
    assert {"genus", "species"} <= fields


def test_an_automatic_cloud_taxon_brings_its_cloud_only_assessment(two_desktops):
    """Round 3, D7."""
    from tests.test_cloud_sync_interleavings import _pull

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC",
                                          notes="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Boletus", red_list_category="EN",
                         notes="web")
    client = cloud.client()
    _push(client, images=False)

    _finalize(cloud, obs_id, obs_cloud_id)
    _pull(client)
    _resolve_rows(cloud, client, obs_id, obs_cloud_id, "local", only={"notes"})
    _push(client, images=False)

    local, row = _row("observations", obs_id), _cloud(cloud, obs_cloud_id)
    assert (local["genus"], local["red_list_category"]) == ("Boletus", "EN")
    assert row["red_list_category"] == "EN"


def test_a_same_taxon_rename_beside_an_assessment_conflict_keeps_a_chooser(two_desktops):
    """Round 3, D8."""
    from tests.test_cloud_sync_interleavings import _desktop_edit

    cloud, obs_id, obs_cloud_id = _linked(genus="Mycena", species="pura", red_list_category="LC")
    _desktop_edit(obs_id, genus="MYCENA", red_list_category="VU")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="EN")
    client = cloud.client()
    _push(client, images=False)

    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)

    assert errors == [] and len(manual) == 1, (manual, errors)
    assert "red_list_category" in {r["field"] for r in manual[0]["detail"]["field_rows"]}


def test_a_receipt_review_is_never_ended_by_the_next_push(two_desktops, monkeypatch):
    """Round 3, D5: the web changed a sent assessment back after the save;
    the receipt's review is unread, so the next push does not send the
    desktop's value over it."""
    from utils.cloud_sync_impl import observation_save as wire

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    client = cloud.client()
    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda *_a: None)
    from tests.test_cloud_sync_interleavings import _desktop_edit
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
    cloud.edit_elsewhere("observations", int(obs_cloud_id), red_list_category="LC")
    client = cloud.client()

    _push(client, images=False)
    _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["red_list_category"] == "LC"
    assert under_review(_row("observations", obs_id))


# ── Codex re-challenge, round 4 (dependents and rows) ───────────────────

def test_a_unit_under_an_unread_review_is_never_automatic(two_desktops):
    """Round 4, finding 6."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first", habitat="first")
    _set("observations", obs_id, notes="desktop", sync_status="dirty")
    from database import observation_sync_state as state
    from database.schema import get_connection
    conn = get_connection()
    state.record_review(conn.cursor(), obs_id, ["notes"], reasons=["receipt_without_image"], unread=True)
    conn.commit()
    conn.close()

    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)

    assert [r["field"] for r in manual[0]["detail"]["field_rows"]] == ["notes"]
    assert _cloud(cloud, obs_cloud_id)["notes"] == "first"


def test_a_restated_cloud_dependent_is_carried_by_the_save():
    """Round 4, finding 7: the cloud's country restated with this device's
    move is part of what the save sent (a receipt compares it)."""
    import utils.cloud_sync_impl.observation_save_push as push

    local = {"id": 1, "gps_latitude": 51.1, "gps_longitude": 10.4, "country_code": "DE"}
    remote = {"id": "5", "row_version": 3, "gps_latitude": 60.1, "gps_longitude": 10.2, "country_code": "NO"}
    defaults: set[str] = set()
    request, carried = push.build_save_request(local, remote, {"point"}, defaults=defaults, restate={"geography"})
    assert request.location["country_code"] == "NO" and "geography" in carried


def test_a_second_taxon_edit_during_the_save_never_inherits_the_first_ones_assessment(two_desktops, monkeypatch):
    """Round 4, finding 8."""
    from tests.test_cloud_sync_interleavings import _desktop_edit

    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _desktop_edit(obs_id, genus="Mycena")
    client = cloud.client()
    real = client.save_observation_rpc

    def edit_during(request):
        _desktop_edit(obs_id, genus="Boletus")
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", edit_during)
    _push(client, images=False)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    _push(cloud.client(), images=False)

    row = _cloud(cloud, obs_cloud_id)
    assert row["genus"] == "Boletus" and row["red_list_category"] is None


def test_a_dependent_shown_as_cleared_keeps_its_value_for_the_clouds_taxon(two_desktops):
    """Round 4, finding 9: the row shows the local value with when it is
    cleared; the cloud taxon with this device's assessment writes it."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, genus="Mycena", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius", red_list_category="VU")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    [row] = [r for r in detail["field_rows"] if r["field"] == "red_list_category"]
    assert row["local"] == "LC" and row["cleared_with_dependency"]


def test_the_pull_never_puts_a_cloud_region_on_a_moved_local_point(two_desktops):
    """Round 4, finding 10."""
    from tests.test_cloud_sync_interleavings import _desktop_edit, _pull

    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _desktop_edit(obs_id, gps_latitude=51.10, gps_longitude=10.40)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), region_id="NO-03")

    _pull(cloud.client())

    assert _row("observations", obs_id)["region_id"] != "NO-03"


def test_a_secondary_field_without_a_baseline_has_a_row(two_desktops):
    """Round 4, finding 11."""
    cloud, obs_id, obs_cloud_id = _linked(citation="first")
    _set("observations", obs_id, citation="desktop", sync_status="dirty")
    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, "")
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert "citation" in {r["field"] for r in detail["field_rows"]}


def test_a_dependent_edited_during_its_implicit_clear_is_not_settled(two_desktops, monkeypatch):
    """Round 4, finding 15."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, genus="Mycena", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="Cortinarius")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    real = client.save_observation_rpc

    def edit_during(request):
        from tests.test_cloud_sync_interleavings import _desktop_edit
        _desktop_edit(obs_id, red_list_category="CR")
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", edit_during)
    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": r["field"], "choice": "local"} for r in detail["field_rows"]
                  if r.get("bundle_leader", True)],
    })

    assert not result["settled"], result


def test_a_secondary_unit_under_review_has_a_row(two_desktops):
    """Round 4, finding 11: a one-sided assessment difference the push holds
    in an (unread) review is offered in the dialog."""
    from database import observation_sync_state as state
    from database.schema import get_connection
    from utils.cloud_sync_impl.observation_save_push import _b2_units

    cloud, obs_id, obs_cloud_id = _linked(red_list_category="LC")
    _set("observations", obs_id, red_list_category="EN", sync_status="dirty")
    conn = get_connection()
    state.record_review(conn.cursor(), obs_id, sorted(_b2_units({"assessment"})),
                        reasons=["receipt_without_image"], unread=True)
    conn.commit()
    conn.close()

    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)

    assert errors == [] and "red_list_category" in {r["field"] for r in manual[0]["detail"]["field_rows"]}


# ── Codex re-challenge, round 5 ─────────────────────────────────────────

def _record_unread(obs_id, units):
    from database import observation_sync_state as state
    from database.schema import get_connection
    conn = get_connection()
    state.record_review(conn.cursor(), obs_id, units, reasons=["stale_editor"], unread=True)
    conn.commit()
    conn.close()


def test_the_gate_never_runs_an_automatic_plan_beside_an_unread_review(two_desktops):
    """Round 5, finding 5."""
    cloud, obs_id, obs_cloud_id = _linked(citation="A", habitat="first")
    _set("observations", obs_id, citation="B", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")
    _record_unread(obs_id, ["citation"])

    manual, errors = _finalize(cloud, obs_id, obs_cloud_id)
    _push(cloud.client(), images=False)

    assert [m["local_id"] for m in manual] == [obs_id]
    assert _cloud(cloud, obs_cloud_id)["citation"] == "A"


def test_the_push_never_applies_a_cloud_value_over_an_unread_review(two_desktops):
    """Round 5, finding 6."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    _set("observations", obs_id, sync_status="dirty")
    _record_unread(obs_id, ["notes"])

    _push(cloud.client(), images=False)

    assert _row("observations", obs_id)["notes"] == "first" and under_review(_row("observations", obs_id))


def test_a_no_baseline_pull_never_applies_a_reviewed_field(two_desktops):
    """Round 5, finding 7."""
    from tests.test_cloud_sync_interleavings import _pull

    cloud, obs_id, obs_cloud_id = _linked(citation="A")
    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, "")
    _set("observations", obs_id, citation="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), citation="web")
    _push(cloud.client(), images=False)
    assert under_review(_row("observations", obs_id))

    _pull(cloud.client())

    assert _row("observations", obs_id)["citation"] == "desktop"


def test_the_gate_keeps_a_cloud_region_beside_a_local_move_in_review(two_desktops):
    """Round 5, finding 8."""
    from tests.test_cloud_sync_interleavings import _desktop_edit

    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20, country_code="NO")
    _desktop_edit(obs_id, gps_latitude=61.10)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), region_id="NO-03")
    client = cloud.client()
    cloud_sync._record_observation_review(obs_id)

    manual, _errors = _finalize(cloud, obs_id, obs_cloud_id)

    assert _cloud(cloud, obs_cloud_id)["region_id"] == "NO-03"
    assert manual and "gps_latitude" in {r["field"] for r in manual[0]["detail"]["field_rows"]}


def test_a_receipt_compares_an_implicit_clear_as_sent():
    """Round 5, finding 10 (the comparison input)."""
    import utils.cloud_sync_impl.observation_save_push as push
    local = {"id": 1, "genus": "Mycena", "species": "pura", "red_list_category": "LC"}
    remote = {"id": "5", "row_version": 3, "genus": "Amanita", "species": "muscaria", "red_list_category": "LC",
              "red_list_categories_json": None}
    request, carried = push.build_save_request(local, remote, {"identity"}, defaults=set())
    assert request.changes["red_list_category"] is None and "assessment" in carried


def test_a_guess_edited_during_the_resolution_is_kept(two_desktops, monkeypatch):
    """Round 5, finding 12."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", species_guess="first",
                                          notes="first")
    _set("observations", obs_id, species_guess="desktop guess", notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), species_guess="web guess", notes="web")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    real = client.save_observation_rpc

    def edit_during(request):
        from tests.test_cloud_sync_interleavings import _desktop_edit
        _desktop_edit(obs_id, species_guess="edited during the save")
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", edit_during)
    result = cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": "notes", "choice": "local"},
                  {"kind": "field", "field": "species_guess", "choice": "cloud"}],
    })

    assert _row("observations", obs_id)["species_guess"] == "edited during the save"
    assert not result["settled"], result


def test_a_no_baseline_one_sided_difference_has_a_row(two_desktops):
    """Round 5, finding 17a."""
    cloud, obs_id, obs_cloud_id = _linked(notes=None)
    cloud_sync._store_cloud_observation_snapshot(obs_cloud_id, "")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert "notes" in {r["field"] for r in detail["field_rows"]}


def test_the_cleared_note_follows_the_executors_replacement_rule(two_desktops):
    """Round 5, finding 20: a same-taxon spelling is no replacement, so the
    local assessment is not shown as cleared."""
    cloud, obs_id, obs_cloud_id = _linked(genus="Amanita", species="muscaria", red_list_category="LC")
    _set("observations", obs_id, genus="Mycena", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus="MYCENA", red_list_category="VU")
    client = cloud.client()
    _push(client, images=False)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    rows = [r for r in detail["field_rows"] if r["field"] == "red_list_category"]
    assert all(not r.get("cleared_with_dependency") for r in rows)


def test_a_preset_after_a_concurrent_edit_is_not_settled(two_desktops, monkeypatch):
    """Round 5, finding 21."""
    cloud, client, obs_id, obs_cloud_id = _notes_conflict()
    real = client.save_observation_rpc

    def edit_during(request):
        from tests.test_cloud_sync_interleavings import _desktop_edit
        _desktop_edit(obs_id, habitat="edited during the save")
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", edit_during)
    result = cloud_sync.resolve_conflict(client, obs_id, "keep_local", cloud_id=obs_cloud_id)
    assert not result["settled"], result
