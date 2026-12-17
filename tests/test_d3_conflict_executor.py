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
    assert not cloud_sync._same_taxon({**requested, "selected_sporely_taxon_id": 13}, remote)
    assert not cloud_sync._same_taxon({**requested, "species": "velutipes"}, remote)
