"""A cloud Red List belongs to the cloud's identification, not to the row.

Before D3 the push filled local NULL AI-selection and Red List fields from the
remote row (the AI gap-fill) and adopted them locally, and
had to skip that fill after a desktop re-identification so the old taxon's
category never leaked onto the new one (the observation-917 class of leak).

D3 (deletion item 11) replaces the fill with minimal payloads: a save carries
only the units the user changed, a taxon replacement carries its assessment
(the user's, or an explicit clear; D0 §4.4), and a cloud-only Red List is
applied locally from the acknowledged row. These tests keep the three
invariants on the save request the desktop builds, against a real schema.
"""
from __future__ import annotations

import pytest

from database import models, schema
from utils import cloud_sync
from utils.cloud_sync_impl.push_payloads import _analyze_observation_field_changes


@pytest.fixture
def real_db(tmp_path, monkeypatch):
    db_path = tmp_path / "sporely.db"
    monkeypatch.setattr(schema, "get_database_path", lambda: db_path)
    monkeypatch.setattr(schema, "get_reference_database_path", lambda: tmp_path / "ref.db")
    monkeypatch.setattr(schema, "get_bundled_reference_database_path", lambda: tmp_path / "bundled.db")
    monkeypatch.setattr(schema, "_migrate_reference_values", lambda *a, **k: None)
    monkeypatch.setattr(schema, "_migrate_reference_mounts_and_stains", lambda *a, **k: None)
    schema.init_database()
    return db_path


# The cloud row still carries the previous identification and ITS Red List.
_CLOUD_IDENTITY = {
    "genus": "Pholiotina",
    "species": "vexans",
    "common_name": "vrang ringerlehatt",
    "species_guess": "Pholiotina vexans",
}


def _save_plan(local_id):
    """The save the push builds when the cloud row differs from the local row
    only by the cloud identity and its Red List, against a baseline of the
    same identity synced before the Red List columns were pulled."""
    local = models.ObservationDB.get_observation(local_id)
    baseline = {**cloud_sync._observation_push_payload(local, local=True), **_CLOUD_IDENTITY,
                "id": "917", "notes": None}
    remote = {**baseline, "id": "917", "row_version": 4,
              "red_list_category": "LC", "red_list_categories_json": {"NO": "LC"}}
    changes = _analyze_observation_field_changes(local, remote, baseline)
    classification = cloud_sync.classify_units(changes)
    send = classification.units(cloud_sync.DECISION_SEND)
    request, carried = cloud_sync.build_save_request(local, remote, send, baseline_obs=baseline)
    return classification, request, carried


def test_reidentified_observation_does_not_inherit_the_old_taxons_red_list(real_db):
    local_id = models.ObservationDB.create_observation(
        date="2026-09-15",
        genus="Conocybe",
        species="rugosa",
        common_name="slank ringkjeglesopp",
        species_guess="Conocybe rugosa",
        red_list_category=None,
        red_list_categories_json=None,
    )

    classification, request, carried = _save_plan(local_id)

    assert "identity" in carried
    # The taxon replacement carries an explicit assessment clear, never the
    # previous identification's category.
    assert request.changes["red_list_category"] is None
    assert request.changes["red_list_categories_json"] is None
    assert models.ObservationDB.get_observation(local_id)["red_list_category"] is None, \
        "the old taxon's Red List is not adopted into the local row"


def test_same_identification_never_wipes_a_not_yet_pulled_red_list(real_db):
    """An unrelated desktop edit on a row that never pulled the Red List
    columns sends only that edit; the cloud's Red List is a cloud-only change
    the acknowledgement applies locally."""
    local_id = models.ObservationDB.create_observation(
        date="2026-09-15",
        genus="Pholiotina",
        species="vexans",
        common_name="vrang ringerlehatt",
        species_guess="Pholiotina vexans",
        notes="unrelated desktop edit",
    )

    classification, request, carried = _save_plan(local_id)

    assert carried == {"notes"}
    assert set(request.changes) == {"notes"}
    assert request.identity is None
    assert classification.decisions["assessment"] == cloud_sync.DECISION_APPLY_REMOTE


def test_identification_comparison_ignores_case_and_whitespace(real_db):
    local_id = models.ObservationDB.create_observation(
        date="2026-09-15",
        genus=" pholiotina ",
        species="Vexans",
        common_name="vrang ringerlehatt",
        species_guess="Pholiotina vexans",
    )

    classification, request, _carried = _save_plan(local_id)

    # The name text travels (the server compares it exactly, D0 §4.4), and
    # with it the cloud's own assessment of the same taxon, never a clear.
    assert request.identity["action"] == "clear"
    assert request.changes["red_list_category"] == "LC"
    assert request.changes["red_list_categories_json"] == {"NO": "LC"}
