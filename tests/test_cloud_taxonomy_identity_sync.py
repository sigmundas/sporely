"""The push gate for a linked observation's taxon identity (D3).

Since sync-integrity D3 the identity of a linked observation travels only as
``save_observation``'s ``p_identity`` operation, built by
``observation_save_push.build_save_request`` (D0 contract §4.1). These tests
build the real request for the identity unit and apply it to the shared
server fake (``tests/save_observation_server.py``), so each assertion names
both what the desktop asks for and what the cloud row then holds.
"""
from __future__ import annotations

import copy

from tests.save_observation_server import SaveObservationServer
from utils.cloud_sync_impl.observation_save_push import build_save_request
from utils.cloud_sync_impl.reconciliation.fields import BUNDLE_IDENTITY
from utils.taxon_identity import (
    IDENTITY_COLUMNS,
    PROOF_EXTERNAL_ID_RESOLUTION,
    PROOF_TAXONOMY_V2_ARTIFACT,
    STATE_EXTERNAL_UNRESOLVED,
    STATE_SPORELY,
    TaxonIdentity,
)

_USER = "00000000-0000-4000-8000-000000000001"


def _remote(**columns) -> dict:
    row = {
        "id": 1184, "user_id": _USER, "row_version": 3,
        "genus": None, "species": None, "common_name": None,
        "selected_sporely_taxon_id": None, "taxon_identity_state": None,
        "taxon_identity_source_system": None, "taxon_identity_namespace": None,
        "taxon_identity_external_id": None, "taxon_identity_raw_external_id": None,
        "red_list_category": None, "red_list_categories_json": None,
    }
    row.update(columns)
    return row


def _save_identity(local: dict, remote: dict):
    """The real request for a sent identity unit, applied to the server fake.

    Returns ``(p_identity, p_changes, answer status, cloud row after)``."""
    request, _carried = build_save_request(local, remote, {BUNDLE_IDENTITY})
    params = request.params()
    row = copy.deepcopy(remote)
    server = SaveObservationServer(lambda: [row], lambda: "2026-12-17T00:00:00+00:00")
    _status, body, _headers = server.save(_USER, params)
    assert not set(params["p_changes"]) & set(IDENTITY_COLUMNS), "identity never travels as plain columns"
    return params.get("p_identity"), params["p_changes"], body.get("status"), row


def _artifact_proven(sporely_taxon_id: int) -> dict:
    """Row columns for an identity proven by the taxonomy-v2 artifact."""
    return TaxonIdentity.from_taxonomy_v2_artifact(sporely_taxon_id).to_row()


def test_taxonomy_aware_observation_syncs_exact_selected_taxon():
    identity, _changes, status, row = _save_identity(
        {"id": 42, "cloud_id": "1184", **_artifact_proven(634856)}, _remote(),
    )

    assert identity["action"] == "set_sporely"
    assert identity["sporely_taxon_id"] == 634856
    assert "fallback" not in identity, "Sporely's own proof needs no unresolved fallback"
    assert status == "updated"
    assert (row["selected_sporely_taxon_id"], row["taxon_identity_state"]) == (634856, "sporely_v2")


def test_externally_resolved_identity_also_syncs():
    """A resolved namespaced external identifier is equally authoritative."""
    resolved = TaxonIdentity.unresolved_external(
        source_system="nortaxa",
        namespace="nortaxa_taxon_id",
        external_id="53482",
        raw_external_id="NBIC:53482",
    ).resolved_to(7821)
    assert resolved.identity_proof == PROOF_EXTERNAL_ID_RESOLUTION

    identity, _changes, status, row = _save_identity(
        {"id": 42, "cloud_id": "1184", **resolved.to_row()}, _remote(),
    )

    # One identity operation, keeping the provider tuple beside the concept
    # (and the unresolved fallback for a release that lacks it, #112).
    assert identity["action"] == "set_sporely"
    assert identity["sporely_taxon_id"] == 7821
    assert identity["provider"] == {
        "source_system": "nortaxa", "namespace": "nortaxa_taxon_id",
        "external_id": "53482", "raw_external_id": "NBIC:53482",
    }
    assert identity["fallback"] == "external_unresolved"
    assert status == "updated"
    assert row["selected_sporely_taxon_id"] == 7821
    assert (row["taxon_identity_source_system"], row["taxon_identity_external_id"]) == ("nortaxa", "53482")


def test_exact_taxon_sync_skips_noop_and_never_infers_from_name_text():
    # The cloud already holds exactly this identity: the request restates it
    # (no assessment clear rides along) and the server changes nothing.
    local = {"id": 42, "cloud_id": "1184", "genus": "Amanita", "species": "muscaria",
             **_artifact_proven(634856)}
    holding = _remote(
        genus="Amanita", species="muscaria", selected_sporely_taxon_id=634856,
        taxon_identity_state="sporely_v2", taxon_identity_source_system="sporely",
        taxon_identity_namespace="sporely_taxon_id", taxon_identity_external_id="634856",
    )
    identity, changes, status, row = _save_identity(local, holding)
    assert identity["sporely_taxon_id"] == 634856
    assert changes == {}
    assert status == "no_change"
    assert row["row_version"] == holding["row_version"]

    # A name with no identity evidence is never turned into a concept: the
    # name travels as a ``clear`` with the name, and no Sporely ID is sent.
    identity, _changes, status, row = _save_identity(
        {"id": 43, "cloud_id": "1184", "sporely_taxon_id": None,
         "genus": "Amanita", "species": "muscaria"},
        _remote(),
    )
    assert identity["action"] == "clear"
    assert "sporely_taxon_id" not in identity
    assert (identity["genus"], identity["species"]) == ("Amanita", "muscaria")
    assert row["selected_sporely_taxon_id"] is None


# ── Stage 2 Part A regression #7: the proof standard is provenance ──────────


def test_sync_skips_unresolved_external_identity_even_when_it_collides():
    """Regression #2 + #7 combined, and the residual risk the server cannot see.

    ``634856`` is simultaneously a real Sporely ID in the active release
    (asserted by the first test in this module) and, here, a NorTaxa external
    identifier. The server validates active-release membership, so it would
    ACCEPT this integer as ``set_sporely`` — it has no way to know the digits
    came from a different registry. Nothing server-side can catch a numeric
    collision, so the client must never send it as a Sporely concept.

    The external evidence is kept, not erased: refusing to resolve is a state,
    not grounds to destroy the source prediction.
    """
    unresolved = TaxonIdentity.unresolved_external(
        source_system="nortaxa",
        namespace="nortaxa_taxon_id",
        external_id="634856",
        raw_external_id="NBIC:634856",
    )
    assert unresolved.state == STATE_EXTERNAL_UNRESOLVED
    assert unresolved.is_proven_sporely is False

    local_row = unresolved.to_row()
    assert local_row["sporely_taxon_id"] is None
    assert local_row["taxon_identity_external_id"] == "634856"
    assert local_row["taxon_identity_raw_external_id"] == "NBIC:634856"

    identity, _changes, _status, row = _save_identity({"id": 42, "cloud_id": "1184", **local_row}, _remote())
    assert identity["action"] == "set_external_unresolved"
    assert "sporely_taxon_id" not in identity
    assert row["selected_sporely_taxon_id"] is None
    assert row["taxon_identity_state"] == "external_unresolved"
    assert (row["taxon_identity_external_id"], row["taxon_identity_raw_external_id"]) == ("634856", "NBIC:634856")


def test_sync_skips_a_raw_integer_smuggled_into_the_identity_column():
    """An unproven integer in ``sporely_taxon_id`` is not emitted.

    Covers the case where an external integer reaches the column through a
    path that recorded external provenance beside it. The provenance is what
    decides; the integer's sign and magnitude are not evidence.
    """
    identity, _changes, _status, row = _save_identity(
        {
            "id": 42,
            "cloud_id": "1184",
            "sporely_taxon_id": 634856,
            "taxon_identity_state": STATE_EXTERNAL_UNRESOLVED,
            "taxon_identity_source_system": "nortaxa",
            "taxon_identity_namespace": "nortaxa_taxon_id",
            "taxon_identity_external_id": "634856",
        },
        _remote(),
    )
    assert identity["action"] != "set_sporely"
    assert "sporely_taxon_id" not in identity
    assert row["selected_sporely_taxon_id"] is None


def test_sync_skips_a_sporely_state_with_no_recorded_proof():
    """A state claiming Sporely identity without a proof token is not trusted."""
    identity, _changes, _status, row = _save_identity(
        {
            "id": 42,
            "cloud_id": "1184",
            "sporely_taxon_id": 634856,
            "taxon_identity_state": STATE_SPORELY,
            "taxon_identity_proof": None,
        },
        _remote(),
    )
    assert identity["action"] == "clear"
    assert "sporely_taxon_id" not in identity
    assert row["selected_sporely_taxon_id"] is None


def test_sync_skips_a_legacy_integer_until_it_is_reverified():
    """A pre-Stage-2 row carries no provenance, so it is unverified.

    ``database/migrate_observations_sporely_id.py`` promotes such a row to
    ``PROOF_TAXONOMY_V2_ARTIFACT`` once the integer still verifies against
    ``taxon_min``; until then the client does not assert it as an
    owner-selected Sporely identity. This is the behaviour change that makes
    the gate mean something — grandfathering every pre-existing value would
    enforce nothing.
    """
    legacy_row = {"id": 42, "cloud_id": "1184", "sporely_taxon_id": 634856}
    assert TaxonIdentity.from_row(legacy_row).is_legacy_unverified is True

    identity, _changes, _status, row = _save_identity(dict(legacy_row), _remote())
    assert identity["action"] == "clear"
    assert "sporely_taxon_id" not in identity
    assert row["selected_sporely_taxon_id"] is None

    # After re-verification the same integer is emitted.
    identity, _changes, _status, row = _save_identity(
        {"id": 42, "cloud_id": "1184", **_artifact_proven(634856)}, _remote(),
    )
    assert (identity["action"], identity["sporely_taxon_id"]) == ("set_sporely", 634856)
    assert row["selected_sporely_taxon_id"] == 634856
    assert _artifact_proven(634856)["taxon_identity_proof"] == PROOF_TAXONOMY_V2_ARTIFACT


def test_identity_provenance_columns_are_never_pushed_as_observation_fields():
    """The cloud learns identity only through the guarded identity operation.

    Pushing provenance as ordinary observation columns would create a second,
    ungated identity channel alongside ``save_observation``'s ``p_identity``.
    """
    from utils.cloud_sync import PUSH_PAYLOAD_COLUMNS
    from utils.taxon_identity import IDENTITY_COLUMNS

    assert not (set(PUSH_PAYLOAD_COLUMNS) & set(IDENTITY_COLUMNS))
    assert not (set(PUSH_PAYLOAD_COLUMNS) & {"sporely_taxon_id"})
