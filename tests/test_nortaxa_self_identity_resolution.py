"""NorTaxa self-identity resolution.

A NorTaxa-only concept (one anchored by a NorTaxa usage, with no reviewed
bridge to COL) resolves through its own ``(nortaxa, nortaxa_taxon_id, X)``
tuple. Approved bridges still take precedence, a tuple naming two concepts
stays unresolved, and nothing here asserts equivalence with any other concept.

The dialog tests cover the owner's real case: an Artsorakel suggestion the
observer then overrides must leave no identity from the suggestion, and an
explicit picker selection keeps exactly the selected concept.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from database.taxon_lookup import (
    TaxonLookupService,
    resolve_installed_external_identity,
)
from database.vernacular_db import VernacularDB
from utils import taxonomy_v2
from utils.taxon_identity import (
    PROOF_EXTERNAL_ID_RESOLUTION,
    PROOF_TAXONOMY_V2_ARTIFACT,
    STATE_SPORELY,
    TaxonIdentity,
)
from ui.taxon_input_controller import ROLE_TAXON_CHOICE

NORTAXA = dict(source_system="nortaxa", namespace="nortaxa_taxon_id")
SELF = "taxon_min.canonical_source_usage"
BRIDGE = "taxon_external_id_text_min"


# ── The resolver, on a synthetic artifact ────────────────────────────────────


@pytest.fixture
def artifact(tmp_path: Path) -> Path:
    path = tmp_path / "artifact.sqlite3"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE taxonomy_meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO taxonomy_meta VALUES ('taxonomy_schema_version', '2'),
                                         ('content_release_id', 'tax-test-01');
        CREATE TABLE taxon_min (taxon_id INTEGER PRIMARY KEY,
                                canonical_scientific_name TEXT, taxon_rank TEXT,
                                canonical_source_system TEXT, canonical_external_id TEXT);
        INSERT INTO taxon_min VALUES
            -- A NorTaxa-only concept and its same-name COL concept: distinct.
            (624659, 'Panaeolina foenisecii', 'species', 'nortaxa', '52330'),
            (40673, 'Panaeolina foenisecii', 'species', 'col_xr', '4C943'),
            -- A reviewed bridge, plus an anchor sharing the bridged id.
            (7821, 'Entoloma conferendum', 'species', 'col_xr', '39ZCL'),
            (624000, 'Entoloma conferendum', 'species', 'nortaxa', '53482'),
            -- Two anchors claiming one id: never chosen between.
            (625000, 'Alpha one', 'species', 'nortaxa', '55555'),
            (625001, 'Alpha two', 'species', 'nortaxa', '55555');
        CREATE TABLE taxon_external_id_text_min (taxon_id INTEGER, source_system TEXT,
                                                 namespace TEXT, external_id TEXT);
        INSERT INTO taxon_external_id_text_min VALUES
            (7821, 'nortaxa', 'nortaxa_taxon_id', '53482');
        """
    )
    conn.commit()
    conn.close()
    return path


def test_a_nortaxa_only_concept_resolves_through_its_own_id(artifact):
    concept = resolve_installed_external_identity(artifact, external_id="52330", **NORTAXA)
    assert concept is not None
    assert (concept.sporely_taxon_id, concept.scientific_name, concept.resolved_through) == (
        624659, "Panaeolina foenisecii", SELF)


def test_an_approved_bridge_takes_precedence_over_an_anchor(artifact):
    concept = resolve_installed_external_identity(artifact, external_id="53482", **NORTAXA)
    assert (concept.sporely_taxon_id, concept.resolved_through) == (7821, BRIDGE)


def test_two_anchors_with_one_id_stay_unresolved(artifact):
    assert resolve_installed_external_identity(artifact, external_id="55555", **NORTAXA) is None


@pytest.mark.parametrize("source_system, namespace, external_id", [
    ("nortaxa", "nortaxa_dwc_id", "52330"),     # a different NorTaxa namespace
    ("col_xr", "col_usage_id", "4C943"),         # not a source-identity namespace
    ("nortaxa", "nortaxa_taxon_id", "624659"),   # a Sporely id is not a NorTaxa id
])
def test_only_the_nortaxa_taxon_id_namespace_resolves_by_source_identity(
    artifact, source_system, namespace, external_id,
):
    assert resolve_installed_external_identity(
        artifact, source_system=source_system, namespace=namespace,
        external_id=external_id) is None


def test_an_artifact_without_canonical_columns_still_resolves_bridges(tmp_path):
    path = tmp_path / "old.sqlite3"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE taxonomy_meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO taxonomy_meta VALUES ('taxonomy_schema_version', '2'),
                                         ('content_release_id', 'tax-old');
        CREATE TABLE taxon_min (taxon_id INTEGER PRIMARY KEY,
                                canonical_scientific_name TEXT, taxon_rank TEXT);
        INSERT INTO taxon_min VALUES (7821, 'Entoloma conferendum', 'species');
        CREATE TABLE taxon_external_id_text_min (taxon_id INTEGER, source_system TEXT,
                                                 namespace TEXT, external_id TEXT);
        INSERT INTO taxon_external_id_text_min VALUES
            (7821, 'nortaxa', 'nortaxa_taxon_id', '53482');
        """
    )
    conn.commit()
    conn.close()
    assert resolve_installed_external_identity(path, external_id="53482", **NORTAXA).sporely_taxon_id == 7821
    assert resolve_installed_external_identity(path, external_id="52330", **NORTAXA) is None


# ── The controller's provider commit ─────────────────────────────────────────


@pytest.fixture
def controller(artifact):
    from PySide6.QtWidgets import QApplication, QLineEdit
    from ui.taxon_input_controller import TaxonInputController

    QApplication.instance() or QApplication([])
    return TaxonInputController(
        lookup=TaxonLookupService(vernacular_db=VernacularDB(artifact)),
        genus_input=QLineEdit(), species_input=QLineEdit(),
        scientific_name_input=QLineEdit(),
    )


def _provider(raw, name):
    return TaxonIdentity.from_prefixed_external_id(raw, scientific_name=name, rank="species")


def test_controller_binds_a_nortaxa_only_suggestion_and_names_the_path(controller):
    assert controller.commit_provider_identity(
        _provider("NBIC:52330", "Panaeolina foenisecii"), genus="Panaeolina", species="foenisecii")
    identity = controller.committed_identity()
    assert identity.is_proven_sporely
    assert (identity.state, identity.identity_proof, identity.sporely_taxon_id) == (
        STATE_SPORELY, PROOF_EXTERNAL_ID_RESOLUTION, 624659)
    assert (identity.source_system, identity.namespace, identity.external_id,
            identity.raw_external_id) == ("nortaxa", "nortaxa_taxon_id", "52330", "NBIC:52330")
    assert identity.provenance == f"taxonomy_v2:tax-test-01:{SELF}"


def test_a_bridged_suggestion_keeps_its_bridge_provenance(controller):
    assert controller.commit_provider_identity(
        _provider("NBIC:53482", "Entoloma conferendum"), genus="Entoloma", species="conferendum")
    assert controller.committed_identity().provenance == f"taxonomy_v2:tax-test-01:{BRIDGE}"


def test_overriding_the_suggested_species_drops_the_suggestion_identity(controller):
    assert controller.commit_provider_identity(
        _provider("NBIC:52330", "Panaeolina foenisecii"), genus="Panaeolina", species="foenisecii")
    controller.genus_input.setText("Panaeolus")
    controller.species_input.setText("reticulatus")
    assert controller.committed_snapshot() is None
    identity = controller.committed_identity()
    assert identity.sporely_taxon_id is None
    assert identity.external_id is None and identity.raw_external_id is None


# ── The real live path, against the shipped artifact ─────────────────────────


@pytest.fixture(scope="module")
def shipped_artifact(tmp_path_factory) -> Path:
    """The tracked bundle, installed by the app's own installer."""
    return taxonomy_v2.ensure_installed(app_data_dir=tmp_path_factory.mktemp("shipped-taxonomy"))


#: NorTaxa synonym ids that anchor their own synonym-status concept and are
#: also a synonym id of the concept carrying their accepted name. NorTaxa
#: (release 1.292, ``acceptedNameUsageID``) names that accepted id, so they
#: resolve by NorTaxa's own synonymy, not by a collision (checked 2026-11-04):
#: synonym id -> (NorTaxa accepted id, concept that carries it).
SYNONYM_ANCHORS = {
    "62451": ("300363", 614211),   # Clavulina cristata var. incarnata -> Clavulina incarnata
    "67495": ("223201", 154532),   # Ascocoryne solitaria -> Ascocoryne albida
    "67718": ("300252", 113094),   # Belonidium leucostomum -> Solenopezia leucostoma
    "69728": ("300345", 51346),    # Arctopeltis thuleana -> Polyozosia thuleana
    "70320": ("300345", 51346),    # Lecanora thuleana -> Polyozosia thuleana
    "70995": ("70986", 114873),    # Megalospora marginiflexa -> Megaloblastenia marginiflexa
}


def test_shipped_release_anchor_id_collisions_are_the_intended_ones(shipped_artifact):
    """The precedence rule decides only where a release means it to. Since
    tax-2026.10.31-01 a name association carries a member's own NorTaxa id
    onto its primary (ADR 0006), so those collisions are intended. The only
    other anchor ids that collide are ``SYNONYM_ANCHORS``; no two NorTaxa-only
    concepts share an id."""
    conn = sqlite3.connect(f"file:{shipped_artifact}?mode=ro", uri=True)
    try:
        unexpected = conn.execute(
            "SELECT e.external_id FROM taxon_external_id_text_min e JOIN taxon_min t "
            "ON t.canonical_source_system = 'nortaxa' AND t.canonical_external_id = e.external_id "
            "WHERE e.source_system = 'nortaxa' AND e.namespace = 'nortaxa_taxon_id' "
            "AND NOT (e.note LIKE 'name_association:%' AND EXISTS (SELECT 1 FROM taxon_association_min x "
            "  WHERE x.member_taxon_id = t.taxon_id AND x.primary_taxon_id = e.taxon_id)) "
            "ORDER BY 1"
        ).fetchall()
        shared = conn.execute(
            "SELECT COUNT(*) FROM (SELECT canonical_external_id FROM taxon_min "
            "WHERE canonical_source_system = 'nortaxa' "
            "GROUP BY canonical_external_id HAVING COUNT(*) > 1)"
        ).fetchone()[0]
    finally:
        conn.close()
    assert [row[0] for row in unexpected] == sorted(SYNONYM_ANCHORS)
    assert shared == 0


@pytest.mark.parametrize("synonym_id", sorted(SYNONYM_ANCHORS))
def test_a_synonym_anchor_resolves_to_the_concept_with_its_accepted_name(shipped_artifact, synonym_id):
    """The id's own concept is a NorTaxa synonym; the concept it resolves to
    carries the id as a synonym and NorTaxa's accepted id as accepted."""
    accepted_id, target = SYNONYM_ANCHORS[synonym_id]
    conn = sqlite3.connect(f"file:{shipped_artifact}?mode=ro", uri=True)
    try:
        own_status = conn.execute(
            "SELECT taxonomic_status FROM taxon_min WHERE canonical_source_system = 'nortaxa' "
            "AND canonical_external_id = ?", (synonym_id,)).fetchone()
        roles = dict(conn.execute(
            "SELECT external_id, id_role FROM taxon_external_id_text_min WHERE taxon_id = ? "
            "AND source_system = 'nortaxa' AND namespace = 'nortaxa_taxon_id' AND external_id IN (?, ?)",
            (target, synonym_id, accepted_id)).fetchall())
    finally:
        conn.close()
    assert own_status == ("synonym",)
    assert roles == {synonym_id: "synonym", accepted_id: "accepted"}
    resolved = resolve_installed_external_identity(
        shipped_artifact, source_system="nortaxa", namespace="nortaxa_taxon_id", external_id=synonym_id)
    assert resolved is not None and resolved.sporely_taxon_id == target


@pytest.fixture
def qapp():
    from PySide6.QtWidgets import QApplication
    return QApplication.instance() or QApplication([])


def _artsorakel_prediction(raw, name):
    """The shape the Artsorakel API actually returns (recorded on the owner's
    observation 1032): the prefixed id is only in ``scientific_name_id``, and
    ``scientific_name_id_shared`` is a GBIF id. No ``taxonId`` / ``id`` keys."""
    return {"name": name, "scientificName": name, "scientific_name": name,
            "probability": 0.54301, "vernacularName": "",
            "scientific_name_id": raw, "scientific_name_id_shared": "GBIF:2526698",
            "scientific_name_shared": name, "infoUrl": "https://artsdatabanken.no/Taxon/35142"}


def _copy_artsorakel(monkeypatch, qapp, tmp_path, artifact, raw, name):
    from tests.test_observation_details_ai_copy_and_vernacular_autofill import (
        _build_dialog,
        _select_prediction,
    )
    dialog = _build_dialog(monkeypatch, qapp, tmp_path=tmp_path, taxonomy_db_path=artifact)
    _select_prediction(dialog, _artsorakel_prediction(raw, name), source="arts")
    dialog._on_ai_copy_to_taxonomy("arts")
    qapp.processEvents()
    return dialog


def test_live_artsorakel_copy_of_a_nortaxa_only_id_binds_the_nortaxa_concept(
    monkeypatch, qapp, tmp_path, shipped_artifact,
):
    dialog = _copy_artsorakel(monkeypatch, qapp, tmp_path, shipped_artifact,
                              "NBIC:137886", "Parasola conopilea")
    try:
        data = dialog.get_data()
        assert (data["genus"], data["species"]) == ("Parasola", "conopilea")
        assert data["sporely_taxon_id"] == 622011
        assert data["taxon_identity_proof"] == PROOF_EXTERNAL_ID_RESOLUTION
        assert (data["taxon_identity_source_system"], data["taxon_identity_namespace"],
                data["taxon_identity_external_id"]) == ("nortaxa", "nortaxa_taxon_id", "137886")
        shipped = taxonomy_v2.load_manifest().content_release_id
        assert data["taxon_identity_provenance"] == f"taxonomy_v2:{shipped}:{SELF}"
        assert dialog._current_ai_selected_fields["ai_selected_taxon_id"] == "NBIC:137886"
    finally:
        dialog._cleanup_dialog_threads()
        dialog.deleteLater()


@pytest.mark.parametrize("country, expected_category", [
    ("no", "LC"),   # the local assessment for the bound concept
    ("", None),     # no area: no local category (determine_redlist_area)
])
def test_a_binding_artsorakel_copy_keeps_its_red_list_snapshot(
    monkeypatch, qapp, tmp_path, shipped_artifact, country, expected_category,
):
    """Binding the suggestion's identity must not wipe the Red List snapshot
    the same suggestion carried: the identity commit clears the Red List for
    an identity change, so it has to run before the snapshot is applied."""
    from tests.test_observation_details_ai_copy_and_vernacular_autofill import (
        _build_dialog,
        _select_prediction,
    )
    dialog = _build_dialog(monkeypatch, qapp, tmp_path=tmp_path, taxonomy_db_path=shipped_artifact)
    try:
        dialog._location_country_code = country
        prediction = {**_artsorakel_prediction("NBIC:137886", "Parasola conopilea"),
                      "redListCategory": "LC", "redListCategories": {"NO": "LC"}}
        _select_prediction(dialog, prediction, source="arts")
        dialog._on_ai_copy_to_taxonomy("arts")
        for _ in range(5):
            qapp.processEvents()
        data = dialog.get_data()
        assert data["sporely_taxon_id"] == 622011
        assert data["red_list_categories_json"] == '{"NO": "LC"}'
        assert data["red_list_category"] == expected_category
    finally:
        dialog._cleanup_dialog_threads()
        dialog.deleteLater()


def test_live_artsorakel_copy_of_nbic_52330_binds_the_association_primary(
    monkeypatch, qapp, tmp_path, shipped_artifact,
):
    """Observation 1032's species. Since tax-2026.10.31-01 NorTaxa 624659 is
    associated with COL 40673 by name (ADR 0006): the copy binds the primary
    and records the association in its provenance."""
    dialog = _copy_artsorakel(monkeypatch, qapp, tmp_path, shipped_artifact,
                              "NBIC:52330", "Panaeolina foenisecii")
    try:
        data = dialog.get_data()
        assert (data["genus"], data["species"]) == ("Panaeolina", "foenisecii")
        assert data["sporely_taxon_id"] == 40673
        assert data["taxon_identity_proof"] == PROOF_EXTERNAL_ID_RESOLUTION
        assert (data["taxon_identity_source_system"], data["taxon_identity_namespace"],
                data["taxon_identity_external_id"]) == ("nortaxa", "nortaxa_taxon_id", "52330")
        assert "name_association:exact_accepted_name" in data["taxon_identity_provenance"]
        # Observation 1032's defect: the suggestion's id was never recorded.
        assert dialog._current_ai_selected_fields["ai_selected_taxon_id"] == "NBIC:52330"
    finally:
        dialog._cleanup_dialog_threads()
        dialog.deleteLater()


def test_overriding_an_artsorakel_suggestion_then_picking_keeps_only_the_pick(
    monkeypatch, qapp, tmp_path, shipped_artifact,
):
    """The owner's case: Artsorakel suggests *Russula sanguinea* (NorTaxa
    57843, concept 626870, associated by name with COL 62510 since
    tax-2026.10.31-01, so the copy binds 62510); the observer overrides it with
    *R. emetica* and then explicitly picks the COL concept 61951 — not the
    same-name NorTaxa concept 626835."""
    dialog = _copy_artsorakel(monkeypatch, qapp, tmp_path, shipped_artifact,
                              "NBIC:57843", "Russula sanguinea")
    try:
        assert dialog.get_data()["sporely_taxon_id"] == 62510

        dialog.species_input.setText("emetica")
        qapp.processEvents()
        overridden = dialog.get_data()
        assert overridden["sporely_taxon_id"] is None
        assert overridden.get("taxon_identity_external_id") in (None, "")
        # The suggestion stays on record as history only.
        assert dialog._current_ai_selected_fields["ai_selected_taxon_id"] == "NBIC:57843"

        controller = dialog._taxon_controller
        dialog.scientific_name_input.setText("Russula emetica")
        controller.refresh_scientific_suggestions()
        model = controller._scientific_model
        rows = [model.item(r) for r in range(model.rowCount())]
        pick = next(item for item in rows
                    if (item.data(ROLE_TAXON_CHOICE) or {}).get("sporely_taxon_id") == 61951)
        controller.on_scientific_name_selected(model.indexFromItem(pick))
        qapp.processEvents()

        picked = dialog.get_data()
        assert (picked["genus"], picked["species"]) == ("Russula", "emetica")
        assert picked["sporely_taxon_id"] == 61951
        assert picked["taxon_identity_proof"] == PROOF_TAXONOMY_V2_ARTIFACT
        # The stored tuple is the picked concept's own, not the suggestion's.
        assert picked["taxon_identity_source_system"] != "nortaxa"
        assert picked["taxon_identity_external_id"] == "61951"
        assert picked.get("taxon_identity_raw_external_id") != "NBIC:57843"
    finally:
        dialog._cleanup_dialog_threads()
        dialog.deleteLater()


def test_artsorakel_scientific_name_id_is_the_prediction_id():
    from ui.observations_tab import _normalize_ai_prediction_taxon

    taxon = _normalize_ai_prediction_taxon(
        _artsorakel_prediction("NBIC:52330", "Panaeolina foenisecii"), source="arts")
    assert taxon["id"] == "NBIC:52330"   # never the GBIF ``scientific_name_id_shared``
    legacy = _normalize_ai_prediction_taxon(
        {"scientificName": "Entoloma conferendum", "taxonId": "NBIC:53482",
         "scientific_name_id": "NBIC:1"}, source="arts")
    assert legacy["id"] == "NBIC:53482"  # an explicit taxon id still wins
    inat = _normalize_ai_prediction_taxon({"name": "Amanita muscaria", "id": 48715}, source="inat")
    assert inat["id"] == 48715


# ── Sync consequence ─────────────────────────────────────────────────────────
#
# D3: the identity reaches the cloud only as ``save_observation``'s
# ``p_identity`` (D0 §4). The server owns the release decision: a concept its
# active release lacks is answered ``preserved_unresolved`` (a non-Sporely
# tuple with the ``external_unresolved`` fallback) or ``refused``; the desktop
# keeps its proven identity and records the settled pair
# (``utils/cloud_sync_impl/identity_refusals.py``). Real ``sync_all`` against
# the D0 server fake (harness in ``test_live_provider_identity_resolution``).

#: The scoped cloud release: COL concepts only, no NorTaxa-only concept.
CLOUD_RELEASE = {7821, 40673}
_TUPLE_52330 = {"source_system": "nortaxa", "namespace": "nortaxa_taxon_id",
                "external_id": "52330", "raw_external_id": "NBIC:52330"}
_SET_624659 = {"action": "set_sporely", "sporely_taxon_id": 624659, "genus": "Panaeolina",
               "species": "foenisecii", "common_name": None, "provider": _TUPLE_52330,
               "fallback": "external_unresolved"}


def _self_resolved():
    return _provider("NBIC:52330", "Panaeolina foenisecii").resolved_to(
        624659, provenance=f"taxonomy_v2:tax-2026.10.07-01:{SELF}")


@pytest.fixture
def cloud(tmp_path, monkeypatch, artifact):
    """A synced desktop whose installed release is the synthetic artifact,
    and a cloud whose release lacks 624659."""
    from tests.test_live_provider_identity_resolution import _cloud_class, sync_profile

    sync_profile(tmp_path, monkeypatch, artifact=artifact)
    fake = _cloud_class()(first_id=917)
    fake.saves.release_taxa = set(CLOUD_RELEASE)
    return fake


def _refusal_record(cloud_id):
    from utils.cloud_sync_impl.identity_refusals import _load_identity_release_refusal

    return _load_identity_release_refusal(cloud_id)


def _local_identity(local_id) -> TaxonIdentity:
    from database import models

    return TaxonIdentity.from_row(models.ObservationDB.get_observation(local_id))


def test_a_concept_missing_from_the_cloud_release_preserves_its_tuple_instead_of_failing(cloud):
    """The scoped cloud release lacks every NorTaxa-only concept. The desktop
    sends its concept with the tuple and the fallback; the server keeps the
    tuple as external_unresolved; the push does not fail, the name is not
    touched, the local proven identity stays, and the settled pair is
    recorded so the next sync sends nothing."""
    from tests.test_live_provider_identity_resolution import commit_identity, linked_observation, run_sync

    local_id, cloud_id = linked_observation(cloud, name="Panaeolina foenisecii", date="2026-10-18")
    since = len(cloud.rpcs)
    commit_identity(local_id, _self_resolved())
    assert run_sync(cloud)["errors"] == []

    assert cloud.identity_saves(since) == [_SET_624659]
    row = cloud.rows[cloud_id]
    assert (row["selected_sporely_taxon_id"], row["taxon_identity_state"], row["taxon_identity_source_system"],
            row["taxon_identity_namespace"], row["taxon_identity_external_id"],
            row["taxon_identity_raw_external_id"]) == (
        None, "external_unresolved", "nortaxa", "nortaxa_taxon_id", "52330", "NBIC:52330")
    assert (row["genus"], row["species"]) == ("Panaeolina", "foenisecii")
    local = _local_identity(local_id)
    assert (local.sporely_taxon_id, local.identity_proof) == (624659, PROOF_EXTERNAL_ID_RESOLUTION)
    assert _refusal_record(cloud_id) == {"local": "sporely:624659|nortaxa:nortaxa_taxon_id:52330",
                                         "cloud": "external:nortaxa:nortaxa_taxon_id:52330"}
    since = len(cloud.rpcs)
    assert run_sync(cloud)["errors"] == []
    assert cloud.sent_saves(since) == []
    assert cloud.identity_outside_save() == [] and cloud.other_rpcs() == []


def test_a_tuple_the_cloud_already_holds_is_not_rewritten(cloud):
    """The cloud already holds the tuple unresolved: the desktop's concept is
    offered once, the server preserves what is there, and the row is not
    written (its version does not move)."""
    from tests.test_live_provider_identity_resolution import commit_identity, linked_observation, run_sync

    local_id, cloud_id = linked_observation(cloud, name="Panaeolina foenisecii", date="2026-10-18")
    cloud.edit_elsewhere(cloud_id, selected_sporely_taxon_id=None, taxon_identity_state="external_unresolved",
                         taxon_identity_source_system="nortaxa", taxon_identity_namespace="nortaxa_taxon_id",
                         taxon_identity_external_id="52330", taxon_identity_raw_external_id="NBIC:52330")
    assert run_sync(cloud)["errors"] == []
    before = dict(cloud.rows[cloud_id])
    since = len(cloud.rpcs)
    commit_identity(local_id, _self_resolved())
    assert run_sync(cloud)["errors"] == []

    assert cloud.identity_saves(since) == [_SET_624659]
    assert cloud.rows[cloud_id] == before
    assert _refusal_record(cloud_id)["cloud"] == "external:nortaxa:nortaxa_taxon_id:52330"
    since = len(cloud.rpcs)
    assert run_sync(cloud)["errors"] == []
    assert cloud.sent_saves(since) == []


def test_a_picker_selected_concept_missing_from_the_cloud_stays_local_without_failing(cloud):
    """A picker selection carries no provider tuple to fall back to: the
    server refuses it, the push does not fail, nothing is written to the
    cloud row, and the selection stays local, recorded as refused."""
    from tests.test_live_provider_identity_resolution import commit_identity, linked_observation, run_sync

    local_id, cloud_id = linked_observation(cloud, name="Panaeolina foenisecii", date="2026-10-18")
    before = dict(cloud.rows[cloud_id])
    since = len(cloud.rpcs)
    picked = TaxonIdentity.from_taxonomy_v2_artifact(624659, scientific_name="Panaeolina foenisecii",
                                                     rank="species")
    commit_identity(local_id, picked)
    assert run_sync(cloud)["errors"] == []

    sent, name_only = cloud.identity_saves(since)
    assert (sent["action"], sent["sporely_taxon_id"]) == ("set_sporely", 624659)
    assert "fallback" not in sent and sent["provider"]["source_system"] == "sporely"
    # After the refusal the rest goes at the same version: here only the
    # name, as a plain-name identity (the cloud holds no concept to clear).
    assert name_only == {"action": "clear", "genus": "Panaeolina", "species": "foenisecii", "common_name": None}
    assert cloud.rows[cloud_id] == before
    local = _local_identity(local_id)
    assert (local.sporely_taxon_id, local.identity_proof) == (624659, PROOF_TAXONOMY_V2_ARTIFACT)
    assert _refusal_record(cloud_id) == {"local": "sporely:624659", "cloud": ""}
    since = len(cloud.rpcs)
    assert run_sync(cloud)["errors"] == []
    assert cloud.identity_saves(since) == []


def test_a_new_observation_preserves_its_tuple_once_after_the_create(cloud):
    """A new observation is created without its identity; the identity
    follows as one versioned save at version 1 (D0 §10), and the server's
    preserved_unresolved does not fail the create."""
    from database import models
    from tests.test_live_provider_identity_resolution import run_sync

    local_id = models.ObservationDB.create_observation(
        date="2026-10-18", genus="Panaeolina", species="foenisecii", **_self_resolved().to_row())
    assert run_sync(cloud)["errors"] == []

    cloud_id = str(models.ObservationDB.get_observation(local_id)["cloud_id"])
    (post,) = cloud.posts
    assert post.get("selected_sporely_taxon_id") is None and post.get("taxon_identity_external_id") is None
    saves = cloud.sent_saves()
    assert [s["p_identity"] for s in saves] == [_SET_624659]
    assert saves[0]["p_expected_row_version"] == 1
    row = cloud.rows[cloud_id]
    assert (row["selected_sporely_taxon_id"], row["taxon_identity_state"], row["taxon_identity_external_id"]) == (
        None, "external_unresolved", "52330")
    assert _local_identity(local_id).sporely_taxon_id == 624659
    since = len(cloud.rpcs)
    assert run_sync(cloud)["errors"] == []
    assert cloud.sent_saves(since) == []


@pytest.mark.parametrize("status, code, hint, message", [
    (403, "42501", "not_owner", "observation not found or caller does not own it"),
    (400, "22023", "invalid_identity", "an external_unresolved identity cannot carry a selected_sporely_taxon_id"),
])
def test_any_other_refusal_still_fails_the_push(cloud, status, code, hint, message):
    """Only the release decision is an answer the push survives; any other
    rejection of the identity save fails the observation's push: an error
    is reported, the cloud row is not written and the row is not synced."""
    from database import models
    from tests.test_live_provider_identity_resolution import commit_identity, linked_observation, run_sync
    from utils.cloud_sync_impl.errors import CloudWriteRejectedError

    local_id, cloud_id = linked_observation(cloud, name="Panaeolina foenisecii", date="2026-10-18")
    before = dict(cloud.rows[cloud_id])
    commit_identity(local_id, _self_resolved())
    sent = []

    def rejecting(request):
        sent.append(request.params())
        raise CloudWriteRejectedError("RPC save_observation failed", status_code=status, code=code,
                                      message=message, hint=hint)
    cloud.save_observation_rpc = rejecting

    result = run_sync(cloud)
    assert [p["p_identity"] for p in sent] == [_SET_624659]
    assert result["errors"], result
    assert cloud.rows[cloud_id] == before
    assert models.ObservationDB.get_observation(local_id)["sync_status"] != "synced"
    assert _refusal_record(cloud_id) == {}


def test_a_self_resolved_identity_sends_its_own_concept_id_in_the_save(cloud):
    """With its NorTaxa tuple and the verbatim Artsorakel value, so another
    desktop can verify it (``_verified_cloud_selection``)."""
    from tests.test_live_provider_identity_resolution import commit_identity, linked_observation, run_sync

    cloud.saves.release_taxa = None  # a cloud release holding the concept
    local_id, cloud_id = linked_observation(cloud, name="Panaeolina foenisecii", date="2026-10-18")
    since = len(cloud.rpcs)
    commit_identity(local_id, _self_resolved())
    assert run_sync(cloud)["errors"] == []

    assert cloud.identity_saves(since) == [_SET_624659]
    row = cloud.rows[cloud_id]
    assert (row["selected_sporely_taxon_id"], row["taxon_identity_state"], row["taxon_identity_source_system"],
            row["taxon_identity_namespace"], row["taxon_identity_external_id"],
            row["taxon_identity_raw_external_id"]) == (
        624659, "sporely_v2", "nortaxa", "nortaxa_taxon_id", "52330", "NBIC:52330")
    assert _refusal_record(cloud_id) == {}
