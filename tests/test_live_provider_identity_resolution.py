"""Live provider identity resolution through taxonomy-v2 (0.9.23).

The original closeout regression: an Artsorakel copy of ``NBIC:53482`` /
*Entoloma conferendum* was recorded as an unresolved (or lost) identity even
though the taxonomy knows the concept. The live identification path now
offers the provider's namespaced tuple to the installed artifact's
authoritative bridge table; an exact mapping commits the canonical concept
with ``external_id_resolution`` proof, and anything else stays
``external_unresolved`` with the provider's name and identifier intact.
"""
from __future__ import annotations
from tests.sync_state_helpers import inventory_from_photo_rows, inventory_from_reads  # noqa: E402

import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from database.taxon_lookup import (
    TaxonLookupService,
    resolve_installed_external_identity,
)
from database.vernacular_db import VernacularDB
from utils import taxonomy_v2
from utils.taxon_identity import (
    PROOF_EXTERNAL_ID_RESOLUTION,
    STATE_EXTERNAL_UNRESOLVED,
    STATE_SPORELY,
    TaxonIdentity,
)

NORTAXA = dict(source_system="nortaxa", namespace="nortaxa_taxon_id")


# ── The resolver, on a synthetic artifact ────────────────────────────────────


@pytest.fixture
def synthetic_artifact(tmp_path: Path) -> Path:
    path = tmp_path / "artifact.sqlite3"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE taxonomy_meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO taxonomy_meta VALUES ('taxonomy_schema_version', '2'),
                                         ('content_release_id', 'tax-test-01');
        CREATE TABLE taxon_min (taxon_id INTEGER PRIMARY KEY,
                                canonical_scientific_name TEXT, taxon_rank TEXT);
        INSERT INTO taxon_min VALUES (7821, 'Entoloma conferendum', 'species'),
                                     (4242, 'Amanita muscaria', 'species'),
                                     (100, 'Alpha one', 'species'),
                                     (101, 'Alpha two', 'species');
        CREATE TABLE taxon_external_id_text_min (taxon_id INTEGER, source_system TEXT,
                                                 namespace TEXT, external_id TEXT);
        INSERT INTO taxon_external_id_text_min VALUES
            (7821, 'nortaxa', 'nortaxa_taxon_id', '53482'),
            (100, 'nortaxa', 'nortaxa_taxon_id', '77777'),
            (101, 'nortaxa', 'nortaxa_taxon_id', '77777'),
            (9999, 'nortaxa', 'nortaxa_taxon_id', '88888');
        -- The namespace-lost legacy table must never be consulted.
        CREATE TABLE taxon_external_id_min (taxon_id INTEGER, source_system TEXT,
                                            external_id INTEGER);
        INSERT INTO taxon_external_id_min VALUES (7821, 'artsdatabanken', 11111);
        """
    )
    conn.commit()
    conn.close()
    return path


def test_exact_bridge_resolves_to_its_concept(synthetic_artifact):
    concept = resolve_installed_external_identity(synthetic_artifact, external_id="53482", **NORTAXA)
    assert concept is not None
    assert (concept.sporely_taxon_id, concept.scientific_name, concept.release_id) == (
        7821, "Entoloma conferendum", "tax-test-01")


@pytest.mark.parametrize("external_id, why", [
    ("99999", "no mapping"),
    ("4242", "numeric collision with a real concept id"),
    ("11111", "only the legacy namespace-lost integer table has it"),
    ("77777", "ambiguous: two concepts"),
    ("88888", "maps to a concept outside the release"),
])
def test_anything_short_of_one_exact_member_concept_is_unresolved(synthetic_artifact, external_id, why):
    assert resolve_installed_external_identity(
        synthetic_artifact, external_id=external_id, **NORTAXA) is None, why


def test_wrong_namespace_does_not_resolve(synthetic_artifact):
    assert resolve_installed_external_identity(
        synthetic_artifact, source_system="nortaxa", namespace="nortaxa_dwc_id",
        external_id="53482") is None


def test_pre_v2_databases_resolve_nothing(tmp_path, synthetic_artifact):
    legacy = tmp_path / "legacy.sqlite3"
    sqlite3.connect(legacy).close()
    assert resolve_installed_external_identity(legacy, external_id="53482", **NORTAXA) is None
    conn = sqlite3.connect(synthetic_artifact)
    conn.execute("DELETE FROM taxonomy_meta WHERE key = 'taxonomy_schema_version'")
    conn.commit()
    conn.close()
    assert resolve_installed_external_identity(synthetic_artifact, external_id="53482", **NORTAXA) is None
    assert resolve_installed_external_identity(None, external_id="53482", **NORTAXA) is None


# ── The controller's provider commit ─────────────────────────────────────────


@pytest.fixture
def controller_for(synthetic_artifact):
    from PySide6.QtWidgets import QApplication, QLineEdit
    from ui.taxon_input_controller import TaxonInputController

    QApplication.instance() or QApplication([])

    def build(db_path):
        lookup = TaxonLookupService(vernacular_db=VernacularDB(db_path)) if db_path else None
        return TaxonInputController(
            lookup=lookup, genus_input=QLineEdit(), species_input=QLineEdit(),
            scientific_name_input=QLineEdit(),
        )
    return build


def _provider(raw, name):
    return TaxonIdentity.from_prefixed_external_id(raw, scientific_name=name, rank="species")


def test_controller_binds_an_exact_bridge_with_resolution_proof(controller_for, synthetic_artifact):
    controller = controller_for(synthetic_artifact)
    assert controller.commit_provider_identity(
        _provider("NBIC:53482", "Entoloma conferendum"), genus="Entoloma", species="conferendum")
    snap = controller.committed_snapshot()
    identity = TaxonIdentity.from_row(snap)
    assert identity.is_proven_sporely
    assert (identity.state, identity.identity_proof, identity.sporely_taxon_id) == (
        STATE_SPORELY, PROOF_EXTERNAL_ID_RESOLUTION, 7821)
    assert (identity.source_system, identity.namespace, identity.external_id) == (
        "nortaxa", "nortaxa_taxon_id", "53482")
    assert identity.raw_external_id == "NBIC:53482"
    assert (snap["genus"], snap["species"], snap["scientific_name"]) == (
        "Entoloma", "conferendum", "Entoloma conferendum")
    assert snap["canonical_scientific_name"] == "Entoloma conferendum"


@pytest.mark.parametrize("raw", ["NBIC:99999", "NBIC:4242", "NBIC:11111", "NBIC:77777"])
def test_controller_keeps_an_unbridged_provider_identity_unresolved(controller_for, synthetic_artifact, raw):
    controller = controller_for(synthetic_artifact)
    assert controller.commit_provider_identity(_provider(raw, "Entoloma dubium"),
                                               genus="Entoloma", species="dubium")
    snap = controller.committed_snapshot()
    identity = TaxonIdentity.from_row(snap)
    assert identity.state == STATE_EXTERNAL_UNRESOLVED
    assert identity.sporely_taxon_id is None and snap.get("sporely_taxon_id") is None
    assert identity.external_id == raw.split(":")[1] and identity.raw_external_id == raw
    assert (snap["genus"], snap["species"], snap["scientific_name"]) == (
        "Entoloma", "dubium", "Entoloma dubium")


def test_controller_without_taxonomy_v2_keeps_it_unresolved(controller_for):
    controller = controller_for(None)
    assert controller.commit_provider_identity(_provider("NBIC:53482", "Entoloma conferendum"),
                                               genus="Entoloma", species="conferendum")
    assert TaxonIdentity.from_row(controller.committed_snapshot()).state == STATE_EXTERNAL_UNRESOLVED


def test_controller_refuses_proven_or_evidence_free_identities(controller_for, synthetic_artifact):
    controller = controller_for(synthetic_artifact)
    assert controller.commit_provider_identity(TaxonIdentity.from_taxonomy_v2_artifact(7821)) is False
    assert controller.commit_provider_identity(TaxonIdentity.none()) is False
    assert controller.committed_snapshot() is None


def test_a_resolver_failure_degrades_to_unresolved(controller_for, synthetic_artifact):
    controller = controller_for(synthetic_artifact)
    controller.lookup = SimpleNamespace(resolve_external_identity=lambda _i: 1 / 0)
    assert controller.commit_provider_identity(_provider("NBIC:53482", "Entoloma conferendum"),
                                               genus="Entoloma", species="conferendum")
    assert TaxonIdentity.from_row(controller.committed_snapshot()).state == STATE_EXTERNAL_UNRESOLVED


# ── The real live path, against the shipped artifact ─────────────────────────


@pytest.fixture(scope="module")
def shipped_artifact(tmp_path_factory) -> Path:
    """The tracked bundle, installed by the app's own installer."""
    app_dir = tmp_path_factory.mktemp("shipped-taxonomy")
    return taxonomy_v2.ensure_installed(app_data_dir=app_dir)


@pytest.fixture
def qapp():
    from PySide6.QtWidgets import QApplication
    return QApplication.instance() or QApplication([])


def _copy_artsorakel(monkeypatch, qapp, tmp_path, artifact, prediction):
    from tests.test_observation_details_ai_copy_and_vernacular_autofill import (
        _build_dialog,
        _select_prediction,
    )
    dialog = _build_dialog(monkeypatch, qapp, tmp_path=tmp_path, taxonomy_db_path=artifact)
    _select_prediction(dialog, prediction, source="arts")
    dialog._on_ai_copy_to_taxonomy("arts")
    qapp.processEvents()
    return dialog


def _prediction(raw, name, vernacular=""):
    return {"probability": 0.93, "scientificName": name, "name": name,
            "vernacularName": vernacular, "taxonId": raw, "id": raw}


def test_live_artsorakel_copy_of_nbic_53482_binds_entoloma_conferendum(
    monkeypatch, qapp, tmp_path, shipped_artifact,
):
    dialog = _copy_artsorakel(monkeypatch, qapp, tmp_path, shipped_artifact,
                              _prediction("NBIC:53482", "Entoloma conferendum", "stjernesporet rødspore"))
    try:
        data = dialog.get_data()
        assert (data["genus"], data["species"]) == ("Entoloma", "conferendum")
        assert data["sporely_taxon_id"] == 7821
        assert data["taxon_identity_state"] == STATE_SPORELY
        assert data["taxon_identity_proof"] == PROOF_EXTERNAL_ID_RESOLUTION
        assert (data["taxon_identity_source_system"], data["taxon_identity_namespace"],
                data["taxon_identity_external_id"], data["taxon_identity_raw_external_id"]) == (
            "nortaxa", "nortaxa_taxon_id", "53482", "NBIC:53482")
        shipped = taxonomy_v2.load_manifest().content_release_id
        assert shipped in (data["taxon_identity_provenance"] or "")
        # AI history stays history.
        assert dialog._current_ai_selected_fields["ai_selected_taxon_id"] == "NBIC:53482"
        assert dialog.is_unidentified() is False
    finally:
        dialog._cleanup_dialog_threads()
        dialog.deleteLater()


@pytest.mark.parametrize("raw, name", [
    ("NBIC:987654321", "Entoloma imaginarium"),   # no bridge at all
    ("NBIC:7821", "Entoloma conferendum"),        # digits equal a real Sporely id
])
def test_live_artsorakel_copy_without_a_bridge_stays_unresolved(
    monkeypatch, qapp, tmp_path, shipped_artifact, raw, name,
):
    dialog = _copy_artsorakel(monkeypatch, qapp, tmp_path, shipped_artifact, _prediction(raw, name))
    try:
        data = dialog.get_data()
        genus, species = name.split()
        assert (data["genus"], data["species"]) == (genus, species)
        assert data["sporely_taxon_id"] is None
        assert data["taxon_identity_state"] == STATE_EXTERNAL_UNRESOLVED
        assert (data["taxon_identity_source_system"], data["taxon_identity_namespace"],
                data["taxon_identity_external_id"], data["taxon_identity_raw_external_id"]) == (
            "nortaxa", "nortaxa_taxon_id", raw.split(":")[1], raw)
    finally:
        dialog._cleanup_dialog_threads()
        dialog.deleteLater()


# ── Sync consequence of a live resolution ────────────────────────────────────
#
# D3: a linked observation's own fields reach the cloud only through the
# version-checked ``save_observation`` (D0 contract §3, §4). The harness below
# drives the real ``sync_all`` against one in-memory ``observations`` table
# whose save RPC has the D0 server semantics (``tests/save_observation_server``):
# only the network is replaced. Other identity test modules import it.

SYNC_USER = "00000000-0000-4000-8000-000000000001"
IDENTITY_CLOUD_COLUMNS = (
    "selected_sporely_taxon_id", "taxon_identity_state", "taxon_identity_source_system",
    "taxon_identity_namespace", "taxon_identity_external_id", "taxon_identity_raw_external_id",
)


def _cloud_class():
    import copy

    from utils import cloud_sync

    class SaveCloud(cloud_sync.SporelyCloudClient):
        get_observation_child_inventory = inventory_from_photo_rows
        """One user's cloud ``observations`` table, held in memory."""

        def __init__(self, first_id: int = 4242):
            from tests.save_observation_server import make_versioned_fake

            self.user_id = SYNC_USER
            self._sync_identity_ready = True
            self._child_versions_ready = True   # D6 option B (R1)
            self.rows: dict[str, dict] = {}
            self.patches: list[dict] = []
            self.posts: list[dict] = []
            self.rpcs: list[tuple[str, dict]] = []
            self._next_id = first_id
            make_versioned_fake(self, lambda: list(self.rows.values()), user_id=SYNC_USER)

        # reads
        def fetch_current_user_id(self):
            return SYNC_USER

        def list_remote_observations(self):
            return [copy.deepcopy(row) for row in self.rows.values()]

        def get_observation(self, cloud_id):
            row = self.rows.get(str(cloud_id or "").strip())
            return copy.deepcopy(row) if row else None

        def _find_cloud_observation(self, desktop_id):
            for row in self.rows.values():
                if row.get("desktop_id") == desktop_id:
                    return row["id"]
            return None

        def list_remote_calibrations(self):
            return []

        def pull_image_metadata(self, obs_cloud_id, include_deleted_for_sync=False):
            return []

        def cloud_photo_rows(self, obs_cloud_ids):
            return []

        def pull_measurements_for_images(self, image_cloud_ids):
            return []

        # writes (any identity write outside save_observation is recorded
        # and asserted absent by the tests)
        def _patch(self, path, payload, *args, **kwargs):
            cloud_id = path.split("id=eq.", 1)[1].split("&", 1)[0]
            self.patches.append(copy.deepcopy(payload))
            self.rows[cloud_id].update({k: v for k, v in payload.items() if k != "user_id"})

        def _post(self, path, payload, *args, **kwargs):
            assert path == "observations", path
            self.posts.append(copy.deepcopy(payload))
            cloud_id = str(self._next_id)
            self._next_id += 1
            row = {k: v for k, v in payload.items() if k != "user_id"}
            row.update({"id": cloud_id, "user_id": SYNC_USER})
            self.rows[cloud_id] = row
            return [copy.deepcopy(row)]

        def _rpc(self, function_name, payload=None, **_write_kw):
            self.rpcs.append((function_name, dict(payload or {})))
            return None

        def set_desktop_id(self, cloud_id, desktop_id):
            self.rows[str(cloud_id)]["desktop_id"] = desktop_id

        def edit_elsewhere(self, cloud_id, **fields):
            """Another client's write (web, Android, an older desktop)."""
            self.rows[str(cloud_id)].update(fields)

        # what the desktop sent
        def sent_saves(self, since: int = 0) -> list[dict]:
            return [payload for name, payload in self.rpcs[since:] if name == "save_observation"]

        def identity_saves(self, since: int = 0) -> list[dict]:
            return [payload["p_identity"] for payload in self.sent_saves(since) if payload.get("p_identity")]

        def other_rpcs(self) -> list[str]:
            return [name for name, _ in self.rpcs if name not in {"save_observation", "settle_save_attempt"}]

        def identity_outside_save(self) -> list[dict]:
            """Writes that carried an identity column without the save RPC."""
            return [payload for payload in self.patches + self.posts
                    if set(IDENTITY_CLOUD_COLUMNS) & set(payload)]

    return SaveCloud


def sync_profile(tmp_path, monkeypatch, *, name: str = "desktop", artifact=None, holder=None):
    """A desktop profile with the network-free sync stubs, its database path
    switchable through ``holder`` (one list: ``[db_path]``). ``artifact`` is
    the installed taxonomy release (``None``: none installed)."""
    from database import schema
    from utils import cloud_sync, reference_cloud_sync, vernacular_utils

    root = Path(tmp_path) / name
    root.mkdir(parents=True, exist_ok=True)
    db_path = root / "sporely.db"
    holder = holder if holder is not None else [db_path]
    holder[0] = db_path
    monkeypatch.setattr(schema, "get_database_path", lambda: holder[0])
    monkeypatch.setattr(schema, "get_reference_database_path", lambda: root / "ref.db")
    monkeypatch.setattr(schema, "get_bundled_reference_database_path", lambda: root / "bundled.db")
    monkeypatch.setattr(schema, "_migrate_reference_values", lambda *a, **k: None)
    monkeypatch.setattr(schema, "_migrate_reference_mounts_and_stains", lambda *a, **k: None)
    schema.init_database()
    release = artifact if artifact is not None else root / "no-taxonomy.sqlite3"
    monkeypatch.setattr(vernacular_utils, "resolve_vernacular_db_path", lambda *_a, **_k: release)
    app_settings: dict = {}
    monkeypatch.setattr(cloud_sync, "get_app_settings", lambda: dict(app_settings))
    monkeypatch.setattr(cloud_sync, "update_app_settings", lambda values: app_settings.update(values))
    monkeypatch.setattr(cloud_sync, "run_jobs", lambda *a, **k: None)
    monkeypatch.setattr(cloud_sync, "_reconcile_missing_spore_summaries", lambda *a, **k: 0)
    monkeypatch.setattr(cloud_sync, "_reconcile_missing_spore_measurements", lambda *a, **k: 0)
    monkeypatch.setattr(reference_cloud_sync, "sync_reference_library",
                        lambda _client, *, pull_only=False: reference_cloud_sync.ReferenceSyncResult())
    monkeypatch.setattr(cloud_sync, "push_calibrations", lambda *a, **k: {"pushed": 0, "total": 0, "errors": []})
    monkeypatch.setattr(cloud_sync, "pull_calibrations", lambda *a, **k: {"pulled": 0, "total": 0, "errors": []})
    monkeypatch.setattr(cloud_sync, "_backfill_missing_exif_on_cloud_images", lambda: None)
    return db_path


def run_sync(cloud) -> dict:
    """The Observations-tab refresh (see .claude/rules/cloud-sync.md)."""
    from utils import cloud_sync

    return cloud_sync.sync_all(cloud, sync_images=False, materialize_remote_images=True, full_pull=False)


def linked_observation(cloud, *, name: str, date: str = "2026-10-31", **cloud_identity) -> tuple[int, str]:
    """A local observation with a plain name, created in the cloud by a real
    sync (POST, the INSERT's row as baseline). ``cloud_identity`` is then
    written to the cloud row by another client and pulled."""
    from database import models

    genus, species = name.split(" ", 1)
    local_id = models.ObservationDB.create_observation(date=date, genus=genus, species=species)
    assert run_sync(cloud)["errors"] == []
    cloud_id = str(models.ObservationDB.get_observation(local_id)["cloud_id"])
    assert cloud_id in cloud.rows
    if cloud_identity:
        cloud.edit_elsewhere(cloud_id, **cloud_identity)
        assert run_sync(cloud)["errors"] == []
    return local_id, cloud_id


def commit_identity(local_id: int, identity: TaxonIdentity, *, name: str | None = None) -> None:
    """The editor's save of one identity (and its name)."""
    from database import models

    fields = dict(identity.to_row())
    if name:
        fields["genus"], fields["species"] = name.split(" ", 1)
    models.ObservationDB.update_observation(local_id, allow_nulls=True, **fields)


def _sync_env(tmp_path, monkeypatch):
    return _cloud_class()(first_id=917), sync_profile(tmp_path, monkeypatch)


def test_an_ai_resolved_identity_replaces_a_different_cloud_concept_only_through_the_rpc(tmp_path, monkeypatch):
    """A live Artsorakel copy that resolves to concept B on a row whose cloud
    identity is concept A is a deliberate re-identification, exactly like a
    picker selection: it reaches the cloud once, as ``save_observation``'s
    ``set_sporely`` with its provider tuple and the unresolved fallback, and
    no other write carries a taxonomy identity column."""
    cloud, _db = _sync_env(tmp_path, monkeypatch)
    local_id, cloud_id = linked_observation(cloud, name="Conocybe rugosa", date="2026-09-25")
    cloud.edit_elsewhere(cloud_id, selected_sporely_taxon_id=83668, taxon_identity_state="sporely_v2")
    assert run_sync(cloud)["errors"] == []
    since = len(cloud.rpcs)

    resolved = _provider("NBIC:53482", "Entoloma conferendum").resolved_to(
        7821, provenance="taxonomy_v2:tax-2026.09.23-01:taxon_external_id_text_min")
    commit_identity(local_id, resolved, name="Entoloma conferendum")
    assert run_sync(cloud)["errors"] == []

    assert cloud.identity_saves(since) == [{
        "action": "set_sporely", "sporely_taxon_id": 7821,
        "genus": "Entoloma", "species": "conferendum", "common_name": None,
        "provider": {"source_system": "nortaxa", "namespace": "nortaxa_taxon_id",
                     "external_id": "53482", "raw_external_id": "NBIC:53482"},
        "fallback": "external_unresolved"}]
    row = cloud.rows[cloud_id]
    assert (row["selected_sporely_taxon_id"], row["taxon_identity_state"], row["taxon_identity_external_id"],
            row["genus"], row["species"]) == (7821, "sporely_v2", "53482", "Entoloma", "conferendum")
    assert cloud.identity_outside_save() == [] and cloud.other_rpcs() == []
    # Nothing more on the next sync.
    since = len(cloud.rpcs)
    assert run_sync(cloud)["errors"] == []
    assert cloud.sent_saves(since) == []


def test_an_unresolved_provider_identity_never_touches_the_cloud_concept(tmp_path, monkeypatch):
    """A provider id the release cannot resolve, committed without changing
    the name, never drops or replaces the concept the cloud holds."""
    cloud, _db = _sync_env(tmp_path, monkeypatch)
    local_id, cloud_id = linked_observation(cloud, name="Conocybe rugosa", date="2026-09-25")
    cloud.edit_elsewhere(cloud_id, selected_sporely_taxon_id=83668, taxon_identity_state="sporely_v2")
    assert run_sync(cloud)["errors"] == []
    since = len(cloud.rpcs)

    commit_identity(local_id, _provider("NBIC:987654321", "Conocybe rugosa"))
    assert run_sync(cloud)["errors"] == []
    from database import models
    assert models.ObservationDB.get_observation(local_id)["sync_status"] == "synced"

    assert cloud.identity_saves(since) == []
    row = cloud.rows[cloud_id]
    assert (row["selected_sporely_taxon_id"], row["taxon_identity_state"]) == (83668, "sporely_v2")
    assert row["taxon_identity_external_id"] is None
    assert cloud.identity_outside_save() == [] and cloud.other_rpcs() == []
