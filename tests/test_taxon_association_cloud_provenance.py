"""Source identity of an association-bound observation across desktop → cloud → desktop.

A provider id (an Artsorakel ``NBIC:`` value bridged to NorTaxa) that a
release name association resolves to the COL primary reaches the cloud with
its tuple, as ``save_observation``'s ``set_sporely`` identity operation with
the provider tuple and the ``external_unresolved`` fallback (D3, D0 §4.1). A
second desktop verifies the tuple against its own release and keeps it,
verified or not, so a later release can reverse the association. A picker
selection carries only its own Sporely-namespace tuple and no provider id is
invented; a reversal leaves it unified and flags it.

Both desktops run the real ``sync_all`` against one in-memory cloud whose
``save_observation`` has the D0 server semantics, release membership
included (``tests/save_observation_server.py``; harness in
``test_live_provider_identity_resolution``).
"""
from __future__ import annotations

import json

import pytest

from database import models
from database.taxon_lookup import resolve_installed_external_identity
from tests.test_live_provider_identity_resolution import (
    _cloud_class,
    commit_identity,
    linked_observation,
    run_sync,
    sync_profile,
)
from tests.test_taxon_name_associations import build, reversal, rows
from utils import cloud_sync, vernacular_utils
from utils.cloud_sync_impl.identity_state import _apply_remote_identity_to_local
from utils.taxon_identity import TaxonIdentity

CLOUD_RELEASE = {10, 11, 12}  # the scoped cloud release holds the COL concepts
_IDENTITY_COLUMNS = ("selected_sporely_taxon_id", "taxon_identity_state", "taxon_identity_source_system",
                     "taxon_identity_namespace", "taxon_identity_external_id", "taxon_identity_raw_external_id")


def _provider_identity(release, raw: str, name: str) -> TaxonIdentity:
    """What the desktop commits for a provider id (``commit_provider_identity``)."""
    provider = TaxonIdentity.from_prefixed_external_id(raw, scientific_name=name, rank="species")
    concept = resolve_installed_external_identity(
        release, source_system=provider.source_system, namespace=provider.namespace,
        external_id=provider.external_id)
    return provider.resolved_to(concept.sporely_taxon_id,
                                provenance=f"taxonomy_v2:{concept.release_id}:{concept.resolved_through}")


def _set_sporely(taxon_id: int, name: str, raw: str) -> dict:
    """The identity operation of a provider-resolved identity."""
    genus, species = name.split(" ", 1)
    return {"action": "set_sporely", "sporely_taxon_id": taxon_id, "genus": genus, "species": species,
            "common_name": None, "fallback": "external_unresolved",
            "provider": {"source_system": "nortaxa", "namespace": "nortaxa_taxon_id",
                         "external_id": raw.split(":", 1)[1], "raw_external_id": raw}}


def _cloud_identity(row: dict) -> dict:
    return {column: row.get(column) for column in _IDENTITY_COLUMNS}


@pytest.fixture
def releases(tmp_path):
    release = build(tmp_path / "tax-2026.10.31-01.sqlite3")
    (tmp_path / "rev").mkdir()
    reversed_release = build(tmp_path / "rev" / "tax-2026.11.01-01.sqlite3", exclusions=("500", "501", "502"))
    return release, reversed_release


class Desktops:
    """Two desktop profiles of one owner, each with its own database, app
    settings and installed taxonomy release, against one cloud."""

    def __init__(self, tmp_path, monkeypatch, release):
        self._mp = monkeypatch
        self._holder = [None]
        self._settings: dict = {}
        self.second_db = sync_profile(tmp_path, monkeypatch, name="second", artifact=release, holder=self._holder)
        self.first_db = sync_profile(tmp_path, monkeypatch, name="first", artifact=release, holder=self._holder)
        self.cloud = _cloud_class()(first_id=4242)
        self.cloud.saves.release_taxa = set(CLOUD_RELEASE)
        self.first(release)

    def _use(self, db_path, release):
        self._holder[0] = db_path
        settings = self._settings.setdefault(str(db_path), {})
        self._mp.setattr(cloud_sync, "get_app_settings", lambda: dict(settings))
        self._mp.setattr(cloud_sync, "update_app_settings", lambda values: settings.update(values))
        self._mp.setattr(vernacular_utils, "resolve_vernacular_db_path", lambda *_a, **_k: release)

    def first(self, release):
        self._use(self.first_db, release)

    def second(self, release):
        self._use(self.second_db, release)

    def receive(self, release) -> int:
        """The second desktop's first sync, which pulls the observation."""
        self.second(release)
        assert run_sync(self.cloud)["errors"] == []
        (row,) = models.ObservationDB.get_all_observations()
        return int(row["id"])


@pytest.fixture
def desktops(tmp_path, monkeypatch, releases):
    return Desktops(tmp_path, monkeypatch, releases[0])


def _identity(local_id) -> TaxonIdentity:
    return TaxonIdentity.from_row(models.ObservationDB.get_observation(local_id))


def _synced(local_id) -> bool:
    return models.ObservationDB.get_observation(local_id)["sync_status"] == "synced"


def _push_provider_identity(desktops, release, raw, name, **cloud_identity):
    """On the first desktop: a linked observation, then the provider id's
    identity committed and synced. Returns the cloud id and the index of the
    first RPC of that sync."""
    local_id, cloud_id = linked_observation(desktops.cloud, name=name, **cloud_identity)
    since = len(desktops.cloud.rpcs)
    commit_identity(local_id, _provider_identity(release, raw, name))
    assert run_sync(desktops.cloud)["errors"] == []
    return local_id, cloud_id, since


def _no_save_on_resync(cloud):
    since = len(cloud.rpcs)
    assert run_sync(cloud)["errors"] == []
    assert cloud.sent_saves(since) == []


@pytest.mark.parametrize("raw, name, primary, member", [
    ("NBIC:502", "Flammulina fennae", 12, None),       # a NorTaxa usage with no concept (cf. observation 966)
    ("NBIC:500", "Russula aeruginea", 10, 20),         # a NorTaxa concept presented as the COL species
])
def test_a_provider_identity_reaches_the_second_desktop_with_its_source(
        releases, desktops, raw, name, primary, member):
    release, reversed_release = releases
    identity = _provider_identity(release, raw, name)
    assert identity.sporely_taxon_id == primary and "association=" in identity.provenance

    cloud = desktops.cloud
    _local, cloud_id, since = _push_provider_identity(desktops, release, raw, name)
    assert cloud.identity_saves(since) == [_set_sporely(primary, name, raw)]
    assert _cloud_identity(cloud.rows[cloud_id]) == {
        "selected_sporely_taxon_id": primary, "taxon_identity_state": "sporely_v2",
        "taxon_identity_source_system": "nortaxa", "taxon_identity_namespace": "nortaxa_taxon_id",
        "taxon_identity_external_id": raw[5:], "taxon_identity_raw_external_id": raw}
    # The cloud keeps the name the desktop wrote.
    assert (cloud.rows[cloud_id]["genus"], cloud.rows[cloud_id]["species"]) == tuple(name.split(" ", 1))
    assert cloud.identity_outside_save() == [] and cloud.other_rpcs() == []

    # The originating desktop sends nothing more for the unchanged observation.
    _no_save_on_resync(cloud)

    local_id = desktops.receive(release)
    received = _identity(local_id)
    assert (received.sporely_taxon_id, received.identity_proof) == (primary, "external_id_resolution")
    assert (received.source_system, received.namespace, received.external_id, received.raw_external_id) == \
        ("nortaxa", "nortaxa_taxon_id", raw[5:], raw)
    assert f"association=nortaxa:{raw[5:]}" in received.provenance

    # A second pull and a sync from the receiving desktop change nothing.
    before = _identity(local_id)
    assert _apply_remote_identity_to_local(local_id, dict(cloud.rows[cloud_id])) == "unchanged"
    _no_save_on_resync(cloud)
    assert _identity(local_id) == before

    # Reversing the association on the receiving desktop recovers the source.
    report = reversal.audit(desktops.second_db, release, reversed_release)
    (affected,) = [a for a in report["affected"] if a["observation_id"] == local_id]
    assert affected["attributed_by"] == "provenance"
    if member is None:
        assert affected["proposal"] == {"action": "keep_provider_tuple_unresolved", "sporely_taxon_id": None,
                                        "provider_tuple": ["nortaxa", "nortaxa_taxon_id", raw[5:]]}
    else:
        assert affected["proposal"] == {"action": "rebind_to_member_concept", "sporely_taxon_id": member}


def test_a_tuple_the_receiving_release_cannot_verify_is_kept_and_flagged(releases, desktops):
    """The second desktop already runs a release without the association: the
    cloud's NorTaxa tuple no longer names the selected COL species. The
    selection stays unified and unverified, the tuple is kept beside it and
    flagged, and nothing is rebound or pushed."""
    release, reversed_release = releases
    cloud = desktops.cloud
    _local, cloud_id, _since = _push_provider_identity(desktops, release, "NBIC:502", "Flammulina fennae")

    local_id = desktops.receive(reversed_release)
    received = _identity(local_id)
    assert (received.sporely_taxon_id, received.identity_proof) == (12, "cloud_selected_unverified")
    assert (received.source_system, received.namespace, received.external_id, received.raw_external_id) == \
        ("nortaxa", "nortaxa_taxon_id", "502", "NBIC:502")
    assert received.provenance.endswith("cloud_provider_tuple_unverified")

    before = _identity(local_id)
    cloud_before = dict(cloud.rows[cloud_id])
    assert _apply_remote_identity_to_local(local_id, dict(cloud.rows[cloud_id])) == "unchanged"
    _no_save_on_resync(cloud)
    assert _identity(local_id) == before
    assert cloud.rows[cloud_id] == cloud_before

    # The unverified tuple is a lead for review, not evidence a reversal acts on.
    report = reversal.audit(desktops.second_db, release, reversed_release)
    assert not [a for a in report["affected"] if a["observation_id"] == local_id]
    (flagged,) = [u for u in report["unattributed"] if u["observation_id"] == local_id]
    assert flagged["proposal"]["action"] == "keep_unified_identity"
    assert flagged["unverified_provider_tuple"] == ["nortaxa", "nortaxa_taxon_id", "502"]


def test_a_picker_selection_carries_no_invented_source_and_reverses_flagged(releases, desktops):
    """Picking "Rugosomyces carneus" (presented as COL Calocybe carnea) is a
    name, not a provider id: the cloud gets the selection with its own
    Sporely-namespace tuple, no NorTaxa id and no fallback. The receiving
    desktop cannot attribute it, so a reversal keeps the unified identity and
    lists it as unattributed instead of guessing."""
    release, reversed_release = releases
    cloud = desktops.cloud
    pick = rows(release, "Rugosomyces")[0].default_concept.as_scientific_suggestion()
    identity = TaxonIdentity.from_taxonomy_v2_artifact(
        pick["sporely_taxon_id"], scientific_name=pick["scientific_name"], rank="species",
        provenance=pick["provenance"])
    local_id, cloud_id = linked_observation(cloud, name="Rugosomyces carneus")
    since = len(cloud.rpcs)
    commit_identity(local_id, identity)
    assert run_sync(cloud)["errors"] == []
    assert cloud.identity_saves(since) == [{
        "action": "set_sporely", "sporely_taxon_id": 11, "genus": "Rugosomyces", "species": "carneus",
        "common_name": None, "provider": {"source_system": "sporely", "namespace": "sporely_taxon_id",
                                          "external_id": "11", "raw_external_id": None}}]
    assert "nortaxa" not in json.dumps(cloud.rpcs) and "501" not in json.dumps(cloud.identity_saves())
    assert (cloud.rows[cloud_id]["selected_sporely_taxon_id"],
            cloud.rows[cloud_id]["taxon_identity_source_system"]) == (11, "sporely")

    received_id = desktops.receive(release)
    received = _identity(received_id)
    assert (received.sporely_taxon_id, received.source_system) == (11, "sporely")

    report = reversal.audit(desktops.second_db, release, reversed_release)
    assert not [a for a in report["affected"] if a["observation_id"] == received_id]
    (flagged,) = [u for u in report["unattributed"] if u["observation_id"] == received_id]
    assert flagged["proposal"] == {"action": "keep_unified_identity", "sporely_taxon_id": 11,
                                   "reason": "no stored source evidence names the association"}
    assert [a["association_id"] for a in flagged["dropped_associations"]] == ["nortaxa:501"]


_FENNAE_TUPLE = {"taxon_identity_source_system": "nortaxa", "taxon_identity_namespace": "nortaxa_taxon_id",
                 "taxon_identity_external_id": "502", "taxon_identity_raw_external_id": "NBIC:502"}
_HOLDS_12 = {"selected_sporely_taxon_id": 12, "taxon_identity_state": "sporely_v2"}


def test_a_same_id_cloud_row_gets_the_missing_provider_tuple_once(releases, desktops):
    """The cloud already holds the species (synced before this change, say)
    but not the provider id the desktop resolved it from. One identity save
    adds the tuple; the selection and the name stay; a resync writes
    nothing; the second desktop receives the source verified."""
    release, reversed_release = releases
    cloud = desktops.cloud
    _local, cloud_id, since = _push_provider_identity(desktops, release, "NBIC:502", "Flammulina fennae",
                                                      **_HOLDS_12)
    assert cloud.identity_saves(since) == [_set_sporely(12, "Flammulina fennae", "NBIC:502")]
    assert {k: cloud.rows[cloud_id][k] for k in _FENNAE_TUPLE} == _FENNAE_TUPLE
    assert (cloud.rows[cloud_id]["selected_sporely_taxon_id"], cloud.rows[cloud_id]["genus"],
            cloud.rows[cloud_id]["species"]) == (12, "Flammulina", "fennae")
    _no_save_on_resync(cloud)

    local_id = desktops.receive(release)
    received = _identity(local_id)
    assert (received.sporely_taxon_id, received.identity_proof, received.raw_external_id) == \
        (12, "external_id_resolution", "NBIC:502")
    _no_save_on_resync(cloud)
    (affected,) = [a for a in reversal.audit(desktops.second_db, release, reversed_release)["affected"]
                   if a["observation_id"] == local_id]
    assert affected["proposal"]["provider_tuple"] == ["nortaxa", "nortaxa_taxon_id", "502"]


@pytest.mark.parametrize("cloud_tuple", [
    {"taxon_identity_source_system": "sporely", "taxon_identity_namespace": "sporely_taxon_id",
     "taxon_identity_external_id": "12"},                                  # a web/desktop picker's tuple
    {"taxon_identity_source_system": "dyntaxa", "taxon_identity_namespace": "dyntaxa_taxon_id",
     "taxon_identity_external_id": "6000123"},                             # another provider's id
    {**_FENNAE_TUPLE, "taxon_identity_external_id": "999"},               # another NorTaxa id
    {"taxon_identity_source_system": "nortaxa"},                           # a partial tuple
    {"taxon_identity_raw_external_id": "NBIC:999"},                        # a stray raw value
    _FENNAE_TUPLE,                                                         # already there: nothing to do
])
def test_a_same_id_cloud_row_with_any_source_value_is_left_alone(releases, desktops, cloud_tuple):
    release, _reversed = releases
    cloud = desktops.cloud
    local_id, cloud_id = linked_observation(cloud, name="Flammulina fennae", **_HOLDS_12, **cloud_tuple)
    before = dict(cloud.rows[cloud_id])
    since = len(cloud.rpcs)
    commit_identity(local_id, _provider_identity(release, "NBIC:502", "Flammulina fennae"))
    assert run_sync(cloud)["errors"] == []
    assert _synced(local_id)  # the push ran and settled, sending nothing
    assert cloud.identity_saves(since) == []
    assert cloud.rows[cloud_id] == before


def test_a_picker_or_unverified_identity_never_adds_a_tuple_to_a_same_id_row(releases, desktops):
    """A picker selection and an unverified cloud selection (with its kept,
    flagged tuple): neither writes an identity to a cloud row that already
    holds the species."""
    picked = TaxonIdentity.from_taxonomy_v2_artifact(12, scientific_name="Flammulina fennae", rank="species")
    unverified = TaxonIdentity.from_row({
        **TaxonIdentity.from_cloud_selection(12, local_release_id="tax-2026.10.31-01",
                                             scientific_name="Flammulina fennae", rank="species").to_row(),
        **_FENNAE_TUPLE})
    assert unverified.has_external_evidence and not unverified.is_proven_sporely
    cloud = desktops.cloud
    for identity in (picked, unverified):
        local_id, cloud_id = linked_observation(cloud, name="Flammulina fennae", **_HOLDS_12)
        before = dict(cloud.rows[cloud_id])
        since = len(cloud.rpcs)
        commit_identity(local_id, identity)
        assert run_sync(cloud)["errors"] == []
        assert cloud.identity_saves(since) == []
        assert cloud.rows[cloud_id] == before
        assert _synced(local_id)


def test_a_same_id_row_the_cloud_release_lacks_keeps_its_selection(desktops):
    """A provider identity over a cloud row that already holds its concept,
    a concept the cloud release lacks: the cloud's selection is never
    cleared to an unresolved tuple, the sync does not fail, and the local
    proven identity stays."""
    cloud = desktops.cloud
    identity = TaxonIdentity.from_prefixed_external_id(
        "NBIC:52330", scientific_name="Panaeolina foenisecii", rank="species").resolved_to(
        624659, provenance="taxonomy_v2:tax-2026.10.31-01:taxon_min.canonical_source_usage")
    local_id, cloud_id = linked_observation(cloud, name="Panaeolina foenisecii",
                                            selected_sporely_taxon_id=624659, taxon_identity_state="sporely_v2")
    before = dict(cloud.rows[cloud_id])
    commit_identity(local_id, identity)
    assert run_sync(cloud)["errors"] == []
    assert cloud.rows[cloud_id] == before
    assert _identity(local_id).sporely_taxon_id == 624659
    assert _synced(local_id)


def test_a_concept_the_cloud_lacks_still_preserves_its_tuple_unresolved(desktops):
    """A NorTaxa-only concept outside the cloud release (no association): the
    desktop asks for the unresolved fallback and the server preserves the
    tuple as external_unresolved, in one save."""
    cloud = desktops.cloud
    identity = TaxonIdentity.from_prefixed_external_id(
        "NBIC:52330", scientific_name="Panaeolina foenisecii", rank="species").resolved_to(
        624659, provenance="taxonomy_v2:tax-2026.10.31-01:taxon_min.canonical_source_usage")
    local_id, cloud_id = linked_observation(cloud, name="Panaeolina foenisecii")
    since = len(cloud.rpcs)
    commit_identity(local_id, identity)
    assert run_sync(cloud)["errors"] == []
    assert cloud.identity_saves(since) == [_set_sporely(624659, "Panaeolina foenisecii", "NBIC:52330")]
    assert (cloud.rows[cloud_id]["selected_sporely_taxon_id"], cloud.rows[cloud_id]["taxon_identity_state"],
            cloud.rows[cloud_id]["taxon_identity_external_id"]) == (None, "external_unresolved", "52330")
    assert _identity(local_id).sporely_taxon_id == 624659
    _no_save_on_resync(cloud)


def test_a_later_picker_selection_replaces_the_provider_tuple(releases, desktops):
    """After a provider-resolved push, picking another species writes that
    selection with its own Sporely tuple: the old NorTaxa id is not left
    paired with the new species, so the second desktop stores none."""
    release, _reversed = releases
    cloud = desktops.cloud
    local_id, cloud_id, _since = _push_provider_identity(desktops, release, "NBIC:502", "Flammulina fennae")
    since = len(cloud.rpcs)
    picked = TaxonIdentity.from_taxonomy_v2_artifact(10, scientific_name="Russula aeruginea", rank="species")
    commit_identity(local_id, picked, name="Russula aeruginea")
    assert run_sync(cloud)["errors"] == []
    assert cloud.identity_saves(since) == [{
        "action": "set_sporely", "sporely_taxon_id": 10, "genus": "Russula", "species": "aeruginea",
        "common_name": None, "provider": {"source_system": "sporely", "namespace": "sporely_taxon_id",
                                          "external_id": "10", "raw_external_id": None}}]
    assert _cloud_identity(cloud.rows[cloud_id]) == {
        "selected_sporely_taxon_id": 10, "taxon_identity_state": "sporely_v2",
        "taxon_identity_source_system": "sporely", "taxon_identity_namespace": "sporely_taxon_id",
        "taxon_identity_external_id": "10", "taxon_identity_raw_external_id": None}

    received = _identity(desktops.receive(release))
    assert (received.sporely_taxon_id, received.source_system, received.external_id) == (10, "sporely", "10")
    assert "cloud_provider_tuple_unverified" not in (received.provenance or "")


def test_re_picking_an_unverified_selection_leaves_the_cloud_tuple(desktops):
    """Confirming the same species with the picker binds it locally as a
    picker selection with its own Sporely tuple (one tuple slot, one proof).
    The cloud row already holds the species, so nothing is written: the
    cloud keeps the provider id it had, and another desktop still receives
    it and verifies it against its own release, or keeps it flagged."""
    cloud = desktops.cloud
    local_id, cloud_id = linked_observation(cloud, name="Flammulina fennae", **_HOLDS_12, **_FENNAE_TUPLE)
    before = dict(cloud.rows[cloud_id])
    since = len(cloud.rpcs)
    picked = TaxonIdentity.from_taxonomy_v2_artifact(12, scientific_name="Flammulina fennae", rank="species")
    commit_identity(local_id, picked)
    assert run_sync(cloud)["errors"] == []
    assert cloud.identity_saves(since) == [] and cloud.rows[cloud_id] == before
    assert _synced(local_id)
