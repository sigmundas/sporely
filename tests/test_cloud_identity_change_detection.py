"""Taxonomy identity takes part in pull/push change and conflict detection.

Adopting the cloud identity on pull is only safe if an identity-only cloud
change is visible to the three-way comparison and a disagreement fails closed.
The identity travels as the virtual observation field ``taxon_identity``:

* the stored snapshot records the cloud identity key;
* ``_classify_identity_sync_change`` decides remote-only / local-only /
  conflict / shared against that baseline, with its own rules for snapshots
  stored before identity joined change detection ("unknown baseline");
* an identity follows the identification it names, so a cloud identity change
  against a locally edited genus/species is a conflict;
* only a proven local identity counts as a local change to push (the
  identity operation asserts nothing else), so unpushable local states never loop.
"""
from __future__ import annotations

import json

import pytest

from database import models, schema
from database.taxon_lookup import InstalledTaxonConcept
from utils import cloud_sync
from utils.taxon_identity import PROOF_CLOUD_SELECTED_UNVERIFIED, TaxonIdentity
# The real-SQLite, real-sync fixture with the save_observation server fake.
from tests.test_cloud_sync_identity_clear import env  # noqa: F401

F = cloud_sync.TAXON_IDENTITY_SYNC_FIELD
RELEASE = "tax-2026.09.23-01"


# ── Row builders ─────────────────────────────────────────────────────────────


def _local(identity: TaxonIdentity | None = None, *, genus="Conocybe", species="rugosa", **extra):
    row = {"id": 917, "cloud_id": "14", "genus": genus, "species": species}
    if identity is not None:
        row.update(identity.to_row())
    row.update(extra)
    return row


def _proven(taxon_id):
    return TaxonIdentity.from_taxonomy_v2_artifact(taxon_id, scientific_name="X y", rank="species")


def _cloud_selected(taxon_id):
    return TaxonIdentity.from_cloud_selection(taxon_id, local_release_id=RELEASE)


_NBIC = TaxonIdentity.from_prefixed_external_id("NBIC:53482", scientific_name="Entoloma conferendum")


def _legacy(taxon_id):
    return {"sporely_taxon_id": taxon_id}


def _remote(selected=None, *, genus="Conocybe", species="rugosa", state="unset", **extra):
    row = {"id": "14", "genus": genus, "species": species, "selected_sporely_taxon_id": selected}
    row["taxon_identity_state"] = ("sporely_v2" if selected else None) if state == "unset" else state
    row.update(extra)
    return row


def _remote_nbic(external_id):
    """A cloud row holding only an unresolved NorTaxa identifier."""
    return _remote(
        None, state="external_unresolved",
        taxon_identity_source_system="nortaxa",
        taxon_identity_namespace="nortaxa_taxon_id",
        taxon_identity_external_id=external_id,
        taxon_identity_raw_external_id=f"NBIC:{external_id}",
    )


UNKNOWN = object()


@pytest.fixture(autouse=True)
def _installed_release_maps_nbic_53482(monkeypatch):
    """The installed release maps NBIC:53482 to 626909 (no artifact needed)."""
    monkeypatch.setattr(
        cloud_sync, "_installed_release_resolves_tuple",
        lambda source, namespace, external_id, sporely_id: (
            (source, namespace, external_id, int(sporely_id))
            == ("nortaxa", "nortaxa_taxon_id", "53482", 626909)
        ),
    )


def _baseline(key=UNKNOWN):
    return {} if key is UNKNOWN else {F: key}


def _classify(local, remote, baseline, *, names_owned=False):
    return cloud_sync._classify_identity_sync_change(
        local, remote, baseline, identification_locally_owned=names_owned,
        release_resolves_tuple=cloud_sync._installed_release_resolves_tuple,
    )


# ── Classifier ───────────────────────────────────────────────────────────────


@pytest.mark.parametrize("label, local, remote, baseline, names_owned, expected", [
    # Unknown baseline: a snapshot stored before identity joined detection.
    ("desktop pick awaiting the RPC", _local(_proven(83668)), _remote(None), _baseline(), False, "local_only"),
    ("two different claims disagree", _local(_proven(83668)), _remote(99), _baseline(), False, "conflict"),
    ("existing device, legacy 52369 → cloud 83668", _local(**_legacy(52369)), _remote(83668), _baseline(), False, "remote_only"),
    ("no local identity → cloud 83668", _local(), _remote(83668), _baseline(), False, "remote_only"),
    ("locally edited identification is not overwritten", _local(), _remote(83668), _baseline(), True, None),
    ("nothing anywhere", _local(), _remote(None), _baseline(), False, None),
    ("unpushable local claim, nothing in cloud", _local(_NBIC), _remote(None), _baseline(), False, None),
    ("already equal", _local(_proven(83668)), _remote(83668), _baseline(), False, None),
    ("legacy with nothing in cloud stays", _local(**_legacy(52369)), _remote(None), _baseline(), False, None),
    # Known baseline.
    ("web re-identified, desktop untouched", _local(_proven(83668)), _remote(99), _baseline("sporely:83668"), False, "remote_only"),
    ("cloud token follows a cloud change", _local(_cloud_selected(83668)), _remote(99), _baseline("sporely:83668"), False, "remote_only"),
    ("desktop re-picked, cloud untouched", _local(_proven(99)), _remote(83668), _baseline("sporely:83668"), False, "local_only"),
    ("both changed differently", _local(_proven(99)), _remote(77), _baseline("sporely:83668"), False, "conflict"),
    ("both changed to the same", _local(_proven(99)), _remote(99), _baseline("sporely:83668"), False, "shared"),
    ("cloud identity changed against local name edits", _local(), _remote(99), _baseline("sporely:83668"), True, "conflict"),
    ("unpushable local claim never loops", _local(_NBIC), _remote(None), _baseline(""), False, None),
    ("cloud token, cloud unchanged", _local(_cloud_selected(83668)), _remote(83668), _baseline("sporely:83668"), False, None),
    ("unconfirmable cloud id preserved: no perpetual diff",
     _local(TaxonIdentity.unresolved_external(source_system="sporely", namespace="sporely_taxon_id", external_id="999001")),
     _remote(999001), _baseline("sporely:999001"), False, None),
    # The desktop resolved the very provider identifier the cloud holds
    # (2026-12-01: 33 observations looped dirty as a false conflict).
    ("desktop resolved the cloud's own tuple, unknown baseline",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline(), False, "local_only"),
    ("desktop resolved the cloud's own tuple, baseline holds it",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline("external:nortaxa:nortaxa_taxon_id:53482"),
     False, "local_only"),
    ("a locally edited name keeps the resolution out (fail closed)",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline(), True, "conflict"),
    ("cloud and desktop both moved from no identity to the same tuple",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline(""), False, "local_only"),
    ("both moved off an old-release id to the same tuple",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline("sporely:40673"), False, "local_only"),
    ("a cloud rename beside the tuple is not paired with the old id",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482") | {"species": "tenera"}, _baseline("sporely:40673"),
     False, "conflict"),
    ("blank names never stand in for agreement",
     _local(_NBIC.resolved_to(626909), genus=None, species=None),
     _remote_nbic("53482") | {"genus": None, "species": None}, _baseline(), False, "conflict"),
    ("the installed release no longer maps the tuple to the local id",
     _local(_NBIC.resolved_to(12)), _remote_nbic("53482"), _baseline(), False, "conflict"),
    ("cloud moved to the tuple since a known baseline: not reverted",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline("sporely:626909"), False, "remote_only"),
    ("a proof with no persisted tuple never qualifies",
     _local(_NBIC.resolved_to(626909), taxon_identity_external_id=None), _remote_nbic("626909"), _baseline(),
     False, "conflict"),
    ("resolved from a different tuple still conflicts",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("99999"), _baseline(), False, "conflict"),
    ("artifact pick against a cloud tuple still conflicts",
     _local(_proven(626909)), _remote_nbic("53482"), _baseline(), False, "conflict"),
    ("resolved tuple never overrides a cloud-selected id",
     _local(_NBIC.resolved_to(626909)), _remote(77, taxon_identity_source_system="nortaxa",
                                                taxon_identity_namespace="nortaxa_taxon_id",
                                                taxon_identity_external_id="53482"),
     _baseline(), False, "conflict"),
])
def test_identity_classification(label, local, remote, baseline, names_owned, expected):
    assert _classify(local, remote, baseline, names_owned=names_owned) == expected, label


# ── A recorded cloud-release refusal (2026-12-13 dirty loop) ─────────────────

_TUPLE_KEY = "external:nortaxa:nortaxa_taxon_id:53482"


_RESOLVED_KEY = "sporely:626909|nortaxa:nortaxa_taxon_id:53482"


def _refused(cloud_id, local_obs, cloud_key):
    """The push recorded that the cloud refused 626909 (resolved from NBIC:53482)
    while it held the tuple, a picker 625621 while it held nothing, and a
    picker 625621 / 626909 while it held the tuple or another Sporely ID."""
    from utils.cloud_sync_impl.identity_refusals import _refused_local_identity_key

    return (cloud_id, _refused_local_identity_key(local_obs), cloud_key) in {
        ("14", _RESOLVED_KEY, _TUPLE_KEY),
        ("14", "sporely:625621", ""),
        ("14", "sporely:625621", _TUPLE_KEY),
        ("14", "sporely:626909", "sporely:99"),
        ("14", "sporely:626909", ""),
    }


@pytest.mark.parametrize("label, local, remote, baseline, names_owned, expected", [
    ("refused resolution of the cloud tuple is settled",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline(_TUPLE_KEY), False, None),
    ("refused picker pick against an empty cloud row is settled",
     _local(_proven(625621)), _remote(None), _baseline(""), False, None),
    ("a different local identity is not the refused one",
     _local(_proven(83668)), _remote_nbic("53482"), _baseline(_TUPLE_KEY), False, "local_only"),
    ("the cloud moved off the refused pair: conflict",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("99999"), _baseline(_TUPLE_KEY), False, "conflict"),
    ("the baseline does not hold the cloud identity: rules apply",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline(), False, "local_only"),
    # Codex 2026-12-13: a record never settles a different identification.
    ("a picker pick against a cloud tuple naming another concept is not settled",
     _local(_proven(625621)), _remote_nbic("53482"), _baseline(_TUPLE_KEY), False, "local_only"),
    ("a pick against a different cloud Sporely ID is not settled",
     _local(_proven(626909)), _remote(99), _baseline("sporely:99"), False, "local_only"),
    ("a refused pick does not settle a later provider resolution of the same ID",
     _local(_NBIC.resolved_to(626909)), _remote(None), _baseline(""), False, "local_only"),
    ("a refused pick of the same ID settles against an empty cloud row",
     _local(_proven(626909)), _remote(None), _baseline(""), False, None),
    ("a locally edited name is never settled: the push retries",
     _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), _baseline(_TUPLE_KEY), True, "local_only"),
])
def test_a_recorded_release_refusal_settles_only_that_exact_pair(
        label, local, remote, baseline, names_owned, expected):
    result = cloud_sync._classify_identity_sync_change(
        local, remote, baseline, identification_locally_owned=names_owned,
        release_resolves_tuple=cloud_sync._installed_release_resolves_tuple,
        refused_by_cloud_release=_refused,
    )
    assert result == expected, label


def test_without_a_refusal_record_a_synced_row_still_upgrades_the_tuple():
    """sync_status plays no part: a row the pull stamped synced without a push
    (media retry) still pushes the upgrade the cloud would accept."""
    local = _local(_NBIC.resolved_to(626909), sync_status="synced")
    assert cloud_sync._classify_identity_sync_change(
        local, _remote_nbic("53482"), _baseline(_TUPLE_KEY), identification_locally_owned=False,
        release_resolves_tuple=cloud_sync._installed_release_resolves_tuple,
        refused_by_cloud_release=lambda *_: False,
    ) == "local_only"


def test_a_row_without_identity_columns_is_never_classified():
    remote = {"id": "14", "genus": "Conocybe", "species": "rugosa"}
    assert _classify(_local(_proven(83668)), remote, _baseline("sporely:99")) is None


# ── Real change-detection functions ──────────────────────────────────────────


def _snapshot_of(remote) -> dict:
    return json.loads(cloud_sync._cloud_observation_snapshot(remote, [], []))


def test_snapshot_records_the_cloud_identity_key():
    assert _snapshot_of(_remote(83668))["observation"][F] == "sporely:83668"
    assert _snapshot_of(_remote(None))["observation"][F] == ""
    legacy_server_row = {"id": "14", "genus": "Conocybe", "species": "rugosa"}
    assert F not in _snapshot_of(legacy_server_row)["observation"]


def test_identity_only_cloud_change_is_a_meaningful_remote_change():
    """D3: a remote change is a row_version different from the baseline's
    (deletion item 13). An identity-only web edit bumps it: the identity
    columns are versioned (the server trigger, faked by bump_row_version)."""
    from tests.save_observation_server import bump_row_version

    before = _remote(83668, row_version=1)
    stored = cloud_sync._cloud_observation_snapshot(before, [], [])
    assert cloud_sync._remote_snapshot_has_meaningful_changes(dict(before), [], [], stored) is False
    after = _remote(99, row_version=1)
    bump_row_version(before, after)
    assert after["row_version"] == 2, "an identity-only edit is a versioned change"
    assert cloud_sync._remote_snapshot_has_meaningful_changes(after, [], [], stored) is True


def test_pre_identity_snapshot_reconciles_once_then_is_quiet():
    """A snapshot stored before identity tracking (and before D3's
    row_version) is an unknown baseline: compared once; the snapshot then
    stored with the row's version is quiet."""
    remote = _remote(83668, row_version=4)
    old = json.dumps({"schema_version": 2, "observation": {
        k: v for k, v in _snapshot_of(remote)["observation"].items() if k not in {F, "row_version"}
    }})
    assert cloud_sync._remote_snapshot_has_meaningful_changes(dict(remote), [], [], old) is True
    new = cloud_sync._cloud_observation_snapshot(remote, [], [])
    assert cloud_sync._remote_snapshot_has_meaningful_changes(dict(remote), [], [], new) is False


def test_three_way_analysis_reports_identity_with_the_identification():
    """The existing-device 917 pull: names and identity move together."""
    baseline = cloud_sync._baseline_observation_compare_payload(
        {"id": "14", "genus": "Pholiotina", "species": "rugosa"}
    )
    changes = cloud_sync._analyze_observation_field_changes(
        _local(genus="Pholiotina", **_legacy(52369)), _remote(83668), baseline,
    )
    assert {"genus", F} <= set(changes["remote_only_fields"])
    assert F not in changes["conflict_fields"]


def test_three_way_analysis_fails_closed_on_disagreement():
    baseline = cloud_sync._baseline_observation_compare_payload(
        _snapshot_of(_remote(83668))["observation"]
    )
    changes = cloud_sync._analyze_observation_field_changes(
        _local(_proven(99)), _remote(77), baseline,
    )
    assert F in changes["conflict_fields"]
    assert cloud_sync._remaining_local_changes_after_remote_merge(
        changes, local_media_changed=False,
    ), "a conflict keeps the observation pending review"


def test_baseline_payload_keeps_unknown_distinct_from_empty():
    assert F not in cloud_sync._baseline_observation_compare_payload({"id": "14"})
    assert cloud_sync._baseline_observation_compare_payload({"id": "14", F: ""})[F] == ""
    # Idempotent: callers pass an already-normalised baseline back in.
    once = cloud_sync._baseline_observation_compare_payload({"id": "14", F: "sporely:1"})
    assert cloud_sync._baseline_observation_compare_payload(once)[F] == "sporely:1"


@pytest.mark.parametrize("identity, baseline_key, expected", [
    (_proven(83668), "", True),          # picked on desktop, not yet asserted
    (_proven(83668), UNKNOWN, True),     # pre-identity snapshot: still has to go out
    (_proven(83668), "sporely:83668", False),
    (_cloud_selected(83668), "", False), # cloud-derived: nothing to push
    (_NBIC, "", False),                  # unpushable: never keeps a row dirty
])
def test_local_real_changes_count_only_a_pushable_identity(monkeypatch, identity, baseline_key, expected):
    snapshot_obs = {**_snapshot_of(_remote(None))["observation"]}
    if baseline_key is UNKNOWN:
        snapshot_obs.pop(F)
    else:
        snapshot_obs[F] = baseline_key
    stored = json.dumps({"schema_version": 2, "observation": snapshot_obs})
    monkeypatch.setattr(cloud_sync, "_load_cloud_observation_snapshot", lambda _cid: stored)
    # Media and measurements report "no change", so the identity is the only
    # thing that can make the answer True.
    monkeypatch.setattr(cloud_sync, "_load_local_cloud_media_signature", lambda _id: "sig")
    monkeypatch.setattr(cloud_sync, "_local_cloud_media_signature", lambda _id: "")
    local = _local(identity)
    local.update({k: v for k, v in snapshot_obs.items() if k not in {"id", "desktop_id", F}})
    local["id"], local["cloud_id"] = 917, "14"

    assert cloud_sync._local_has_real_changes_since_snapshot(local, "14") is expected

    # Control: the same row with no identity has no real change.
    bare = {k: v for k, v in local.items() if not k.startswith("taxon_identity") and k != "sporely_taxon_id"}
    assert cloud_sync._local_has_real_changes_since_snapshot(bare, "14") is False


# ── Applying a remote-only identity change ───────────────────────────────────


@pytest.fixture
def real_db(tmp_path, monkeypatch):
    db_path = tmp_path / "sporely.db"
    monkeypatch.setattr(schema, "get_database_path", lambda: db_path)
    monkeypatch.setattr(schema, "get_reference_database_path", lambda: tmp_path / "ref.db")
    monkeypatch.setattr(schema, "get_bundled_reference_database_path", lambda: tmp_path / "bundled.db")
    monkeypatch.setattr(schema, "_migrate_reference_values", lambda *a, **k: None)
    monkeypatch.setattr(schema, "_migrate_reference_mounts_and_stains", lambda *a, **k: None)
    schema.init_database()
    concepts = {
        83668: InstalledTaxonConcept(83668, RELEASE, "Conocybe rugosa", "species"),
        99: InstalledTaxonConcept(99, RELEASE, "Conocybe rugosa", "species"),
    }
    monkeypatch.setattr(cloud_sync, "_installed_taxon_concept", lambda sid: concepts.get(int(sid)))
    return db_path


def test_identity_only_remote_change_is_applied_through_the_virtual_field(real_db):
    local_id = models.ObservationDB.create_observation(
        date="2026-09-15", genus="Conocybe", species="rugosa",
        scientific_name_snapshot="Conocybe rugosa", taxon_rank_snapshot="species",
        **_cloud_selected(83668).to_row(),
    )
    baseline = cloud_sync._baseline_observation_compare_payload(
        _snapshot_of(_remote(83668))["observation"]
    )
    local = models.ObservationDB.get_observation(local_id)
    changes = cloud_sync._analyze_observation_field_changes(local, _remote(99), baseline)
    assert changes["remote_only_fields"] == [F]

    cloud_sync._apply_remote_observation_fields(
        local_id, _remote(99), fields=set(changes["remote_only_fields"]),
    )
    identity = TaxonIdentity.from_row(models.ObservationDB.get_observation(local_id))
    assert identity.sporely_taxon_id == 99
    assert identity.identity_proof == PROOF_CLOUD_SELECTED_UNVERIFIED


# ── Conflict resolution ──────────────────────────────────────────────────────




def test_keep_local_identity_resolution_uses_the_rpc_gate_never_a_column_patch(env):
    """D3: the dialog's "keep this device's identity" goes out as one
    version-checked ``save_observation`` whose ``p_identity`` is the proven
    local concept; no PATCH and no ``p_changes`` entry carries an identity
    column. Drives the real sync, conflict detail and resolution executor
    against the shared server fake."""
    from tests.test_cloud_sync_identity_clear import _edit_locally, _establish_proven_identity, _local, _sync
    from utils.taxon_identity import IDENTITY_COLUMNS

    cloud, local_id, cloud_id = env
    _establish_proven_identity(cloud, local_id, cloud_id)  # baseline: sporely:83668
    # The web picks 77; the desktop picks 99: an identity conflict.
    cloud.edit_from_other_device(
        cloud_id, selected_sporely_taxon_id=77, taxon_identity_state="sporely_v2",
        taxon_identity_source_system="sporely", taxon_identity_namespace="sporely_taxon_id",
        taxon_identity_external_id="77",
    )
    _edit_locally(local_id, allow_nulls=True, **_proven(99).to_row())
    _sync(cloud)
    assert cloud.rows[cloud_id]["selected_sporely_taxon_id"] == 77, "a conflict is never pushed by sync"

    detail = cloud_sync.get_conflict_detail(cloud, local_id, cloud_id)
    assert [(r["field"], r["local"], r["remote"]) for r in detail["field_rows"]] == [
        (F, "sporely:99", "sporely:77"),
    ]
    rpcs_before, patches_before = len(cloud.rpcs), len(cloud.patches)
    result = cloud_sync.resolve_conflict_plan(cloud, local_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": F, "choice": "local"}],
    })

    assert result["settled"] is True
    saves = [payload for name, payload in cloud.rpcs[rpcs_before:] if name == "save_observation"]
    assert [name for name, _ in cloud.rpcs[rpcs_before:]] == ["save_observation"]
    assert len(saves) == 1
    assert saves[0]["p_identity"]["action"] == "set_sporely"
    assert saves[0]["p_identity"]["sporely_taxon_id"] == 99
    assert not set(saves[0]["p_changes"]) & (set(IDENTITY_COLUMNS) | {"selected_sporely_taxon_id"})
    assert cloud.patches[patches_before:] == [], "never a column PATCH"
    assert cloud.rows[cloud_id]["selected_sporely_taxon_id"] == 99
    assert TaxonIdentity.from_row(_local(local_id)).sporely_taxon_id == 99


@pytest.mark.parametrize("local_identity, remote_selected, expected", [
    (_proven(99), 77, "conflict"),              # both changed differently
    (_cloud_selected(83668), 99, "pull_cloud"), # cloud-only change
    (_proven(99), 83668, "push_local"),         # desktop-only change
])
def test_conflict_review_classifies_identity_with_its_own_rule(monkeypatch, local_identity,
                                                                remote_selected, expected):
    from tests.test_cloud_conflict_plan_execution import (
        _make_get_conflict_detail_env, _snapshot_json,
    )

    baseline_obs = {"id": "14", "genus": "Conocybe", "species": "rugosa", F: "sporely:83668"}
    local_obs = {**_local(local_identity), "id": 1}
    client = _make_get_conflict_detail_env(
        monkeypatch, local_obs=local_obs, remote_obs=_remote(remote_selected),
        snapshot=_snapshot_json(observation=baseline_obs),
    )
    detail = cloud_sync.get_conflict_detail(client, 1, "14")
    rows = [row for row in detail["field_rows"] if row["field"] == F]
    auto = [d for d in detail["automatic_decisions"]["fields"] if d["field"] == F]
    if expected == "conflict":
        assert [row["label"] for row in rows] == ["Taxon identity"]
        assert rows[0]["local"] == "sporely:99" and rows[0]["remote"] == "sporely:77"
        assert detail["has_manual_conflicts"]
    else:
        assert rows == []
        assert [d["action"] for d in auto] == [expected]


def test_conflict_detail_fails_closed_on_a_no_baseline_identity_contradiction(monkeypatch):
    """Without a baseline, differing local and cloud identities are a manual conflict."""
    from tests.test_cloud_conflict_plan_execution import _make_get_conflict_detail_env

    client = _make_get_conflict_detail_env(
        monkeypatch, local_obs={**_local(_proven(99)), "id": 1}, remote_obs=_remote(77),
        snapshot=None,
    )
    detail = cloud_sync.get_conflict_detail(client, 1, "14")
    rows = [row for row in detail["field_rows"] if row["field"] == F]
    assert [row["label"] for row in rows] == ["Taxon identity"]
    assert rows[0]["local"] == "sporely:99" and rows[0]["remote"] == "sporely:77"
    assert detail["has_manual_conflicts"]
    assert all(d["field"] != F for d in detail["automatic_decisions"]["fields"])


# ── Desktop resolution of the cloud's own provider tuple (2026-12-01) ────────


def test_three_way_analysis_pushes_a_resolution_of_the_cloud_tuple():
    """Pre-identity snapshot, cloud holds NBIC:53482 unresolved, desktop
    resolved that tuple: local-only, so it is not a looping conflict."""
    baseline = cloud_sync._baseline_observation_compare_payload(
        {"id": "14", "genus": "Conocybe", "species": "rugosa"}
    )
    changes = cloud_sync._analyze_observation_field_changes(
        _local(_NBIC.resolved_to(626909)), _remote_nbic("53482"), baseline,
    )
    assert F in changes["local_only_fields"]
    assert F not in changes["conflict_fields"]


def test_a_resolution_of_the_cloud_tuple_goes_out_through_the_guarded_rpc():
    """D3: the desktop's resolution of the cloud's own NorTaxa tuple is one
    identity operation (``set_sporely`` with that tuple beside it), and the
    server fake then holds the concept and the tuple; no identity column
    travels in ``p_changes``."""
    import copy

    from tests.save_observation_server import SaveObservationServer
    from utils.cloud_sync_impl.observation_save_push import build_save_request
    from utils.cloud_sync_impl.reconciliation.fields import BUNDLE_IDENTITY
    from utils.taxon_identity import IDENTITY_COLUMNS

    remote = {**_remote_nbic("53482"), "id": 14, "user_id": "user", "row_version": 4, "common_name": None,
              "red_list_category": None, "red_list_categories_json": None}
    request, carried = build_save_request(_local(_NBIC.resolved_to(626909)), remote, {BUNDLE_IDENTITY})

    identity = request.identity
    assert "identity" in carried
    assert (identity["action"], identity["sporely_taxon_id"]) == ("set_sporely", 626909)
    provider = identity["provider"]
    assert (provider["source_system"], provider["namespace"], provider["external_id"]) == (
        "nortaxa", "nortaxa_taxon_id", "53482",
    )
    assert not (set(request.changes) & set(IDENTITY_COLUMNS))

    row = copy.deepcopy(remote)
    server = SaveObservationServer(lambda: [row], lambda: "2026-12-17T00:00:00+00:00")
    _status, body, _headers = server.save("user", request.params())
    assert (body["status"], body["identity_outcome"]) == ("updated", "applied")
    assert row["selected_sporely_taxon_id"] == 626909
    assert row["taxon_identity_external_id"] == "53482"


@pytest.mark.parametrize("remote_species, expected", [
    ("rugosa", cloud_sync.IDENTITY_APPLY_UPGRADE_PENDING),
    ("tenera", cloud_sync.IDENTITY_APPLY_CONFLICT),
])
def test_no_snapshot_pull_keeps_a_resolution_of_the_cloud_tuple_pending(real_db, remote_species, expected):
    """Pull with no baseline mirrors the push: same names → keep the local
    proof and stay pending (no false review); different names → review."""
    local_id = models.ObservationDB.create_observation(
        date="2026-09-15", genus="Conocybe", species="rugosa",
        **_NBIC.resolved_to(626909).to_row(),
    )
    before = models.ObservationDB.get_observation(local_id)

    outcome = cloud_sync._apply_remote_identity_to_local(
        local_id, _remote_nbic("53482") | {"species": remote_species},
        local_before=before, fail_closed_on_local_claim=True,
    )

    assert outcome == expected
    after = TaxonIdentity.from_row(models.ObservationDB.get_observation(local_id))
    assert after.is_proven_sporely and after.sporely_taxon_id == 626909


def test_a_cloud_clear_after_a_no_snapshot_pending_upgrade_is_a_conflict():
    """Round-2 review: the no-snapshot pull records the observed tuple as the
    baseline, so a later cloud clear is never overwritten by the push."""
    local = _local(_NBIC.resolved_to(626909))
    stored = cloud_sync._cloud_observation_snapshot(_remote_nbic("53482"), [], [])
    baseline = cloud_sync._baseline_observation_compare_payload(json.loads(stored)["observation"])
    assert _classify(local, _remote_nbic("53482"), baseline) == "local_only"
    assert _classify(local, _remote(None), baseline) == "conflict"
