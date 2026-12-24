"""The observation field registry (sync-integrity C1), checked by behaviour.

``utils/cloud_sync_impl/reconciliation/fields.py`` declares every observation
field once. The first part checks the declaration against the outside world:
the cloud's physical columns, the local schema, the ``save_observation``
dispositions printed in the shared contract, and the comparison sets that
still live beside the normalisers.

The second part is the plan's coverage test (audit §9, C1). It does not
compare lists: for every field it makes a two-sided edit and runs the real
classifier (``_analyze_observation_field_changes``), the conflict dialog
(``get_conflict_detail``) and the plan executor (``resolve_conflict_plan``)
against the shared fake cloud and SQLite, and asserts:

- a synced field resolves either way and converges (both sides and the
  baseline agree, and the next push writes nothing);
- a preserve-only field is never sent as a value;
- a derived field follows its source;
- a bundle member moves with its bundle;
- no preserve-only or derived field is writable through the executor.

Strict xfails mark today's gaps, each with the package that closes it; when
the fix lands the test passes and its PR removes the marker.
"""
from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

import pytest

from database import schema
from database.models import ObservationDB
import utils.cloud_sync_impl.reconciliation.compare as compare
from utils import cloud_sync
from utils.cloud_sync_impl.reconciliation import fields as registry
from utils.cloud_sync_impl.reconciliation import identity, location_provenance, values
from tests.test_cloud_sync_interleavings import (
    InterleavingCloud,
    _baseline,
    _cloud,
    _pull,
)
from tests.test_sync_key_child_identity import (
    _create_full,
    _observation,
    _push,
    _row,
    _set,
    two_desktops,  # noqa: F401  (fixture)
)

ROOT = Path(__file__).resolve().parents[1]
F = registry.FIELDS_BY_NAME

#: ``public.observations`` in production, read with a read-only
#: ``information_schema`` query on 2026-12-16. D1 (not deployed) adds
#: ``row_version``.
PRODUCTION_COLUMNS_2026_12_16 = frozenset("""
ai_selected_at ai_selected_probability ai_selected_scientific_name ai_selected_service
ai_selected_taxon_id ai_state_json artportalen_id artsdata_id author auto_threshold captured_at
citation common_name country_code created_at data_provider date desktop_id determination_method
genus gps_accuracy gps_altitude gps_latitude gps_longitude habitat habitat_grows_on_note
habitat_host_common_name habitat_host_genus habitat_host_species habitat_nin2_note
habitat_nin2_path habitat_substrate_note habitat_substrate_path id image_key inaturalist_id
interesting_comment is_draft location location_precision location_public location_source
location_status media_version mushroomobserver_id notes open_comment private_comment
publish_target red_list_categories_json red_list_category region_id resolved_sporely_taxon_id
selected_sporely_taxon_id source_type species species_guess spore_data_visibility
spore_statistics sync_key synced_at taxon_identity_external_id taxon_identity_namespace
taxon_identity_raw_external_id taxon_identity_source_system taxon_identity_state thumb_key
uncertain unspontaneous updated_at user_id visibility
""".split())


# ── Part 1: the declaration ──────────────────────────────────────────────────

def test_every_cloud_column_has_exactly_one_entry():
    columns = [field.cloud_column for field in registry.OBSERVATION_FIELDS if field.cloud_column]
    assert len(columns) == len(set(columns))
    assert set(columns) - PRODUCTION_COLUMNS_2026_12_16 == {'row_version'}
    assert PRODUCTION_COLUMNS_2026_12_16 <= set(columns)


def test_every_entry_uses_the_fixed_vocabularies():
    for field in registry.OBSERVATION_FIELDS:
        assert field.ownership in registry.OWNERSHIPS, field
        if field.cloud_column is not None:
            assert field.disposition in registry.DISPOSITIONS, field
        if field.ownership == registry.DERIVED:
            assert field.derived_from, field
        if field.ownership == registry.PRESERVE_ONLY:
            assert field.push == registry.PUSH_PRESERVE, field
        if field.ownership in {
            registry.PRESERVE_ONLY, registry.CLOUD_ONLY_BUNDLE,
            registry.SERVER_OWNED, registry.OUTSIDE_SYNC,
        }:
            assert not field.executor_writable, field
        if field.disposition in {registry.DISPOSITION_SERVER, registry.DISPOSITION_OUTSIDE}:
            assert field.ownership in {registry.SERVER_OWNED, registry.OUTSIDE_SYNC}, field
        if field.classify == registry.CLASSIFY_FIELD:
            assert field.local_column is not None and field.apply is not None, field


def test_every_local_column_has_a_disposition(two_desktops):
    with sqlite3.connect(schema.get_database_path()) as connection:
        local = {row[1] for row in connection.execute("PRAGMA table_info(observations)")}
    mapped = {field.local_column for field in registry.OBSERVATION_FIELDS if field.local_column}
    assert local - mapped - set(registry.LOCAL_ONLY_COLUMNS) == set(), (
        "a new local observations column needs a registry entry or a LOCAL_ONLY_COLUMNS reason"
    )
    assert set(registry.LOCAL_ONLY_COLUMNS) <= local


def _contract_export() -> dict:
    text = (ROOT / "docs" / "supabase-sync-contract.md").read_text(encoding="utf-8")
    match = re.search(r"<!-- field-registry-export -->\s*```json\n(.*?)```", text, re.S)
    assert match, "the contract's field-registry block is missing"
    return json.loads(match.group(1))


def test_the_contract_prints_the_registry_export():
    assert _contract_export() == registry.registry_export()


#: D0 §1.1 and §1.2, written out by hand (not derived from the registry).
_D0_SCALAR_INPUTS = frozenset("""
date uncertain unspontaneous determination_method interesting_comment location location_public
location_precision is_draft visibility habitat habitat_nin2_path habitat_substrate_path
habitat_host_genus habitat_host_species habitat_host_common_name habitat_nin2_note
habitat_substrate_note habitat_grows_on_note notes open_comment publish_target artsdata_id
artportalen_id inaturalist_id mushroomobserver_id auto_threshold source_type citation
data_provider author spore_data_visibility
ai_selected_service ai_selected_taxon_id ai_selected_scientific_name ai_selected_probability
ai_selected_at red_list_category red_list_categories_json spore_statistics
""".split())
_D0_BUNDLE_INPUTS = frozenset("""
genus species common_name selected_sporely_taxon_id taxon_identity_state
taxon_identity_source_system taxon_identity_namespace taxon_identity_external_id
taxon_identity_raw_external_id
gps_latitude gps_longitude gps_altitude gps_accuracy location_source location_status
country_code region_id
""".split())
_D0_UNVERSIONED = frozenset("""
id user_id created_at updated_at media_version image_key thumb_key sync_key desktop_id
resolved_sporely_taxon_id row_version captured_at private_comment ai_state_json synced_at
""".split())


def test_the_three_sets_are_the_d0_sets():
    assert registry.SCALAR_INPUT_COLUMNS == _D0_SCALAR_INPUTS
    assert registry.BUNDLE_INPUT_COLUMNS == _D0_BUNDLE_INPUTS
    assert registry.VERSIONED_COLUMNS == _D0_SCALAR_INPUTS | _D0_BUNDLE_INPUTS | {'species_guess'}
    assert set(registry.COLUMN_DISPOSITIONS) - registry.VERSIONED_COLUMNS == _D0_UNVERSIONED
    assert registry.COLUMN_DISPOSITIONS['species_guess'] == ('derived', 'identity')
    export = registry.registry_export()
    dispositions = {column: tuple(pair) for column, pair in export['dispositions'].items()}
    assert set(export['versioned']) == {
        c for c, (d, _u) in dispositions.items() if d not in {'server', 'outside'}
    }
    assert set(export['scalar_inputs']) | set(export['bundle_inputs']) | {'species_guess'} == set(
        export['versioned']
    )
    assert not set(export['scalar_inputs']) & set(export['bundle_inputs'])
    assert {c for c, (_d, u) in dispositions.items() if u == 'identity'} == {
        'common_name', 'genus', 'selected_sporely_taxon_id', 'species', 'species_guess',
        'taxon_identity_external_id', 'taxon_identity_namespace', 'taxon_identity_raw_external_id',
        'taxon_identity_source_system', 'taxon_identity_state',
    }
    assert {c for c, (_d, u) in dispositions.items() if u == 'ai_selection'} == {
        f'ai_selected_{suffix}' for suffix in ('service', 'taxon_id', 'scientific_name', 'probability', 'at')
    }
    assert {c for c, (_d, u) in dispositions.items() if u == 'assessment'} == {
        'red_list_category', 'red_list_categories_json',
    }


def test_neighbouring_constants_agree_with_the_registry():
    assert registry.TAXON_IDENTITY_FIELD == identity.TAXON_IDENTITY_SYNC_FIELD
    point = {f.name: f for f in registry.OBSERVATION_FIELDS if f.bundle == registry.BUNDLE_POINT}
    assert set(location_provenance.LOCATION_COORDINATE_FIELDS) == {
        n for n, f in point.items() if f.classify == registry.CLASSIFY_FIELD
    }
    assert set(location_provenance.LOCATION_PROVENANCE_FIELDS) == {
        n for n, f in point.items() if f.value == 'provenance'
    }
    assert set(location_provenance.LOCATION_CLOUD_ONLY_BUNDLE_FIELDS) == {
        n for n, f in point.items() if f.ownership == registry.CLOUD_ONLY_BUNDLE
    }
    classified = [F[name] for name in registry.CLASSIFIED_OBSERVATION_FIELDS]
    assert values._OBSERVATION_INT_FIELDS == {f.name for f in classified if f.value == 'int'}
    assert values._OBSERVATION_FLOAT_FIELDS == {f.name for f in classified if f.value == 'float'}
    assert values._OBSERVATION_TIMESTAMP_FIELDS == {f.name for f in classified if f.compare == 'timestamp'}
    assert {f.name for f in classified if f.compare in {'float', 'gps'}} <= values._OBSERVATION_FLOAT_FIELDS
    assert not set(cloud_sync._STAGE_3B_LOCAL_ONLY_OBS_FIELDS) & {
        f.local_column for f in registry.OBSERVATION_FIELDS
        if f.push in {registry.PUSH_VALUE, registry.PUSH_PRESERVE}
    }


def test_every_pull_rule_has_an_implementation():
    rules = set(cloud_sync._PULL_VALUE_RULES) | cloud_sync._PULL_JOINT_RULES
    for field in registry.PULL_MODEL_FIELDS + registry.PULL_DIRECT_FIELDS:
        assert field.pull_rule in rules, field


def test_the_pull_applies_exactly_the_registry_fields():
    remote = {field.cloud_column: None for field in registry.OBSERVATION_FIELDS if field.cloud_column}
    kwargs = cloud_sync._remote_observation_update_kwargs(remote)
    extra = cloud_sync._remote_observation_extra_values(remote)
    assert set(kwargs) - {'allow_nulls'} == {f.local_column for f in registry.PULL_MODEL_FIELDS}
    assert set(extra) == {f.local_column for f in registry.PULL_DIRECT_FIELDS}


# ── Part 2: behaviour ────────────────────────────────────────────────────────

#: (baseline, desktop edit, web edit) for each kind of value; the web edit is
#: written in the cloud's own representation.
_VALUES = {
    'text': ('base text', 'desktop text', 'web text'),
    'date': ('2026-01-01', '2026-02-02', '2026-03-03'),
    'int': (1, 2, 3),
    'float': (0.25, 0.5, 0.75),
    'bool': (None, 1, False),
    'timestamp': ('2026-01-01T10:00:00+00:00', '2026-02-02T10:00:00+00:00', '2026-03-03T10:00:00+00:00'),
    'json': ('{"NO": "LC"}', '{"NO": "VU"}', {'NO': 'EN'}),
    'visibility': ('private', 'friends', 'public'),
    'spore_data_visibility': ('public', 'friends', 'private'),
    'location_precision': ('exact', 'hidden', 'region'),
    'publish_target': (None, 'artsobs_no', 'artportalen_se'),
    'country_code': ('NO', 'SE', 'FI'),
    'draft': (0, 1, True),
}
_NAME_VALUES = {
    'genus': ('Cortinarius', 'Amanita', 'Russula'),
    'species': ('violaceus', 'muscaria', 'emetica'),
    'common_name': ('fiolett slørsopp', 'rød fluesopp', 'kremle'),
}

#: Synced fields decided one by one (the location bundle has its own tests).
SYNCED_FIELDS = [
    f for f in registry.OBSERVATION_FIELDS
    if f.ownership == registry.SYNCED and f.classify == registry.CLASSIFY_FIELD
    and f.bundle != registry.BUNDLE_POINT
]


def _triple(field: registry.ObservationField):
    return _NAME_VALUES.get(field.name) or _VALUES[field.value]


def _linked_with(field: registry.ObservationField, base) -> tuple[InterleavingCloud, int, str]:
    cloud = InterleavingCloud()
    obs_id = _observation()
    _set("observations", obs_id, **{field.local_column: base}, sync_status="dirty")
    assert _push(cloud.client(), images=False)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    assert _row("observations", obs_id)["sync_status"] == "synced"
    return cloud, obs_id, obs_cloud_id


def _two_sided(field, cloud, obs_id, obs_cloud_id, local_value, web_value) -> None:
    _set("observations", obs_id, **{field.local_column: local_value}, sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), **{field.cloud_column: web_value})


def _sides(field: str, obs_id: int, cloud, obs_cloud_id: str) -> tuple:
    local = cloud_sync._observation_compare_payload(ObservationDB.get_observation(obs_id), local=True)
    remote = cloud_sync._observation_compare_payload(_cloud(cloud, obs_cloud_id), local=False)
    baseline = cloud_sync._baseline_observation_compare_payload(_baseline(obs_cloud_id))
    return local.get(field), remote.get(field), baseline.get(field)


def _agree(field: str, *values_) -> bool:
    return all(compare.same_observation(field, values_[0], v) for v in values_[1:])


def _plan(client, obs_id, obs_cloud_id, items: list[dict]) -> dict:
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    return cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "derived_statistics": "unchanged",
        "items": items,
    })


def _is_quiet(cloud, client) -> bool:
    """A successful push writes nothing for the observation."""
    before = len(cloud.writes("observations"))
    assert _push(client, images=False)["errors"] == []
    return len(cloud.writes("observations")) == before


@pytest.mark.parametrize("field", SYNCED_FIELDS, ids=lambda f: f.name)
def test_the_classifier_sees_a_two_sided_edit_of_every_synced_field(two_desktops, field):
    base, local_value, web_value = _triple(field)
    cloud, obs_id, obs_cloud_id = _linked_with(field, base)
    _two_sided(field, cloud, obs_id, obs_cloud_id, local_value, web_value)

    changes = cloud_sync._analyze_observation_field_changes(
        ObservationDB.get_observation(obs_id), _cloud(cloud, obs_cloud_id), _baseline(obs_cloud_id),
    )
    # A two-valued field edited on both sides can only agree.
    expected = "shared_same_fields" if field.value == 'draft' else "conflict_fields"
    assert field.name in changes[expected], changes


@pytest.mark.parametrize("field", [
    pytest.param(
        f, id=f.name,
    )
    for f in SYNCED_FIELDS if f.name != 'is_draft'
])
def test_conflict_detail_offers_a_two_sided_edit_of_every_synced_field(two_desktops, field):
    base, local_value, web_value = _triple(field)
    cloud, obs_id, obs_cloud_id = _linked_with(field, base)
    _two_sided(field, cloud, obs_id, obs_cloud_id, local_value, web_value)

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert field.name in [row["field"] for row in detail["field_rows"]]


@pytest.mark.parametrize("choice", ["local", "cloud"])
@pytest.mark.parametrize("field", SYNCED_FIELDS, ids=lambda f: f.name)
def test_every_synced_field_resolves_either_way_and_converges(two_desktops, field, choice):
    base, local_value, web_value = _triple(field)
    cloud, obs_id, obs_cloud_id = _linked_with(field, base)
    _two_sided(field, cloud, obs_id, obs_cloud_id, local_value, web_value)
    client = cloud.client()
    chosen = (
        cloud_sync._observation_compare_payload({field.local_column: local_value}, local=True)
        if choice == 'local'
        else cloud_sync._observation_compare_payload({field.cloud_column: web_value}, local=False)
    )[field.name]

    _plan(client, obs_id, obs_cloud_id, [{"kind": "field", "field": field.name, "choice": choice}])

    local, remote, baseline = _sides(field.name, obs_id, cloud, obs_cloud_id)
    assert _agree(field.name, chosen, local, remote, baseline), (chosen, local, remote, baseline)
    assert _is_quiet(cloud, client), "a converged field sends nothing more"


# ── Preserve-only ────────────────────────────────────────────────────────────

def _sent_values(cloud, column: str) -> list:
    return [
        write["payload"][column]
        for write in cloud.writes("observations")
        if isinstance(write.get("payload"), dict) and column in write["payload"]
    ]


@pytest.mark.parametrize("field", sorted(registry.PRESERVE_ONLY_FIELDS))
def test_a_preserve_only_field_is_never_sent_as_a_value(two_desktops, field):
    spec = F[field]
    cloud = InterleavingCloud()
    obs_id = _observation()
    client = cloud.client()
    assert _push(client, images=False)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    # The cloud assigns it; the pull brings it to the desktop.
    cloud.edit_elsewhere("observations", int(obs_cloud_id), **{spec.cloud_column: "web-region"})
    _pull(client)
    assert _row("observations", obs_id)[spec.local_column] == "web-region"
    # An ordinary desktop edit of another field goes out without the value.
    _set("observations", obs_id, notes="n", sync_status="dirty")
    assert _push(client, images=False)["errors"] == []
    assert _cloud(cloud, obs_cloud_id)["notes"] == "n", "the push ran and sent the unrelated edit"
    assert all(value is None for value in _sent_values(cloud, spec.cloud_column))
    # No desktop writer changes it; if a local write did, it is still never
    # sent (today the push stops for review instead).
    _set("observations", obs_id, **{spec.local_column: "edited-region"}, sync_status="dirty")
    _push(client, images=False)
    assert all(value is None for value in _sent_values(cloud, spec.cloud_column))
    assert _cloud(cloud, obs_cloud_id)[spec.cloud_column] == "web-region"


# ── Executor writability ─────────────────────────────────────────────────────

_WRITABLE_UNTIL = {
    'species_guess': "audit §5: species_guess is still decidable in the dialog until C3",
    'spore_statistics': "spore statistics are still decided as a field until C2",
}


@pytest.mark.parametrize("field", [
    pytest.param(
        f, id=f.name,
        marks=pytest.mark.xfail(strict=True, reason=_WRITABLE_UNTIL[f.name])
        if f.name in _WRITABLE_UNTIL else (),
    )
    for f in registry.OBSERVATION_FIELDS
    if not (f.ownership == registry.SYNCED and f.executor_writable)
])
def test_the_executor_writes_no_field_that_is_not_a_decision(two_desktops, field):
    cloud = InterleavingCloud()
    obs_id = _observation(notes="first")
    client = cloud.client()
    assert _push(client, images=False)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    before = len(cloud.writes("observations"))

    with pytest.raises(cloud_sync.CloudSyncError, match="cannot be resolved one by one"):
        _plan(client, obs_id, obs_cloud_id, [{"kind": "field", "field": field.name, "choice": "local"}])
    assert len(cloud.writes("observations")) == before


def test_a_refused_plan_does_not_link_an_unlinked_row_first(two_desktops):
    """The refusal comes before every write, the sync-key adoption link included."""
    cloud = InterleavingCloud()
    obs_id = _observation(notes="first")
    client = cloud.client()
    assert _push(client, images=False)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    # The row lost its link but keeps its key, as after an adoption conflict.
    _set("observations", obs_id, cloud_id=None, sync_status="dirty")

    with pytest.raises(cloud_sync.CloudSyncError, match="cannot be resolved one by one"):
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
            "baseline": {}, "derived_statistics": "unchanged",
            "items": [{"kind": "field", "field": "region_id", "choice": "local"}],
        })
    assert _row("observations", obs_id)["cloud_id"] is None


# ── Derived ──────────────────────────────────────────────────────────────────

#: 'local' closed in D3 stage 2: the chosen name travels as the identity
#: operation, and the server derives the guess from it (D0 §1.4).
_GUESS_GAPS = {
    'cloud': "C3: the plan's partial pull applies genus and species with allow_nulls, "
             "which skips update_observation's guess derivation (models.py:2412), so the "
             "old local guess stays beside the cloud name",
}


@pytest.mark.parametrize("choice", [
    pytest.param(c, marks=pytest.mark.xfail(strict=True, reason=_GUESS_GAPS[c])) if c in _GUESS_GAPS
    else pytest.param(c)
    for c in ("local", "cloud")
])
def test_species_guess_follows_the_chosen_name(two_desktops, choice):
    """The web never writes the guess (audit §5): only the names move there."""
    genus = F['genus']
    cloud, obs_id, obs_cloud_id = _linked_with(genus, 'Cortinarius')
    _set("observations", obs_id, genus='Amanita', species='muscaria',
         species_guess='Amanita muscaria', sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus='Russula', species='emetica')
    client = cloud.client()

    _plan(client, obs_id, obs_cloud_id, [
        {"kind": "field", "field": "genus", "choice": choice},
        {"kind": "field", "field": "species", "choice": choice},
    ])

    row = _row("observations", obs_id)
    assert row["species_guess"] in {None, f"{row['genus']} {row['species']}"}
    # The guess reads the same on both sides and in the baseline: a derived
    # field never becomes a difference of its own.
    local, remote, baseline = _sides('species_guess', obs_id, cloud, obs_cloud_id)
    assert _agree('species_guess', local, remote, baseline), (local, remote, baseline)
    assert _is_quiet(cloud, client)


def test_a_pulled_name_rederives_the_guess(two_desktops):
    genus = F['genus']
    cloud, obs_id, obs_cloud_id = _linked_with(genus, 'Cortinarius')
    cloud.edit_elsewhere("observations", int(obs_cloud_id), genus='Russula', species='emetica')

    _pull(cloud.client())

    row = _row("observations", obs_id)
    assert (row["genus"], row["species"]) == ('Russula', 'emetica')
    assert row["species_guess"] == 'Russula emetica'


def test_spore_statistics_follow_the_measurements(two_desktops, tmp_path):
    """A plan that recomputes statistics puts the measurements' value on both sides."""
    cloud = InterleavingCloud()
    obs_id, _image_id, _measurement_id = _create_full(tmp_path)
    client = cloud.client()
    assert _push(client)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    expected = _stats_of(obs_id)
    assert expected, "the fixture's measurement yields statistics"
    stale = '{"stale": true}'
    _set("observations", obs_id, spore_statistics=stale, sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), spore_statistics={"web": "stale"})
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)

    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "derived_statistics": "recompute_from_measurements",
        "items": [],
    })

    local, remote, baseline = _sides('spore_statistics', obs_id, cloud, obs_cloud_id)
    recomputed = values._normalize_observation_json_value(expected)
    assert _agree('spore_statistics', recomputed, local, remote, baseline), (local, remote, baseline)


# ── Bundles ──────────────────────────────────────────────────────────────────

def _linked_at(lat: float, lon: float) -> tuple[InterleavingCloud, int, str]:
    cloud = InterleavingCloud()
    obs_id = _observation(gps_latitude=lat, gps_longitude=lon)
    assert _push(cloud.client(), images=False)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    cloud.edit_elsewhere("observations", int(obs_cloud_id), location_source='manual',
                         location_status='acquired', gps_altitude=None, gps_accuracy=None)
    _pull(cloud.client())
    return cloud, obs_id, obs_cloud_id


_POINT_MEMBERS = sorted(
    f.name for f in registry.OBSERVATION_FIELDS
    if f.bundle == registry.BUNDLE_POINT and f.classify != registry.CLASSIFY_FIELD
)


@pytest.mark.parametrize("member", _POINT_MEMBERS)
def test_a_cloud_change_to_any_point_member_conflicts_with_a_desktop_move(two_desktops, member):
    cloud, obs_id, obs_cloud_id = _linked_at(60.1, 10.1)
    _set("observations", obs_id, gps_latitude=61.0, gps_longitude=11.0, sync_status="dirty")
    change = {'location_source': 'device_gps', 'location_status': 'unavailable',
              'gps_altitude': 120.0, 'gps_accuracy': 8.0}
    cloud.edit_elsewhere("observations", int(obs_cloud_id), **{member: change[member]})

    changes = cloud_sync._analyze_observation_field_changes(
        ObservationDB.get_observation(obs_id), _cloud(cloud, obs_cloud_id), _baseline(obs_cloud_id),
    )
    assert set(location_provenance.LOCATION_COORDINATE_FIELDS) <= set(changes["conflict_fields"]), changes


def test_choosing_the_cloud_point_brings_the_whole_bundle(two_desktops):
    """The dialog sends one choice on the latitude row for the bundle."""
    cloud, obs_id, obs_cloud_id = _linked_at(60.1, 10.1)
    _set("observations", obs_id, gps_latitude=61.0, gps_longitude=11.0, sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_latitude=62.0, gps_longitude=12.0,
                         location_source='device_gps', location_status='acquired',
                         gps_altitude=120.0, gps_accuracy=8.0)
    client = cloud.client()

    _plan(client, obs_id, obs_cloud_id, [{"kind": "field", "field": "gps_latitude", "choice": "cloud"}])

    row = _row("observations", obs_id)
    assert (row["gps_latitude"], row["gps_longitude"]) == (62.0, 12.0)
    assert (row["location_source"], row["location_status"]) == ('device_gps', 'acquired')
    baseline = _baseline(obs_cloud_id)
    remote = _cloud(cloud, obs_cloud_id)
    assert (remote["gps_altitude"], remote["gps_accuracy"]) == (120.0, 8.0)
    for name in registry.LOCATION_BUNDLE_KEYS:
        assert name in baseline, f"{name} missing from the baseline"
        assert _agree(name, baseline[name], remote.get(name)), name
    assert _is_quiet(cloud, client)


#: Every splittable bundle is enforced since D3 stage 2 (the plan refuses a
#: unit chosen from both sides; D0 §14.1 item 1). A new bundle the desktop
#: does not enforce yet gets its reason here.
_NOT_YET_ENFORCED: dict[str, str] = {}

#: Bundles with two or more members the executor can decide.
_SPLITTABLE = sorted({
    f.bundle for f in registry.OBSERVATION_FIELDS
    if f.bundle and f.executor_writable
    and sum(1 for g in registry.OBSERVATION_FIELDS if g.bundle == f.bundle and g.executor_writable) > 1
})


@pytest.mark.parametrize("bundle", [
    pytest.param(
        b, id=b,
        marks=pytest.mark.xfail(strict=True, reason=_NOT_YET_ENFORCED[b])
        if b not in registry.DESKTOP_ENFORCED_BUNDLES else (),
    )
    for b in _SPLITTABLE
])
def test_a_bundle_is_never_split_between_the_sides(two_desktops, bundle):
    """Opposite choices for two members of one bundle never land half and half."""
    members = [
        f for f in registry.OBSERVATION_FIELDS
        if f.bundle == bundle and f.executor_writable and f.cloud_column and f.local_column
    ]
    first, second = members[0], members[1]
    cloud = InterleavingCloud()
    obs_id = _observation()
    client = cloud.client()
    assert _push(client, images=False)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    local_edit, web_edit = {}, {}
    for member in (first, second):
        _base, local_value, web_value = _triple(member) if member.value != 'float' else (None, 61.0, 62.0)
        local_edit[member.local_column] = local_value
        web_edit[member.cloud_column] = web_value
    _set("observations", obs_id, **local_edit, sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), **web_edit)

    writes_before = len(cloud.writes("observations"))
    row_before = _row("observations", obs_id)
    try:
        _plan(client, obs_id, obs_cloud_id, [
            {"kind": "field", "field": first.name, "choice": "local"},
            {"kind": "field", "field": second.name, "choice": "cloud"},
        ])
    except cloud_sync.CloudSyncError as exc:
        # Refusing the split plan keeps the bundle whole, if nothing was written.
        assert "same side" in str(exc), exc
        assert len(cloud.writes("observations")) == writes_before
        assert _row("observations", obs_id) == row_before
        return
    row = _row("observations", obs_id)
    sides = set()
    for member in (first, second):
        local_payload = cloud_sync._observation_compare_payload(row, local=True)[member.name]
        if _agree(member.name, local_payload, cloud_sync._observation_compare_payload(
                {member.local_column: local_edit[member.local_column]}, local=True)[member.name]):
            sides.add('local')
        elif _agree(member.name, local_payload, cloud_sync._observation_compare_payload(
                {member.cloud_column: web_edit[member.cloud_column]}, local=False)[member.name]):
            sides.add('cloud')
        else:
            pytest.fail(f"{member.name} holds neither side's edit: {row[member.local_column]!r}")
    assert len(sides) == 1, f"{first.name} and {second.name} came from different sides"


def _stats_of(observation_id):
    """The observation's spore statistics text (``MeasurementDB.format_spore_statistics``)."""
    from database.models import MeasurementDB

    return MeasurementDB.format_spore_statistics(MeasurementDB.get_measurements_for_observation(int(observation_id)))
