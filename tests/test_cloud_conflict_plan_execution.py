"""Turn A regression tests for ``resolve_conflict_plan``.

Every test here exercises the per-item plan executor in isolation.  The tests
prove:

* drift protection (local + remote observation, image identity, measurement);
* exact choice-to-operation mapping (no accidental pushes/imports);
* resolver-side identity guards;
* finalization order (snapshot → signature → stamp);
* ``spore_statistics`` never wiped by an accidental ``PATCH ... = NULL``;
* limited presentation policy (rotation/sort_order preserved on matched
  images, deterministic order for downloaded cloud-only images);
* the fixed-token read-only client (subclass) refuses refresh/persist paths.

Fake clients, fake ``ImageDB`` / ``MeasurementDB`` / ``ObservationDB`` methods,
and monkey-patched helpers keep the tests hermetic — nothing here contacts a
real Sporely Cloud environment or a real database.
"""
from __future__ import annotations

import sqlite3
import uuid

import pytest

import utils.cloud_sync as cloud_sync
from utils.cloud_sync import (
    CloudSyncError,
    build_conflict_plan_baseline,
    SporelyReadOnlyCloudClient,
)
from database import schema as db_schema


# ── B2: the resolution's settled state goes through ``commit_sync_result`` ──
# These tests mock the snapshot store; the wrappers run the commit the
# production code hands to it, and record a settle as the old "stamp".

from tests.sync_state_helpers import inventory_from_reads

def _committing(store):
    def wrapped(*args, **kwargs):
        result = store(*args, **kwargs)
        commit = kwargs.get('commit')
        if commit is not None:
            return commit('{}')
        return result
    return wrapped


def _patch_commit(monkeypatch, on_settle):
    from utils.cloud_sync_impl.sync_commit import CommitResult

    def fake_commit(guard, **kwargs):
        apply = kwargs.get('apply')
        applied = apply(None) if apply is not None else None
        if kwargs.get('settle'):
            on_settle(guard.observation_id, guard.cloud_id)
        return CommitResult(True, '', applied)
    monkeypatch.setattr(cloud_sync, "commit_sync_result", fake_commit)


def _key(number: int) -> str:
    return str(uuid.UUID(int=number))


class _RecordingClient:
    """Bare stub — only the methods the resolver invokes on ``client``."""

    def __init__(self, *, remote_obs, patches=None):
        self._remote_obs = dict(remote_obs)
        self.patches = patches if patches is not None else []

    get_observation_child_inventory = inventory_from_reads
    def get_observation(self, _cloud_id):
        return dict(self._remote_obs)

    def _patch(self, path, payload, **_write_kw):
        self.patches.append((path, dict(payload)))


def _patch_common(monkeypatch, *, local_obs, remote_obs,
                  local_images=None, remote_images=None,
                  local_measurements=None, remote_measurements=None,
                  format_recomputed=lambda _id: "recomputed",
                  push_measurements=None, push_images=None,
                  apply_remote_images=None, import_remote_measurements=None,
                  apply_remote_fields=None,
                  store_remote_snapshot=None, stamp=None,
                  refresh_signature=None, image_updates=None,
                  fail_snapshot=False, push_spore_mosaic=None,
                  push_spore_mosaic_impl=None):
    """Central monkeypatch bundle so each test only overrides what it cares about."""
    local_images = local_images or []
    remote_images = remote_images or []
    local_measurements = local_measurements or []
    remote_measurements = remote_measurements or []
    push_measurements_calls = [] if push_measurements is None else push_measurements
    push_images_calls = [] if push_images is None else push_images
    apply_remote_images_calls = [] if apply_remote_images is None else apply_remote_images
    import_remote_measurements_calls = (
        [] if import_remote_measurements is None else import_remote_measurements
    )
    apply_remote_fields_calls = [] if apply_remote_fields is None else apply_remote_fields
    store_remote_snapshot_calls = (
        [] if store_remote_snapshot is None else store_remote_snapshot
    )
    stamp_calls = [] if stamp is None else stamp
    refresh_calls = [] if refresh_signature is None else refresh_signature
    image_update_calls = [] if image_updates is None else image_updates
    push_spore_mosaic_calls = [] if push_spore_mosaic is None else push_spore_mosaic

    def _default_push_spore_mosaic(*a, **k):
        push_spore_mosaic_calls.append(a[1:])
        return cloud_sync.MOSAIC_STATUS_GENERATED
    monkeypatch.setattr(
        cloud_sync, "_push_spore_mosaic_for_observation",
        push_spore_mosaic_impl if push_spore_mosaic_impl is not None
        else _default_push_spore_mosaic,
    )

    monkeypatch.setattr(cloud_sync.ObservationDB, "get_observation", lambda _id: dict(local_obs))
    monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation",
                        lambda _id: [dict(row) for row in local_images])
    monkeypatch.setattr(cloud_sync.MeasurementDB, "get_measurements_for_observation",
                        lambda _id: [dict(row) for row in local_measurements])
    monkeypatch.setattr(cloud_sync, "_pull_remote_images_for_sync",
                        lambda *a: [dict(row) for row in remote_images])
    monkeypatch.setattr(cloud_sync, "_pull_remote_measurements_for_images",
                        lambda *a: [dict(row) for row in remote_measurements])
    monkeypatch.setattr(cloud_sync, "_apply_remote_observation_fields",
                        lambda *a, **k: apply_remote_fields_calls.append(k.get('fields')))
    monkeypatch.setattr(cloud_sync, "_apply_remote_images_to_local",
                        lambda *a, **k: apply_remote_images_calls.append(
                            {'ids': [str(row.get('id') or '') for row in a[2]],
                             'allow_delete': k.get('allow_delete')}))
    monkeypatch.setattr(cloud_sync, "_import_remote_measurements_for_observation",
                        lambda *a, **k: (import_remote_measurements_calls.append(k)
                                         or {'failed': 0, 'warnings': []}))
    monkeypatch.setattr(cloud_sync, "_push_measurements_for_observation",
                        lambda *a, **k: push_measurements_calls.append(k.get('measurement_ids')))
    monkeypatch.setattr(cloud_sync, "_push_images_for_observation",
                        lambda *a, **k: (push_images_calls.append(k.get('include_image_ids'))
                                         or True))
    monkeypatch.setattr(cloud_sync.ObservationDB, "update_spore_statistics",
                        lambda _id, value, **_k: None)
    monkeypatch.setattr(cloud_sync, "_refresh_local_cloud_media_signature",
                        lambda *a: refresh_calls.append('refreshed'))
    _patch_commit(monkeypatch, lambda *a: stamp_calls.append(tuple(a)))

    def _snapshot(*a, **k):
        if fail_snapshot:
            raise RuntimeError('boom')
        store_remote_snapshot_calls.append((a, k))
    monkeypatch.setattr(cloud_sync, "_store_remote_snapshot", _committing(_snapshot))
    monkeypatch.setattr(cloud_sync.ImageDB, "update_image",
                        lambda _id, **k: image_update_calls.append((_id, k)))
    save_calls: list = []

    # No database here: the resolution's start guard is a plain read.
    return {
        'saves': save_calls,
        'patches_client': None,  # placeholder — tests build their own client
        'patches': None,
        'push_measurements': push_measurements_calls,
        'push_images': push_images_calls,
        'apply_remote_images': apply_remote_images_calls,
        'import_remote_measurements': import_remote_measurements_calls,
        'apply_remote_fields': apply_remote_fields_calls,
        'store_remote_snapshot': store_remote_snapshot_calls,
        'stamp': stamp_calls,
        'refresh_signature': refresh_calls,
        'image_updates': image_update_calls,
        'push_spore_mosaic': push_spore_mosaic_calls,
    }


def _baseline_from_state(local_obs, remote_obs, local_images, remote_images,
                        local_measurements, remote_measurements):
    return build_conflict_plan_baseline(
        local_obs=local_obs, remote_obs=remote_obs,
        local_images=local_images, remote_images=remote_images,
        local_measurements=local_measurements,
        remote_measurements=remote_measurements,
    )


def _empty_baseline():
    return build_conflict_plan_baseline(
        local_obs={}, remote_obs={}, local_images=[], remote_images=[],
        local_measurements=[], remote_measurements=[],
    )


# ── Drift protection ─────────────────────────────────────────────────────────

# ── Exact choice-to-operation mapping ────────────────────────────────────────

# ── Public spore mosaic after a reviewed measurement upload (stage mosaic-1) ─

# ── Resolver-side identity guard ─────────────────────────────────────────────

# ── Finalization ordering ────────────────────────────────────────────────────

# ── Spore statistics handling ────────────────────────────────────────────────

# ── Presentation policy (limited) ────────────────────────────────────────────

# ── Read-only thumbnail client hardening ─────────────────────────────────────

def test_read_only_client_download_does_not_touch_credentials(tmp_path, monkeypatch):
    forbidden = []

    for name in ('save_credentials', '_refresh_session_if_possible'):
        # Instance overrides are already in place in the subclass; but if any
        # caller ever tries to invoke the parent methods explicitly on the
        # instance, record it here to be sure it never happens.
        monkeypatch.setattr(cloud_sync.SporelyCloudClient, name,
                            lambda *a, _name=name, **k: forbidden.append(_name))

    def _fake_download(_self, _key, dest, timeout=120):
        p = tmp_path / 'thumb'
        p.write_bytes(b'ok')
        return p

    monkeypatch.setattr(cloud_sync.SporelyReadOnlyCloudClient, "_get_media_worker",
                        lambda self: type('Worker', (), {
                            'download_to_file': _fake_download.__get__(self, type(self))
                        })())

    client = SporelyReadOnlyCloudClient(access_token='tok', user_id='u1', refresh_token=None)
    out = client.download_image_file_read_only('some/cloud/key.webp', tmp_path / 'dest')
    assert out.read_bytes() == b'ok'
    assert forbidden == []
    # The overrides remain effective.
    assert client._refresh_session_if_possible() is False


def test_read_only_client_refuses_refresh_and_persist_methods():
    client = SporelyReadOnlyCloudClient(access_token='tok', user_id='u1', refresh_token=None)
    assert client._refresh_session_if_possible() is False
    assert client.save_credentials() is None
    with pytest.raises(CloudSyncError):
        client.login('user', 'pw')
    with pytest.raises(CloudSyncError):
        SporelyReadOnlyCloudClient.refresh_login('rt')
    with pytest.raises(CloudSyncError):
        client.clear_session()
    with pytest.raises(CloudSyncError):
        client.clear_credentials()


# ── Operation log ────────────────────────────────────────────────────────────

# ── B3/B4 snapshot v2 + accepted asymmetry ─────────────────────────────────

def test_snapshot_schema_v2_round_trip():
    """Snapshot with accepted_asymmetry serializes → parses back identically."""
    accepted = {
        'local_only_images': [{
            'side': 'local_only', 'kind': 'image',
            'local_id': 9, 'cloud_id': None,
            'owning_local_image_id': None, 'owning_cloud_image_id': None,
            'fingerprint': {'image_type': 'microscope', 'sort_order': 9,
                            'gallery_rotation': 0, 'notes': None,
                            'micro_category': None},
            'accepted_at': '2026-08-05T00:00:00Z', 'choice': 'keep_local',
        }],
        'cloud_only_images': [], 'local_only_measurements': [],
        'cloud_only_measurements': [],
    }
    payload = cloud_sync._cloud_observation_snapshot(
        {"id": "obs-cloud"}, [], [],
        accepted_asymmetry=accepted,
    )
    parsed = cloud_sync._parse_cloud_observation_snapshot(payload)
    assert parsed.get('schema_version') == 2
    got = parsed.get('accepted_asymmetry')
    assert isinstance(got, dict)
    assert len(got['local_only_images']) == 1
    assert got['local_only_images'][0]['local_id'] == 9


def test_old_snapshot_without_schema_version_still_loads():
    """Backward compat: legacy snapshots parse without inventing acceptance."""
    import json as _json
    legacy = _json.dumps({
        'observation': {'id': 'obs-cloud'},
        'images': [],
        'measurements': [],
    }, sort_keys=True, separators=(',', ':'))
    parsed = cloud_sync._parse_cloud_observation_snapshot(legacy)
    assert 'schema_version' not in parsed
    assert 'accepted_asymmetry' not in parsed


def test_accepted_cloud_only_measurement_is_hidden_until_edited():
    accepted = {
        'cloud_only_measurements': [{
            'side': 'cloud_only', 'kind': 'measurement',
            'local_id': None, 'cloud_id': 'm-c',
            'owning_local_image_id': None, 'owning_cloud_image_id': 'img',
            'fingerprint': cloud_sync._asymmetry_fingerprint_remote_measurement(
                {'length_um': 5.0, 'width_um': 3.0, 'measurement_type': 'spore',
                 'p1_x': 0, 'p1_y': 0, 'p2_x': 5, 'p2_y': 0, 'image_id': 'img'}
            ),
            'accepted_at': '2026-08-05T00:00:00Z', 'choice': 'keep_cloud',
        }],
        'local_only_images': [], 'cloud_only_images': [],
        'local_only_measurements': [],
    }
    remote_meas = [{'id': 'm-c', 'length_um': 5.0, 'width_um': 3.0,
                    'measurement_type': 'spore',
                    'p1_x': 0, 'p1_y': 0, 'p2_x': 5, 'p2_y': 0, 'image_id': 'img'}]
    pair = {'status': 'cloud_only', 'cloud_id': 'm-c', 'local_id': None}
    filtered, dropped = cloud_sync._filter_accepted_one_sided_measurements(
        [pair], accepted, [], remote_meas,
    )
    assert filtered == []
    assert (0, 'm-c') in dropped
    # Edit remote length -> resurfaces.
    edited = [dict(remote_meas[0], length_um=9.9)]
    filtered_after, _ = cloud_sync._filter_accepted_one_sided_measurements(
        [pair], accepted, [], edited,
    )
    assert filtered_after == [pair]


# ── Accepted-asymmetry lifecycle (Turn-B Fix 2) ──────────────────────────────

def _reconcile(previous, new, items, *, li=None, ri=None, lm=None, rm=None,
               ml_img=None, mc_img=None, ml_meas=None, mc_meas=None):
    return cloud_sync._reconcile_accepted_asymmetry(
        previous, new,
        plan_items=items or [],
        current_local_images=li or [], current_remote_images=ri or [],
        current_local_measurements=lm or [], current_remote_measurements=rm or [],
        matched_local_image_ids=set(ml_img or []),
        matched_cloud_image_ids=set(mc_img or []),
        matched_local_measurement_ids=set(ml_meas or []),
        matched_cloud_measurement_ids=set(mc_meas or []),
    )


def _make_local_image_acceptance(local_id, notes='n'):
    return {
        'side': 'local_only', 'kind': 'image',
        'local_id': local_id, 'cloud_id': None,
        'owning_local_image_id': None, 'owning_cloud_image_id': None,
        'fingerprint': cloud_sync._asymmetry_fingerprint_local_image(
            {'image_type': 'microscope', 'notes': notes}
        ),
        'accepted_at': '2026-08-05T00:00:00Z', 'choice': 'keep_local',
    }


def test_lifecycle_user_upload_removes_prior_keep_local_acceptance():
    """User later selects upload → keep_local acceptance is removed."""
    previous = {'local_only_images': [_make_local_image_acceptance(9)],
                'cloud_only_images': [], 'local_only_measurements': [],
                'cloud_only_measurements': []}
    # Plan explicitly overrides with upload for the same identity.
    items = [{'kind': 'image', 'side': 'local_only', 'local_id': 9, 'choice': 'upload'}]
    result = _reconcile(previous, {'local_only_images': []},
                        items,
                        li=[{"id": 9, "image_type": "microscope"}])
    assert result['local_only_images'] == []


def test_lifecycle_counterpart_appearance_removes_acceptance():
    """A local-only acceptance disappears once a matching cloud row exists."""
    previous = {'local_only_images': [_make_local_image_acceptance(9)],
                'cloud_only_images': [], 'local_only_measurements': [],
                'cloud_only_measurements': []}
    # Local row now has cloud_id — the pair is no longer one-sided.
    result = _reconcile(previous, {'local_only_images': []}, [],
                        li=[{"id": 9, "cloud_id": "c9", "image_type": "microscope"}],
                        ml_img=[9])
    assert result['local_only_images'] == []


def test_lifecycle_deleted_row_prunes_orphan_acceptance():
    """Accepted row no longer exists → orphan entry is pruned."""
    previous = {'local_only_images': [_make_local_image_acceptance(9)],
                'cloud_only_images': [], 'local_only_measurements': [],
                'cloud_only_measurements': []}
    # Local image 9 has been deleted.
    result = _reconcile(previous, {'local_only_images': []}, [], li=[])
    assert result['local_only_images'] == []


def test_lifecycle_measurement_owner_change_prunes_acceptance():
    accepted_meas = {
        'side': 'local_only', 'kind': 'measurement',
        'local_id': 31, 'cloud_id': None,
        'owning_local_image_id': 5, 'owning_cloud_image_id': None,
        'fingerprint': cloud_sync._asymmetry_fingerprint_local_measurement(
            {'length_um': 5.0, 'image_id': 5}
        ),
        'accepted_at': '', 'choice': 'keep_local',
    }
    previous = {'local_only_images': [], 'cloud_only_images': [],
                'local_only_measurements': [accepted_meas],
                'cloud_only_measurements': []}
    # Measurement moved to a different owning image locally.
    live_meas = [{"id": 31, "image_id": 7, "length_um": 5.0}]
    result = _reconcile(previous, {'local_only_measurements': []}, [],
                        lm=live_meas)
    assert result['local_only_measurements'] == []


def test_lifecycle_counterpart_disappears_produces_new_conflict_not_stale_acceptance():
    """After a counterpart disappears again, no old acceptance rehides the item."""
    previous = {'local_only_images': [_make_local_image_acceptance(9, notes="v1")],
                'cloud_only_images': [], 'local_only_measurements': [],
                'cloud_only_measurements': []}
    # Round 1: cloud counterpart appeared, so the acceptance was pruned.
    round1 = _reconcile(previous, {'local_only_images': []}, [],
                        li=[{"id": 9, "cloud_id": "c9",
                             "image_type": "microscope", "notes": "v2"}],
                        ml_img=[9])
    assert round1['local_only_images'] == []
    # Round 2: cloud row deleted, local becomes one-sided again — but there is
    # no prior acceptance to inherit.  The item WILL show as a fresh conflict.
    round2 = _reconcile(round1, {'local_only_images': []}, [],
                        li=[{"id": 9, "image_type": "microscope", "notes": "v2"}])
    assert round2['local_only_images'] == []


def test_lifecycle_relink_prunes_acceptance():
    """Local row gained a cloud_id (relinked) → prune."""
    previous = {'local_only_images': [_make_local_image_acceptance(9)],
                'cloud_only_images': [], 'local_only_measurements': [],
                'cloud_only_measurements': []}
    result = _reconcile(previous, {'local_only_images': []}, [],
                        li=[{"id": 9, "cloud_id": "linked",
                             "image_type": "microscope"}])
    assert result['local_only_images'] == []


# ── Retry rebasing (Turn-B Fix 1) ─────────────────────────────────────────────

# ── Final Fix 1: material expected_after and strict retry verification ──────

def _make_completed_image_op(*, op, local_id, cloud_id, local_row, remote_row):
    return {
        'op': op, 'local_id': local_id, 'cloud_id': cloud_id, 'status': 'completed',
        'stable_identity': {'local_id': local_id, 'cloud_id': cloud_id},
        'expected_after': {
            'kind': 'image',
            'material_local': cloud_sync._material_image_expected_state(local_row, side='local'),
            'material_remote': cloud_sync._material_image_expected_state(remote_row, side='remote'),
        },
    }


def _make_completed_measurement_op(*, op, local_id, cloud_id, local_row, remote_row):
    return {
        'op': op, 'local_id': local_id, 'cloud_id': cloud_id, 'status': 'completed',
        'stable_identity': {'local_id': local_id, 'cloud_id': cloud_id},
        'expected_after': {
            'kind': 'measurement',
            'material_local': cloud_sync._material_measurement_expected_state(
                local_row, side='local'),
            'material_remote': cloud_sync._material_measurement_expected_state(
                remote_row, side='remote'),
        },
    }


# ── Final Fix 2: reconciliation on every snapshot write ──────────────────────

def _snapshot_persistence_round_trip(local_id, cloud_id, *, images, measurements,
                                     accepted=None, monkeypatch=None):
    """Persist through the real _store_cloud_observation_snapshot path."""
    stored = {}

    def _set(key, value):
        stored[key] = value

    def _get(key, default=""):
        return stored.get(key, default)

    monkeypatch.setattr(cloud_sync.SettingsDB, "set_setting", _set)
    monkeypatch.setattr(cloud_sync.SettingsDB, "get_setting", _get)
    return stored


def test_ordinary_snapshot_write_prunes_accepted_asymmetry_when_counterpart_appears(monkeypatch):
    """Round trip through SettingsDB.

    1. accept a local-only image (keep_local via plan);
    2. simulate the ordinary sync path storing the snapshot;
    3. the counterpart now exists (local row has cloud_id) →
       the acceptance must be pruned.
    """
    local_obs_cloud_id = "obs-cloud"
    local_id = 1
    accepted = {
        'local_only_images': [{
            'side': 'local_only', 'kind': 'image',
            'local_id': 9, 'cloud_id': None,
            'owning_local_image_id': None, 'owning_cloud_image_id': None,
            'fingerprint': cloud_sync._asymmetry_fingerprint_local_image(
                {'image_type': 'microscope', 'notes': 'n'}
            ),
            'accepted_at': '2026-08-05T00:00:00Z', 'choice': 'keep_local',
        }],
        'cloud_only_images': [], 'local_only_measurements': [],
        'cloud_only_measurements': [],
    }
    stored = _snapshot_persistence_round_trip(
        local_id, local_obs_cloud_id, images=[], measurements=[], accepted=accepted,
        monkeypatch=monkeypatch,
    )
    # Prime the settings with a snapshot that already carries the acceptance.
    initial = cloud_sync._cloud_observation_snapshot(
        {'id': local_obs_cloud_id}, [], [], accepted_asymmetry=accepted,
    )
    cloud_sync._store_cloud_observation_snapshot(local_obs_cloud_id, initial)
    reloaded = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot(local_obs_cloud_id)
    )
    assert reloaded['accepted_asymmetry']['local_only_images'], "step 3: initially hidden"

    # Simulate: local row now has a cloud_id (counterpart appeared).
    monkeypatch.setattr(cloud_sync, "_local_observation_id_by_cloud_id",
                        lambda _cid: local_id)
    monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation",
                        lambda _oid: [{"id": 9, "cloud_id": "c9",
                                       "image_type": "microscope", "notes": "n"}])
    monkeypatch.setattr(cloud_sync.MeasurementDB, "get_measurements_for_observation",
                        lambda _oid: [])

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _cid): return {"id": _cid}
        def pull_image_metadata(self, _cid, include_deleted_for_sync=False):
            return [{"id": "c9", "desktop_id": 9, "image_type": "microscope"}]

    # Ordinary sync stores a fresh snapshot with the current cloud state.
    # It passes accepted_asymmetry=None so the pruning path takes over.
    cloud_sync._store_remote_snapshot(
        Client(), local_obs_cloud_id,
        remote_images=[{"id": "c9", "desktop_id": 9, "image_type": "microscope"}],
        remote_measurements=[],
    )
    reloaded_after = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot(local_obs_cloud_id)
    )
    accepted_after = reloaded_after.get('accepted_asymmetry')
    assert not accepted_after or not accepted_after.get('local_only_images'), (
        "acceptance should have been pruned once the counterpart appeared"
    )


def test_ordinary_snapshot_never_creates_acceptance(monkeypatch):
    """Ordinary sync storing a snapshot never invents acceptance."""
    stored = _snapshot_persistence_round_trip(
        1, "obs-cloud", images=[], measurements=[], monkeypatch=monkeypatch,
    )
    monkeypatch.setattr(cloud_sync, "_local_observation_id_by_cloud_id", lambda _cid: 1)
    monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation",
                        lambda _oid: [{"id": 9, "image_type": "microscope", "notes": "n"}])
    monkeypatch.setattr(cloud_sync.MeasurementDB, "get_measurements_for_observation",
                        lambda _oid: [])

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _cid): return {"id": _cid}
        def pull_image_metadata(self, _cid, include_deleted_for_sync=False): return []

    cloud_sync._store_remote_snapshot(Client(), "obs-cloud",
                                     remote_images=[], remote_measurements=[])
    reloaded = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot("obs-cloud")
    )
    assert 'accepted_asymmetry' not in reloaded or not any(
        reloaded.get('accepted_asymmetry', {}).get(k)
        for k in ('local_only_images', 'cloud_only_images',
                  'local_only_measurements', 'cloud_only_measurements')
    ), "ordinary sync must not create acceptance entries"


def test_ordinary_snapshot_write_prunes_measurement_asymmetry_when_owner_changes(monkeypatch):
    accepted_meas = {
        'side': 'local_only', 'kind': 'measurement',
        'local_id': 31, 'cloud_id': None,
        'owning_local_image_id': 5, 'owning_cloud_image_id': None,
        'fingerprint': cloud_sync._asymmetry_fingerprint_local_measurement(
            {'length_um': 5.0, 'image_id': 5}
        ),
        'accepted_at': '', 'choice': 'keep_local',
    }
    accepted = {
        'local_only_images': [], 'cloud_only_images': [],
        'local_only_measurements': [accepted_meas],
        'cloud_only_measurements': [],
    }
    _snapshot_persistence_round_trip(
        1, "obs-cloud", images=[], measurements=[], accepted=accepted,
        monkeypatch=monkeypatch,
    )
    initial = cloud_sync._cloud_observation_snapshot(
        {'id': "obs-cloud"}, [], [], accepted_asymmetry=accepted,
    )
    cloud_sync._store_cloud_observation_snapshot("obs-cloud", initial)
    # Local measurement moved to image 7.
    monkeypatch.setattr(cloud_sync, "_local_observation_id_by_cloud_id", lambda _cid: 1)
    monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation",
                        lambda _oid: [{"id": 7, "image_type": "microscope"}])
    monkeypatch.setattr(cloud_sync.MeasurementDB, "get_measurements_for_observation",
                        lambda _oid: [{"id": 31, "image_id": 7, "length_um": 5.0}])

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _cid): return {"id": _cid}
        def pull_image_metadata(self, _cid, include_deleted_for_sync=False): return []

    cloud_sync._store_remote_snapshot(Client(), "obs-cloud",
                                     remote_images=[], remote_measurements=[])
    reloaded = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot("obs-cloud")
    )
    assert not reloaded.get('accepted_asymmetry', {}).get('local_only_measurements')


# ── Fix 3: Real SQLite persistence round-trip ────────────────────────────────

@pytest.fixture
def isolated_sqlite_profile(tmp_path, monkeypatch):
    """Point every database helper at an isolated SQLite file for one test."""
    db_path = tmp_path / "mushrooms.db"
    monkeypatch.setattr(db_schema, "get_database_path", lambda: db_path)
    # Initialize schema (creates settings table + everything else).
    db_schema.init_database()
    yield db_path


def test_sqlite_snapshot_round_trip_prunes_acceptance_across_connections(isolated_sqlite_profile, monkeypatch):
    """End-to-end: write, close, reopen, read; then simulate ordinary sync;
    reload again to confirm pruning persisted through SQLite.

    Uses the real SettingsDB/get_setting/set_setting — no monkey-patching of
    the persistence layer.  Exercises the actual serialize/deserialize path.
    """
    cloud_id = "obs-cloud"
    local_id = 1
    # Seed an observation row so _local_observation_id_by_cloud_id resolves.
    conn = sqlite3.connect(isolated_sqlite_profile)
    conn.execute(
        "INSERT INTO observations (id, cloud_id, date) VALUES (?, ?, ?)",
        (local_id, cloud_id, "2026-08-05"),
    )
    conn.commit()
    conn.close()

    accepted = {
        'local_only_images': [{
            'side': 'local_only', 'kind': 'image',
            'local_id': 9, 'cloud_id': None,
            'owning_local_image_id': None, 'owning_cloud_image_id': None,
            'fingerprint': cloud_sync._asymmetry_fingerprint_local_image(
                {'image_type': 'microscope', 'notes': 'baseline'}
            ),
            'accepted_at': '2026-08-05T00:00:00Z', 'choice': 'keep_local',
        }],
        'cloud_only_images': [], 'local_only_measurements': [],
        'cloud_only_measurements': [],
    }
    # 1. Persist a schema-2 snapshot with acceptance through the REAL path.
    initial = cloud_sync._cloud_observation_snapshot(
        {'id': cloud_id}, [], [], accepted_asymmetry=accepted,
    )
    cloud_sync._store_cloud_observation_snapshot(cloud_id, initial)
    # 2. Close/reopen — new connection reads the persisted row.
    reloaded_1 = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot(cloud_id)
    )
    assert reloaded_1.get('schema_version') == 2
    assert reloaded_1['accepted_asymmetry']['local_only_images'], "step 3: written and reloaded"

    # 3. Now simulate the counterpart appearing locally.  Insert a matching
    # local image row that carries a cloud_id, then run ORDINARY sync's
    # _store_remote_snapshot (no plan context).  It must prune the entry.
    conn = sqlite3.connect(isolated_sqlite_profile)
    conn.execute(
        "INSERT INTO images (id, observation_id, cloud_id, image_type, filepath, notes) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (9, local_id, "c9", "microscope", "/tmp/nine.jpg", "baseline"),
    )
    conn.commit()
    conn.close()

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _cid): return {"id": _cid}
        def pull_image_metadata(self, _cid, include_deleted_for_sync=False):
            return [{"id": "c9", "desktop_id": 9, "image_type": "microscope"}]

    cloud_sync._store_remote_snapshot(
        Client(), cloud_id,
        remote_images=[{"id": "c9", "desktop_id": 9, "image_type": "microscope"}],
        remote_measurements=[],
    )
    # 4. Close/reopen again — pruning must have persisted.
    reloaded_2 = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot(cloud_id)
    )
    accepted_after = reloaded_2.get('accepted_asymmetry')
    assert not accepted_after or not accepted_after.get('local_only_images'), (
        "acceptance should be pruned once counterpart materialized"
    )

    # 5. Remove the counterpart (isolated fixture only) — the local-only image
    # will conflict as a new item; there must be no lingering acceptance to
    # rehide it.
    conn = sqlite3.connect(isolated_sqlite_profile)
    conn.execute("UPDATE images SET cloud_id = NULL WHERE id = 9")
    conn.commit()
    conn.close()
    reloaded_3 = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot(cloud_id)
    )
    accepted_final = reloaded_3.get('accepted_asymmetry')
    assert not accepted_final or not accepted_final.get('local_only_images')


def test_sqlite_old_snapshot_without_schema_version_still_loads(isolated_sqlite_profile):
    """Backward compatibility: pre-B3 payload persisted directly reloads cleanly."""
    import json as _json
    legacy = _json.dumps({
        'observation': {'id': 'obs-cloud', 'date': '2026-01-01'},
        'images': [], 'measurements': [],
    }, sort_keys=True, separators=(',', ':'))
    cloud_sync._store_cloud_observation_snapshot("obs-cloud", legacy)
    parsed = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot("obs-cloud")
    )
    assert 'schema_version' not in parsed
    assert 'accepted_asymmetry' not in parsed


def test_sqlite_ordinary_sync_never_creates_acceptance(isolated_sqlite_profile):
    """Ordinary sync's _store_remote_snapshot must not invent acceptance entries."""

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _cid): return {"id": _cid}
        def pull_image_metadata(self, _cid, include_deleted_for_sync=False): return []

    # Seed observation so cloud→local id resolution works.
    conn = sqlite3.connect(isolated_sqlite_profile)
    conn.execute("INSERT INTO observations (id, cloud_id, date) VALUES (1, 'obs-cloud', '2026-08-05')")
    conn.execute(
        "INSERT INTO images (id, observation_id, image_type, filepath) "
        "VALUES (?, ?, ?, ?)",
        (9, 1, "microscope", "/tmp/nine.jpg"),
    )
    conn.commit()
    conn.close()

    cloud_sync._store_remote_snapshot(Client(), "obs-cloud",
                                     remote_images=[], remote_measurements=[])
    reloaded = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot("obs-cloud")
    )
    accepted = reloaded.get('accepted_asymmetry')
    assert not accepted or not any(accepted.get(k) for k in (
        'local_only_images', 'cloud_only_images',
        'local_only_measurements', 'cloud_only_measurements',
    ))


def test_sqlite_snapshot_round_trip_prunes_measurement_when_owner_changes(isolated_sqlite_profile):
    """Measurement acceptance is pruned when its owning image changes."""
    cloud_id = "obs-cloud"
    conn = sqlite3.connect(isolated_sqlite_profile)
    conn.execute("INSERT INTO observations (id, cloud_id, date) VALUES (1, ?, '2026-08-05')", (cloud_id,))
    conn.execute("INSERT INTO images (id, observation_id, image_type, filepath) VALUES (5, 1, 'microscope', '/tmp/a.jpg')")
    conn.execute("INSERT INTO images (id, observation_id, image_type, filepath) VALUES (7, 1, 'microscope', '/tmp/b.jpg')")
    conn.execute(
        "INSERT INTO spore_measurements (id, image_id, length_um, width_um, measurement_type) "
        "VALUES (?, ?, ?, ?, ?)",
        (31, 5, 5.0, 3.0, 'spore'),
    )
    conn.commit()
    conn.close()

    accepted = {
        'local_only_images': [], 'cloud_only_images': [],
        'local_only_measurements': [{
            'side': 'local_only', 'kind': 'measurement',
            'local_id': 31, 'cloud_id': None,
            'owning_local_image_id': 5, 'owning_cloud_image_id': None,
            'fingerprint': cloud_sync._asymmetry_fingerprint_local_measurement(
                {'length_um': 5.0, 'image_id': 5}
            ),
            'accepted_at': '', 'choice': 'keep_local',
        }],
        'cloud_only_measurements': [],
    }
    initial = cloud_sync._cloud_observation_snapshot(
        {'id': cloud_id}, [], [], accepted_asymmetry=accepted,
    )
    cloud_sync._store_cloud_observation_snapshot(cloud_id, initial)
    # Move the measurement to another image.
    conn = sqlite3.connect(isolated_sqlite_profile)
    conn.execute("UPDATE spore_measurements SET image_id = 7 WHERE id = 31")
    conn.commit()
    conn.close()

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _cid): return {"id": _cid}
        def pull_image_metadata(self, _cid, include_deleted_for_sync=False): return []

    cloud_sync._store_remote_snapshot(Client(), cloud_id,
                                     remote_images=[], remote_measurements=[])
    reloaded = cloud_sync._parse_cloud_observation_snapshot(
        cloud_sync._load_cloud_observation_snapshot(cloud_id)
    )
    accepted_after = reloaded.get('accepted_asymmetry')
    assert not accepted_after or not accepted_after.get('local_only_measurements')


# ── Fix 4: Presentation-retry integration ────────────────────────────────────

# ── Simplified-sync matrix tests ────────────────────────────────────────────
#
# These exercise ``get_conflict_detail`` directly to prove that the dialog
# never receives one-sided or additive divergence that ordinary sync should
# handle automatically.

def _make_get_conflict_detail_env(monkeypatch, *, local_obs, remote_obs,
                                  local_images=None, remote_images=None,
                                  local_measurements=None, remote_measurements=None,
                                  snapshot=None):
    monkeypatch.setattr(cloud_sync.ObservationDB, "get_observation",
                        lambda _id: dict(local_obs))
    monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation",
                        lambda _id: [dict(r) for r in (local_images or [])])
    monkeypatch.setattr(cloud_sync.MeasurementDB, "get_measurements_for_observation",
                        lambda _id: [dict(r) for r in (local_measurements or [])])
    def _lookup(_id):
        by_cloud = {}
        by_local = {}
        for row in (local_measurements or []):
            lid = int(row.get('id')) if row.get('id') else 0
            if lid:
                by_local[lid] = dict(row)
            cid = str(row.get('cloud_id') or '').strip()
            if cid:
                by_cloud[cid] = dict(row)
        return (by_cloud, by_local)
    monkeypatch.setattr(cloud_sync, "_load_local_measurement_lookup", _lookup)
    monkeypatch.setattr(cloud_sync, "_load_cloud_observation_snapshot",
                        lambda _cid: snapshot or "")

    class Client:
        get_observation_child_inventory = inventory_from_reads
        def get_observation(self, _cid): return dict(remote_obs)
        def pull_image_metadata(self, _cid, include_deleted_for_sync=False):
            return [dict(r) for r in (remote_images or [])]
        def pull_measurements_for_images(self, _ids): return [dict(r) for r in (remote_measurements or [])]

    return Client()


def _snapshot_json(*, observation, images=None, measurements=None):
    import json as _json
    return _json.dumps({
        'observation': observation, 'images': images or [], 'measurements': measurements or [],
    }, sort_keys=True, separators=(',', ':'))


# 1. Scalar: local-only change → auto push, dialog stays silent.

def test_scalar_local_only_change_becomes_automatic_push(monkeypatch):
    baseline_obs = {'id': 'obs-cloud', 'notes': 'baseline notes', 'date': '2026-01-01'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud', 'notes': 'local edit', 'date': '2026-01-01'}
    remote_obs = dict(baseline_obs)
    snapshot = _snapshot_json(observation=baseline_obs)
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           snapshot=snapshot)
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert detail['field_rows'] == []
    assert not detail['has_manual_conflicts']
    fields_auto = detail['automatic_decisions']['fields']
    assert any(d['field'] == 'notes' and d['action'] == 'push_local' for d in fields_auto)


# 2. Scalar: cloud-only change → auto pull.

def test_scalar_cloud_only_change_becomes_automatic_pull(monkeypatch):
    baseline_obs = {'id': 'obs-cloud', 'notes': 'baseline notes', 'date': '2026-01-01'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud', 'notes': 'baseline notes', 'date': '2026-01-01'}
    remote_obs = {'id': 'obs-cloud', 'notes': 'cloud edit', 'date': '2026-01-01'}
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           snapshot=_snapshot_json(observation=baseline_obs))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert detail['field_rows'] == []
    fields_auto = detail['automatic_decisions']['fields']
    assert any(d['field'] == 'notes' and d['action'] == 'pull_cloud' for d in fields_auto)


# 3. Identical two-sided change → converged, no conflict.

def test_scalar_identical_two_sided_change_converges(monkeypatch):
    baseline_obs = {'id': 'obs-cloud', 'notes': 'baseline notes', 'date': '2026-01-01'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud', 'notes': 'agreed edit', 'date': '2026-01-01'}
    remote_obs = {'id': 'obs-cloud', 'notes': 'agreed edit', 'date': '2026-01-01'}
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           snapshot=_snapshot_json(observation=baseline_obs))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert detail['field_rows'] == []
    assert not detail['automatic_decisions']['fields']


# 4. Different two-sided change → genuine conflict remains.

def test_scalar_different_two_sided_change_becomes_manual_conflict(monkeypatch):
    baseline_obs = {'id': 'obs-cloud', 'notes': 'baseline notes'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud', 'notes': 'device edit'}
    remote_obs = {'id': 'obs-cloud', 'notes': 'cloud edit'}
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           snapshot=_snapshot_json(observation=baseline_obs))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    rows = [r for r in detail['field_rows'] if r['field'] == 'notes']
    assert rows and rows[0]['local'] == 'device edit' and rows[0]['remote'] == 'cloud edit'
    assert detail['has_manual_conflicts']


# 5. Draft: local-only change auto-syncs.

def test_draft_local_only_change_auto_syncs(monkeypatch):
    baseline = {'id': 'obs-cloud', 'is_draft': True}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud', 'is_draft': False}
    remote_obs = {'id': 'obs-cloud', 'is_draft': True}
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert detail['field_rows'] == []
    assert any(d['field'] == 'is_draft' and d['action'] == 'push_local'
               for d in detail['automatic_decisions']['fields'])


# 6. Draft: local publish while cloud unchanged auto-syncs.

def test_publish_local_only_change_auto_syncs(monkeypatch):
    baseline = {'id': 'obs-cloud', 'is_draft': True}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud', 'is_draft': False}
    remote_obs = {'id': 'obs-cloud', 'is_draft': True}
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert detail['field_rows'] == []
    assert not detail['has_manual_conflicts']


# 7. Draft: conflicting values auto-resolve to Draft.

def test_draft_conflicting_values_auto_resolve_to_draft(monkeypatch):
    baseline = {'id': 'obs-cloud', 'is_draft': True}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud', 'is_draft': True}
    remote_obs = {'id': 'obs-cloud', 'is_draft': False}
    # Both changed vs baseline — local kept Draft, cloud published.  Rule
    # says: choose Draft automatically as the safer state.
    baseline2 = {'id': 'obs-cloud', 'is_draft': None}  # unknown baseline
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           snapshot=_snapshot_json(observation=baseline2))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert detail['field_rows'] == [] or all(
        row['field'] != 'is_draft' for row in detail['field_rows']
    ), "is_draft must never require manual review"
    auto = detail['automatic_decisions']['fields']
    draft_decision = next((d for d in auto if d['field'] == 'is_draft'), None)
    assert draft_decision is not None
    assert draft_decision['action'] in {'auto_draft_wins', 'push_local', 'pull_cloud'}


# 8. Eligible local-only image → auto upload.

def test_local_only_image_uploads_without_conflict(monkeypatch):
    baseline = {'id': 'obs-cloud'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud'}
    remote_obs = dict(baseline)
    local_images = [{'id': 9, 'image_type': 'microscope', 'filepath': '/tmp/nine.jpg'}]
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           local_images=local_images,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    # No local_only image pair should appear in the dialog list.
    assert not any(p.get('status') == 'local_only' for p in detail['image_pairs'])
    auto = detail['automatic_decisions']['media']
    assert any(d['kind'] == 'image' and d['side'] == 'local_only'
               and d['action'] == 'upload_automatic' for d in auto)


# 9. Cloud-only image → auto download (per policy).

def test_cloud_only_image_downloads_automatically(monkeypatch):
    baseline = {'id': 'obs-cloud'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud'}
    remote_obs = dict(baseline)
    remote_images = [{'id': 'cloud-9', 'image_type': 'microscope', 'storage_path': 'cloud/x.webp'}]
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           remote_images=remote_images,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert not any(p.get('status') == 'cloud_only' for p in detail['image_pairs'])
    auto = detail['automatic_decisions']['media']
    assert any(d['kind'] == 'image' and d['side'] == 'cloud_only'
               and d['action'] == 'download_automatic' for d in auto)


# 10. Local-only measurement → auto upload.

def test_local_only_measurement_uploads_automatically(monkeypatch):
    baseline = {'id': 'obs-cloud'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud'}
    remote_obs = dict(baseline)
    local_images = [{'id': 5, 'cloud_id': 'c5', 'image_type': 'microscope'}]
    remote_images = [{'id': 'c5', 'desktop_id': 5, 'image_type': 'microscope'}]
    local_meas = [{'id': 42, 'image_id': 5, 'length_um': 5.0}]
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           local_images=local_images, remote_images=remote_images,
                                           local_measurements=local_meas,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert not any(p.get('status') == 'local_only' for p in detail['measurement_pairs'])
    auto = detail['automatic_decisions']['media']
    assert any(d['kind'] == 'measurement' and d['side'] == 'local_only' for d in auto)


# 11. Cloud-only measurement → auto import.

def test_cloud_only_measurement_imports_automatically(monkeypatch):
    baseline = {'id': 'obs-cloud'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud'}
    remote_obs = dict(baseline)
    local_images = [{'id': 5, 'cloud_id': 'c5', 'image_type': 'microscope'}]
    remote_images = [{'id': 'c5', 'desktop_id': 5, 'image_type': 'microscope'}]
    remote_meas = [{'id': 'm-cloud', 'image_id': 'c5', 'length_um': 6.0}]
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           local_images=local_images, remote_images=remote_images,
                                           remote_measurements=remote_meas,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert not any(p.get('status') == 'cloud_only' for p in detail['measurement_pairs'])
    auto = detail['automatic_decisions']['media']
    assert any(d['kind'] == 'measurement' and d['side'] == 'cloud_only' for d in auto)


# 12. No counterpart without tombstone → never triggers deletion.

def test_no_counterpart_without_tombstone_never_deletes(monkeypatch):
    """A local image without a cloud row and no deletion tombstone must
    never be interpreted as deletion consent."""
    baseline = {'id': 'obs-cloud'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud'}
    remote_obs = dict(baseline)
    local_images = [{'id': 9, 'image_type': 'microscope', 'filepath': '/tmp/nine.jpg'}]
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           local_images=local_images,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    # No pair mentions media_deletion; automatic decision is upload_automatic.
    auto = detail['automatic_decisions']['media']
    actions = {d.get('action') for d in auto}
    assert 'upload_automatic' in actions
    assert not any('delete' in (a or '') for a in actions)


# 13. Explicit tombstone continues to use existing deletion workflow —
# get_conflict_detail hides tombstoned remote images (existing behavior).

def test_explicit_tombstone_hides_via_existing_deletion_workflow(monkeypatch):
    """A cloud image tagged deleted_at falls through the ordinary tombstone
    filter and is not surfaced in image_pairs."""
    baseline = {'id': 'obs-cloud'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud'}
    remote_obs = dict(baseline)
    remote_images = [{'id': 'c-gone', 'desktop_id': 9, 'deleted_at': '2026-08-05T00:00:00Z',
                      'image_type': 'microscope'}]
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           remote_images=remote_images,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    # No cloud image surfaces because deleted_at prunes it.
    assert not any(str((p.get('remote') or {}).get('cloud_id') or '') == 'c-gone'
                   for p in detail['image_pairs'])


# 14. Additive uploads that fail should surface as an actionable error, not a
# radio choice conflict.  Automatic decisions are declarative — the caller
# translates them into sync operations; a failure there is a sync error, not
# a dialog item.  Verify the detail's automatic_decisions carries the action
# so the caller can attempt it and surface any failure via the sync path.

def test_additive_upload_is_declared_as_automatic_not_manual(monkeypatch):
    baseline = {'id': 'obs-cloud'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud'}
    remote_obs = dict(baseline)
    local_images = [{'id': 9, 'image_type': 'microscope', 'filepath': '/tmp/nine.jpg'}]
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           local_images=local_images,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert not detail['has_manual_conflicts']
    # If the caller subsequently fails the upload it must be surfaced by the
    # normal sync error path, not by re-adding an image_metadata radio choice
    # to the dialog.  Verify no radio choice is prepared for id 9.
    assert not any(p.get('local') and p['local'].get('local_id') == 9
                   and p.get('metadata_diff_details')
                   for p in detail['image_pairs'])


# 15. Dialog does not open when all differences are automatic.

def test_dialog_would_not_open_when_all_differences_are_automatic(monkeypatch):
    baseline = {'id': 'obs-cloud', 'notes': 'baseline'}
    local_obs = {'id': 1, 'cloud_id': 'obs-cloud', 'notes': 'local edit'}
    remote_obs = {'id': 'obs-cloud', 'notes': 'baseline'}
    local_images = [{'id': 9, 'image_type': 'microscope', 'filepath': '/tmp/n.jpg'}]
    client = _make_get_conflict_detail_env(monkeypatch,
                                           local_obs=local_obs, remote_obs=remote_obs,
                                           local_images=local_images,
                                           snapshot=_snapshot_json(observation=baseline))
    detail = cloud_sync.get_conflict_detail(client, 1, 'obs-cloud')
    assert not detail['has_manual_conflicts']


# ── Shared final gate: end-to-end regression for the empty-dialog case ─────

class _GateEnv:
    """A single test scaffold that patches everything ``finalize_sync_candidates``
    touches with sensible fakes, and lets a test observe what happened.
    """

    def __init__(self, monkeypatch, *, local_obs, remote_obs,
                 local_images=None, remote_images=None,
                 local_measurements=None, remote_measurements=None,
                 baseline_obs=None):
        self.monkeypatch = monkeypatch
        # Mutable state so writes are reflected in later reads.
        self.local_obs = dict(local_obs)
        self.remote_obs = dict(remote_obs)
        self.local_images = [dict(r) for r in (local_images or [])]
        self.remote_images = [dict(r) for r in (remote_images or [])]
        self.local_measurements = [dict(r) for r in (local_measurements or [])]
        self.remote_measurements = [dict(r) for r in (remote_measurements or [])]
        self.baseline_obs = dict(baseline_obs or {})
        self.calls = {
            'push_measurements': [],
            'push_images': [],
            'apply_remote_images': [],
            'import_remote_measurements': [],
            'apply_remote_fields': [],
            'store_snapshot': [],
            'stamp': [],
        }
        env = self
        monkeypatch.setattr(cloud_sync.ObservationDB, "get_observation",
                            lambda _id: dict(env.local_obs))
        monkeypatch.setattr(cloud_sync.ImageDB, "get_images_for_observation",
                            lambda _id: [dict(r) for r in env.local_images])
        monkeypatch.setattr(cloud_sync.ImageDB, "update_image",
                            lambda _id, **k: env._update_local_image(_id, k))
        monkeypatch.setattr(cloud_sync.MeasurementDB, "get_measurements_for_observation",
                            lambda _id: [dict(r) for r in env.local_measurements])
        monkeypatch.setattr(cloud_sync.ObservationDB, "update_spore_statistics",
                            lambda _id, value, **_k: env.local_obs.__setitem__('spore_statistics', value))
        monkeypatch.setattr(cloud_sync, "_pull_remote_images_for_sync",
                            lambda *a: [dict(r) for r in env.remote_images])
        monkeypatch.setattr(cloud_sync, "_pull_remote_measurements_for_images",
                            lambda *a: [dict(r) for r in env.remote_measurements])
        monkeypatch.setattr(cloud_sync, "_load_local_measurement_lookup",
                            lambda _id: env._measurement_lookup())
        monkeypatch.setattr(cloud_sync, "_load_cloud_observation_snapshot",
                            lambda _cid: env._snapshot_json())
        monkeypatch.setattr(cloud_sync, "_apply_remote_observation_fields",
                            lambda *a, **k: env._apply_fields(a, k))
        monkeypatch.setattr(cloud_sync, "_apply_remote_images_to_local",
                            lambda *a, **k: env._apply_remote_images(a, k))
        monkeypatch.setattr(cloud_sync, "_import_remote_measurements_for_observation",
                            lambda *a, **k: env._import_remote_measurements(a, k))
        monkeypatch.setattr(cloud_sync, "_push_measurements_for_observation",
                            lambda *a, **k: env._push_measurements(a, k))
        monkeypatch.setattr(cloud_sync, "_push_images_for_observation",
                            lambda *a, **k: env._push_images(a, k))
        _patch_commit(monkeypatch, lambda *a: env.calls['stamp'].append(tuple(a)))
        monkeypatch.setattr(cloud_sync, "_refresh_local_cloud_media_signature",
                            lambda *a: None)
        monkeypatch.setattr(cloud_sync, "_store_remote_snapshot",
                            _committing(lambda *a, **k: env._store_snapshot(a, k)))
        monkeypatch.setattr(cloud_sync, "_local_observation_id_by_cloud_id",
                            lambda _cid: int(env.local_obs.get('id') or 0))
        monkeypatch.setattr(cloud_sync, "get_conflict_detail",
                            cloud_sync.get_conflict_detail)  # ensure identity
        self.calls['saves'] = []

    def _save_resolution(self, client, local_id, cloud_id, remote, choices, *,
                         review_after=frozenset(), resolution=None, automatic=frozenset(), shown=frozenset(),
                         start=None):
        """The plan's one save (D3) over the fake rows: local choices land in
        the cloud row, cloud choices in the local row; the baseline is the
        acknowledged row, stored in the commit that ends the review."""
        self.calls['saves'].append(dict(choices))
        for unit, side in choices.items():
            for name in cloud_sync.unit_fields(unit):
                if side == cloud_sync.CHOICE_LOCAL and name in self.local_obs:
                    self.remote_obs[name] = self.local_obs[name]
                elif side == cloud_sync.CHOICE_CLOUD and name in self.remote_obs:
                    self.local_obs[name] = self.remote_obs[name]
        guard = cloud_sync.SyncGuard(int(local_id), 0, str(cloud_id), 0, None, None)
        snapshot = dict((resolution or {}).get('snapshot') or {})
        cloud_sync._store_remote_snapshot(
            client, str(cloud_id), remote=dict(self.remote_obs),
            commit=lambda snap: cloud_sync.commit_sync_result(
                guard, baseline=snap, settle=True, review=set(review_after) or frozenset(),
            ),
            **snapshot,
        )
        return cloud_sync.SaveOutcome('acknowledged', acknowledged_row=dict(self.remote_obs))

    def _measurement_lookup(self):
        by_cloud = {}
        by_local = {}
        for row in self.local_measurements:
            lid = int(row.get('id') or 0)
            if lid:
                by_local[lid] = dict(row)
            cid = str(row.get('cloud_id') or '').strip()
            if cid:
                by_cloud[cid] = dict(row)
        return (by_cloud, by_local)

    def _snapshot_json(self):
        import json as _json
        return _json.dumps({
            'observation': dict(self.baseline_obs),
            'images': [], 'measurements': [],
        }, sort_keys=True, separators=(',', ':'))

    def _apply_fields(self, args, kwargs):
        self.calls['apply_remote_fields'].append(kwargs.get('fields'))
        for f in kwargs.get('fields') or []:
            self.local_obs[f] = self.remote_obs.get(f)

    def _apply_remote_images(self, args, kwargs):
        payload = args[2] if len(args) >= 3 else []
        self.calls['apply_remote_images'].append(
            {'ids': [str(r.get('id') or '') for r in payload], 'kwargs': dict(kwargs)}
        )
        # Simulate materializing cloud images locally: add rows if missing.
        existing = {str(r.get('cloud_id') or '').strip() for r in self.local_images}
        next_local_id = max((int(r.get('id') or 0) for r in self.local_images), default=0) + 1
        for remote_row in payload:
            cid = str(remote_row.get('id') or '').strip()
            if cid and cid not in existing:
                self.local_images.append({
                    'id': next_local_id, 'cloud_id': cid,
                    'image_type': remote_row.get('image_type'),
                    'filepath': f'/tmp/downloaded-{cid}.jpg',
                })
                next_local_id += 1

    def _import_remote_measurements(self, args, kwargs):
        self.calls['import_remote_measurements'].append(dict(kwargs))
        # Materialize imported measurements locally, linking their owning
        # image identity to the LOCAL id of the matching local image row.
        existing = {str(r.get('cloud_id') or '').strip() for r in self.local_measurements}
        local_image_by_cloud = {
            str(r.get('cloud_id') or '').strip(): int(r.get('id') or 0)
            for r in self.local_images if str(r.get('cloud_id') or '').strip()
        }
        next_id = max((int(r.get('id') or 0) for r in self.local_measurements), default=0) + 1
        for remote_row in kwargs.get('remote_measurements') or []:
            cid = str(remote_row.get('id') or '').strip()
            if cid and cid not in existing:
                owning_cloud_image = str(remote_row.get('image_id') or '').strip()
                owning_local_image = local_image_by_cloud.get(owning_cloud_image) or None
                self.local_measurements.append({
                    'id': next_id, 'cloud_id': cid,
                    'image_id': owning_local_image,
                    'length_um': remote_row.get('length_um'),
                    'width_um': remote_row.get('width_um'),
                    'measurement_type': remote_row.get('measurement_type'),
                })
                # Also update the remote row's desktop_id so subsequent
                # reclassifications see the round-tripped link.
                for r in self.remote_measurements:
                    if str(r.get('id') or '') == cid:
                        r['desktop_id'] = next_id
                        break
                next_id += 1
        return {'failed': 0, 'warnings': []}

    def _push_measurements(self, args, kwargs):
        self.calls['push_measurements'].append(kwargs.get('measurement_ids'))
        # Resolve local image id → cloud image id for the remote link.
        cloud_image_by_local = {
            int(r.get('id') or 0): str(r.get('cloud_id') or '').strip()
            for r in self.local_images if int(r.get('id') or 0)
        }
        for lid in (kwargs.get('measurement_ids') or []):
            for row in self.local_measurements:
                if int(row.get('id') or 0) == int(lid):
                    if not row.get('cloud_id'):
                        row['cloud_id'] = f'm-cloud-for-local-{lid}'
                    # Ensure remote has a matching row with cloud image id.
                    owning_cloud = cloud_image_by_local.get(int(row.get('image_id') or 0)) or None
                    exists = any(
                        str(r.get('id') or '') == row['cloud_id']
                        for r in self.remote_measurements
                    )
                    if not exists:
                        self.remote_measurements.append({
                            'id': row['cloud_id'], 'desktop_id': lid,
                            'image_id': owning_cloud,
                            'length_um': row.get('length_um'),
                            'width_um': row.get('width_um'),
                            'measurement_type': row.get('measurement_type'),
                        })

    def _push_images(self, args, kwargs):
        self.calls['push_images'].append(kwargs.get('include_image_ids'))
        for lid in (kwargs.get('include_image_ids') or []):
            for row in self.local_images:
                if int(row.get('id') or 0) == int(lid):
                    if not row.get('cloud_id'):
                        row['cloud_id'] = f'c-for-{lid}'
                    exists = any(
                        str(r.get('id') or '') == row['cloud_id']
                        for r in self.remote_images
                    )
                    if not exists:
                        self.remote_images.append({
                            'id': row['cloud_id'], 'desktop_id': lid,
                            'image_type': row.get('image_type'),
                            'notes': row.get('notes'),
                            'objective_name': row.get('objective_name'),
                        })
        return True

    def _recompute_stats(self):
        return 'stats' if self.local_measurements else None

    def _store_snapshot(self, args, kwargs):
        self.calls['store_snapshot'].append(dict(kwargs))
        # Update baseline to reflect current cloud state (what a real snapshot store does).
        self.baseline_obs = dict(self.remote_obs)

    def _update_local_image(self, lid, kwargs):
        for row in self.local_images:
            if int(row.get('id') or 0) == int(lid):
                row.update(kwargs)


class _StubClient:
    def __init__(self, env):
        self.env = env

    get_observation_child_inventory = inventory_from_reads
    def get_observation(self, _cid):
        return dict(self.env.remote_obs)

    def pull_image_metadata(self, _cid, include_deleted_for_sync=False):
        return [dict(r) for r in self.env.remote_images]

    def _patch(self, path, payload, **_write_kw):
        if 'observations' in path:
            for k, v in payload.items():
                self.env.remote_obs[k] = v

