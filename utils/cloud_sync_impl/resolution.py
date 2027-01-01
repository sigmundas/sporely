"""A conflict resolution as a local rebase (redesign §11.4, stage R4).

The dialog (or a preset) decides from one comparison (``get_conflict_detail``),
whose ``plan_baseline['shown']`` records what it showed: the cloud rows with
their versions, the local row's revision, link and baseline revision, and the
ids of the reviews it read. Apply writes nothing to the cloud. In one
committer transaction (``sync_commit.commit_resolution``) it refuses unless
all of that is unchanged, then:

- moves each decided unit's baseline to the cloud value shown (observation
  units in the observation baseline, each decided photo and measurement in
  its own child baseline at the shown ``row_version``);
- a cloud-side choice also writes the shown value locally and ends that
  unit's intent;
- a local-side choice records the unit's intent (the row stays pending if
  the app stops before the sync); a cloud dependent chosen beside a local
  dependency (a local point with the cloud's country) is recorded as a
  restatement the ordinary save carries;
- ends the reviews it decided: a collective or ``*`` review only when every
  row the comparison showed is decided.

Then the ordinary sync sends what is left: a local-side unit has ``cloud =
baseline != local`` and is sent through the ordinary writer at the version
it reads; if the cloud changed since the comparison, both sides differ and
the unit is reviewed again. Known limit: a cloud change that returns to the
shown value before the sync (A -> C -> A) is not seen.

Manual resolution stays isolated to the explicitly selected rows and fields:
nothing outside the plan's items is decided, and undecided units keep their
baseline and their reviews.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from database import observation_sync_state as state
from database.models import ImageDB, MeasurementDB, ObservationDB

from utils.cloud_sync_impl.baseline import (
    _cloud_keep_entries,
    _cloud_observation_snapshot,
    _load_cloud_observation_snapshot,
    _normalize_accepted_asymmetry_for_snapshot,
    _parse_cloud_observation_snapshot,
    _with_previous_observation_fields,
    image_snapshot_element,
    measurement_snapshot_element,
)
from utils.cloud_sync_impl.common import _safe_int
from utils.cloud_sync_impl.conflict_detail import STATISTICS_UNIT, choice_specs, coverage_key
from utils.cloud_sync_impl.conflict_detail import item_unit as _item_unit
from utils.cloud_sync_impl.conflict_plan import (
    _build_accepted_asymmetry_from_plan,
    _validate_plan_field_items,
    _validate_plan_identity_state,
)
from utils.cloud_sync_impl.errors import CloudSyncError
from utils.cloud_sync_impl.observation_save_push import (
    _DEPENDENT_PAIRS,
    _FACADE_HOOKS,
    _b2_review_units,
    _b2_units,
    CHOICE_CLOUD,
    CHOICE_LOCAL,
    GUESS_CHOICE,
    dependency_replaces_dependent,
    unit_fields,
)
from utils.cloud_sync_impl.image_policy import carry_cloud_image_storage_intent
from utils.cloud_sync_impl.photo_decision import classify_photo
from utils.cloud_sync_impl.pull_identity import photo_held_in_another_observation
from utils.cloud_sync_impl.reconciliation.fields import BUNDLE_GEOGRAPHY, BUNDLE_IDENTITY, BUNDLE_POINT
from utils.cloud_sync_impl.reconciliation.measurements import _normalize_measurement_type_value
from utils.cloud_sync_impl.sync_lock import exclusive_sync_entry

_RECOMPUTE = 'recompute_from_measurements'
#: The measurement columns a cloud-side choice writes (presentation stays).
_MEASUREMENT_VALUE_COLUMNS = (
    'length_um', 'width_um', 'measurement_type', 'p1_x', 'p1_y', 'p2_x', 'p2_y',
    'p3_x', 'p3_y', 'p4_x', 'p4_y', 'measured_at',
)


#: The dialog's presets (``CloudConflictDialog._apply_preset``), by choice
#: kind: ``(field and photo metadata, local-only row, cloud-only row)``.
_PRESET_CHOICES = {
    'keep_local': ('local', 'upload', 'keep_cloud'),
    'keep_cloud': ('cloud', 'keep_local', 'download'),
    'merge': ('local', 'upload', 'download'),
}


def preset_plan(detail: dict, preset: str) -> dict:
    """A whole-observation preset as a plan over the comparison's choices."""
    if preset not in _PRESET_CHOICES:
        raise CloudSyncError(f'Unknown conflict resolution {preset!r}')
    side_choice, local_only, cloud_only = _PRESET_CHOICES[preset]
    items = []
    for spec in choice_specs(detail):
        side = spec.get('side')
        if spec['kind'] in {'field', 'image_metadata'} or side == 'matched':
            choice = side_choice
        elif spec.get('deleted_here') and preset == 'keep_local':
            choice = 'delete_cloud'         # this device's side of it is its deletion
        elif spec.get('held_image_id') and preset != 'keep_local':
            choice = 'move_here'            # its copy here is no download: it follows the cloud's move
        else:
            choice = local_only if side == 'local_only' else cloud_only
        items.append({**spec, 'choice': choice})
    split = any(item['kind'] == 'measurement' and item['choice'] in {'keep_local', 'keep_cloud'} for item in items)
    return {
        'items': items,
        'derived_statistics': _RECOMPUTE if (detail.get('derived_statistics') or {}).get('status') == _RECOMPUTE
        and not split else 'unchanged',
        'baseline': dict(detail.get('plan_baseline') or {}),
    }


# ── The rebase ───────────────────────────────────────────────────────────────

@dataclass
class ChildRebase:
    kind: str                       # 'photo' or 'measurement'
    unit_keys: tuple[str, ...]      # the unit keys whose reviews it decides
    cloud_id: str | None = None     # the cloud row it is rebased onto (None: one-sided local)
    local_id: int | None = None
    baseline: dict | None = None    # the shown cloud row's baseline element
    row_version: int | None = None
    link: bool = False              # install the local row's link to ``cloud_id``
    sync_key: str | None = None
    local_columns: dict = field(default_factory=dict)   # cloud-side values written locally
    pending: bool = False           # local-side: the row stays pending for the sync
    download: bool = False          # a cloud-only row chosen for this device
    #: A downloaded row: the local columns the commit inserts (the bytes of a
    #: photo follow with the next sync, which finds its file missing).
    insert: dict | None = None
    #: A downloaded measurement whose photo is downloaded in the same Apply.
    parent_cloud_id: str | None = None
    #: Keys checked for reviews and operations but not decided (a parent
    #: photo linked only for its measurement).
    guard_keys: tuple[str, ...] = ()
    #: A linked local row whose cloud row the comparison did not show (gone
    #: from the cloud observation): the decision for it ends that link.
    unlink_cloud_id: str | None = None
    #: A cloud-only row kept in the cloud: still on no local row at Apply.
    absent_cloud_id: str | None = None
    #: A cloud measurement the user deleted here: ``True`` deletes the shown
    #: row in the cloud (its queued deletion stays), ``False`` cancels the
    #: deletion (the row is kept or downloaded).
    deletion: bool | None = None
    #: A photo the cloud moved to this observation: the observation this
    #: device's copy (``local_id``) is moved from (``_moved_photo``).
    move_from: int | None = None
    #: Its measurements in the cloud, to link its unlinked local ones by key:
    #: (sync key, cloud id, baseline when the values agree, version).
    measurement_links: tuple = ()


@dataclass
class Rebase:
    observation_id: int
    cloud_id: str
    install_link: bool
    sync_key: str | None
    edit_seq: int
    link_generation: int
    baseline_revision: int
    shown_review_ids: dict[str, int]
    end_reviews: set[str]           # stored review units this Apply ends
    covered_reviews: set[str]       # stored review units covering a decided unit (must be as shown)
    baseline_text: str
    cloud_fields: set[str]          # observation fields written locally from the shown cloud row
    cloud_observation: dict
    apply_cloud_fields: object      # ``(cursor) -> None``: writes ``cloud_fields`` locally
    local_units: set[str]           # B2 intent units recorded (local side)
    restate_units: set[str]         # B2 intent units recorded as restatements
    restate_context: dict           # unit -> the intent context of its restatement
    cloud_units: set[str]           # B2 intent units retired (cloud side)
    children: list[ChildRebase]
    statistics: bool                # recompute the spore statistics locally
    converge: bool = False
    shown_marker: object = None     # the create marker's state as the comparison read it
    shown_child_state: dict = field(default_factory=dict)  # local child rows as read
    guess_decided: bool = False
    #: Photos chosen from this device whose acknowledged media signature the
    #: commit forgets, so the ordinary push looks at them even when their
    #: local row did not change since the last sync (§10.5 (c)).
    forget_photo_signatures: tuple[int, ...] = ()
    #: Settings written in the commit: the user's explicit precision
    #: confirmation, recorded with the choice that carries it.
    write_settings: dict = field(default_factory=dict)
    #: Queued photo removals cancelled in the commit (a cloud photo the user
    #: keeps or downloads).
    cancel_removals: tuple[str, ...] = ()
    #: "Keep only on this device" recorded for local rows: (kind, local id,
    #: accepted-asymmetry entry), and ended for rows chosen for upload.
    kept_local: tuple[tuple[str, int, dict], ...] = ()
    withdraw_kept: tuple[tuple[str, int], ...] = ()


def _snapshot_key_unit(key: str) -> str | None:
    if key == 'explicit_guess':
        return GUESS_CHOICE
    return _item_unit(key)


def _field_choices(items: list[dict]) -> dict[str, str]:
    choices: dict[str, str] = {}
    for item in items:
        if item.get('kind') != 'field' or item.get('choice') not in (CHOICE_LOCAL, CHOICE_CLOUD):
            continue
        unit = _item_unit(str(item.get('field') or ''))
        if unit is None:
            raise CloudSyncError(f"Conflict plan decides an unknown field {item.get('field')!r}")
        if choices.get(unit, item['choice']) != item['choice']:
            raise CloudSyncError(
                f'The fields of one group must be resolved from the same side ({unit}). '
                f'Refresh the comparison before applying.'
            )
        choices[unit] = str(item['choice'])
    return choices


def _observation_baseline_text(previous_text: str, cloud_obs: dict, decided: set[str],
                               asymmetry_additions: dict | None, *, full: bool,
                               withdrawn: dict | None = None) -> str:
    """The observation baseline after the rebase: the shown cloud row for the
    decided units, the previous baseline for every other unit (unrecorded
    where it had none), and the accepted asymmetry kept in the cloud (with
    this plan's choices added; this device's side is each local row's own
    record, §10.5 (a)). Child rows keep their own per-row baselines
    (R2a): this observation baseline never carries them."""
    previous = _parse_cloud_observation_snapshot(previous_text)
    rebased = _cloud_observation_snapshot(cloud_obs, None, None, include_images=False, include_measurements=False)
    section = json.loads(rebased).get('observation') or {}
    previous_section = previous.get('observation') if isinstance(previous.get('observation'), dict) else {}
    keep = {key for key in set(section) | set(previous_section)
            if key != 'row_version' and _snapshot_key_unit(key) not in decided}
    if not full or any(section.get(key) != previous_section.get(key) for key in keep if key in section):
        # The shown version acknowledges the whole row only when every
        # differing unit was decided and no undecided unit moved in the
        # cloud; otherwise the previous version stays, so the pull still
        # reads the row again for a cloud change of an undecided unit.
        keep.add('row_version')
    if GUESS_CHOICE not in decided and BUNDLE_IDENTITY not in decided:
        keep.add('species_guess')
    text = _with_previous_observation_fields(rebased, previous, keep) if keep else rebased
    document = json.loads(text)
    asymmetry = _cloud_keep_entries(previous.get('accepted_asymmetry')) or {}
    if withdrawn:
        # A row chosen now for the other side (upload, download) is no
        # longer kept on one side: its earlier keep-only entry goes.
        asymmetry = {key: [entry for entry in (asymmetry.get(key) or []) if not (
            isinstance(entry, dict) and (_safe_int(entry.get('local_id')) in (withdrawn.get(key) or ())
                                         or str(entry.get('cloud_id') or '') in (withdrawn.get(key) or ())))]
            for key in asymmetry}
    if asymmetry_additions:
        merged = {key: list(asymmetry.get(key) or []) for key in ('cloud_only_images', 'cloud_only_measurements')}
        for key, entries in asymmetry_additions.items():
            merged.setdefault(key, []).extend(entries or [])
        asymmetry = merged
    if any(asymmetry.get(key) for key in asymmetry or {}):
        document['accepted_asymmetry'] = _normalize_accepted_asymmetry_for_snapshot(asymmetry)
    else:
        document.pop('accepted_asymmetry', None)
    return json.dumps(document, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def _locally_changed_units(local: dict, cloud_obs: dict, previous_text: str) -> set[str] | None:
    """The units this device changed since its baseline (``None`` without
    one: unknown, every difference is then the user's)."""
    from utils.cloud_sync_impl.baseline import _baseline_observation_compare_payload
    from utils.cloud_sync_impl.push_payloads import _analyze_observation_field_changes

    previous = _parse_cloud_observation_snapshot(previous_text).get('observation')
    if not isinstance(previous, dict) or not previous:
        return None
    changes = _analyze_observation_field_changes(local, cloud_obs, _baseline_observation_compare_payload(previous))
    return {_item_unit(name) for key in ('local_only_fields', 'conflict_fields', 'shared_same_fields')
            for name in changes.get(key) or ()} - {None}


def _photo_local_columns(img: dict, cloud_row: dict) -> dict:
    """The local photo columns a cloud-side choice writes: the content
    fields that differ (presentation, ``sort_order``, stays this desktop's)."""
    from utils.cloud_sync_impl.reconcile_child import _photo_apply, photo_baseline_of

    decision = classify_photo(img, cloud_row, photo_baseline_of(cloud_row))
    fields = [name for name in decision.fields if name != 'sort_order']
    if not fields:
        return {}
    columns, values = _photo_apply(_safe_int(img.get('id')), cloud_row, fields)
    return dict(zip(columns, values))


def _measurement_local_columns(cloud_row: dict, local_image_id: int) -> dict:
    values = {name: cloud_row.get(name) for name in _MEASUREMENT_VALUE_COLUMNS}
    values['measurement_type'] = _normalize_measurement_type_value(cloud_row.get('measurement_type'))
    values['image_id'] = int(local_image_id)
    return values


def _local_image_for_cloud_photo(cloud_photo_id: str, local_images: list[dict]) -> dict | None:
    for row in local_images:
        if str(row.get('cloud_id') or '').strip() == str(cloud_photo_id):
            return row
    return None


def build_rebase(local_id: int, plan: dict, *, converge: bool = False) -> Rebase:
    """The rebase a plan asks for, checked against the local rows as they are
    now (the committer checks again, in its transaction)."""
    plan = dict(plan or {})
    if plan.get('allow_media_deletion'):
        raise CloudSyncError('Conflict plans cannot authorize media deletion')
    items = [dict(item) for item in plan.get('items') or [] if isinstance(item, dict)]
    _validate_plan_field_items(items)
    shown = (plan.get('baseline') or {}).get('shown') if isinstance(plan.get('baseline'), dict) else None
    if not isinstance(shown, dict) or not shown.get('cloud_observation'):
        raise CloudSyncError('The conflict plan does not carry the comparison it decides on; reopen the conflict')
    if int(shown.get('observation_id') or 0) != int(local_id):
        raise CloudSyncError('The conflict plan belongs to another observation; reopen the conflict')
    local = ObservationDB.get_observation(int(local_id))
    if not local:
        raise CloudSyncError(f'Local observation {local_id} not found')
    cloud_obs = dict(shown['cloud_observation'])
    if cloud_obs.get('row_version') is None or cloud_obs.get('id') is None:
        raise CloudSyncError(f'Observation {local_id}: the cloud row was not read with its row_version; '
                             f'reopen the conflict')
    cloud_id = str(cloud_obs['id']).strip()
    linked = str(local.get('cloud_id') or '').strip()
    install_link = not linked
    if linked and linked != cloud_id:
        raise CloudSyncError(f'Observation {local_id} is now linked to cloud {linked}, not {cloud_id}; '
                             f'reopen the conflict')
    sync_key = str(local.get('sync_key') or '').strip() or None
    if install_link and (not sync_key or str(cloud_obs.get('sync_key') or '').strip() != sync_key):
        raise CloudSyncError(f'Observation {local_id} is not linked to Sporely Cloud and the cloud row '
                             f'is not its keyed copy; reopen the conflict')
    photos = {str(k): dict(v) for k, v in (shown.get('cloud_photos') or {}).items()}
    measurements = {str(k): dict(v) for k, v in (shown.get('cloud_measurements') or {}).items()}
    local_images = [dict(row) for row in ImageDB.get_images_for_observation(int(local_id))]
    local_measurements = [dict(row) for row in MeasurementDB.get_measurements_for_observation(int(local_id))]
    converge = bool(converge)
    for item in items:
        # A linked row offered as this device's only (its cloud row moved to
        # another observation) is never uploaded again: its ``sync_key`` is
        # the moved row's and stays immutable, so it is kept only on this
        # device (owner decision 2026-12-22, §11.7 item 10).
        if item.get('kind') in {'image', 'measurement'} and item.get('choice') == 'upload' and _linked_cloud_id(
                'photo' if item['kind'] == 'image' else 'measurement', _safe_int(item.get('local_id')),
                local_images, local_measurements):
            item['choice'] = 'keep_local'
    if any(item.get('kind') in {'image', 'image_metadata', 'measurement'} for item in items):
        _validate_plan_identity_state(
            local_images=local_images, remote_images=list(photos.values()),
            local_measurements=local_measurements, remote_measurements=list(measurements.values()),
            items=items,
        )

    choices = _field_choices(items)
    if converge:
        # Identical copies (``_copies_identical``): every unit is the cloud's.
        choices = {unit: CHOICE_CLOUD for unit in {_snapshot_key_unit(key) for key in cloud_obs} if unit}
    measurement_keys = {key for key in (shown.get('child_keys') or ()) if key.startswith('measurement:')}
    stats_requested = (plan.get('derived_statistics') == _RECOMPUTE and shown.get('statistics') == _RECOMPUTE
                       and measurement_keys <= {_spec_key(item) for item in items})
    # Recomputed in the Apply's own transaction, after the measurements it
    # downloads are inserted (R2a part 2: no recompute waits for a sync).
    stats_decided = stats_requested
    offered_units = set(shown.get('field_units') or ())
    groups: dict[str, set[str]] = {}
    for unit in offered_units:
        for name in _b2_review_units({unit}):
            groups.setdefault(name, set()).add(unit)
    for name, members in groups.items():
        if len(members) > 1 and 0 < len(members & set(choices)) < len(members):
            raise CloudSyncError(
                f'Observation {local_id}: {", ".join(sorted(members))} are decided together; '
                f'choose all of them, then apply.')
    for dependent, dependency in _DEPENDENT_PAIRS:
        if {dependent, dependency} <= offered_units and (dependent in choices) != (dependency in choices):
            raise CloudSyncError(
                f'Observation {local_id}: {dependency} and {dependent} are decided together; '
                f'choose both, then apply.')
    previous_text = _load_cloud_observation_snapshot(cloud_id)
    restate: set[str] = set()
    locally_changed = _locally_changed_units(local, cloud_obs, previous_text)
    for dependent, dependency in _DEPENDENT_PAIRS:
        if choices.get(dependency) != CHOICE_LOCAL or not dependency_replaces_dependent(dependency, local, cloud_obs):
            continue
        if choices.get(dependent) == CHOICE_CLOUD:
            # The cloud's assessment (country) beside this device's new taxon
            # (point): the ordinary save carries it as a restatement.
            restate.add(dependent)
        elif choices.get(dependent) == CHOICE_LOCAL and locally_changed is not None \
                and dependent not in locally_changed:
            # This device's side of a dependent it never changed is the old
            # taxon's (point's): the replacement clears it, as the dialog row
            # shows (D0 §4.4, §5.1). Taken as the cloud's, never restated: the
            # save then carries the server's clear.
            choices[dependent] = CHOICE_CLOUD
    decided = set(choices) | ({STATISTICS_UNIT} if stats_decided else set())
    cloud_side = {unit for unit, choice in choices.items() if choice == CHOICE_CLOUD}
    local_side = {unit for unit, choice in choices.items() if choice == CHOICE_LOCAL}
    cloud_fields: set[str] = set()
    if not converge:
        for unit in cloud_side - {GUESS_CHOICE}:
            cloud_fields |= set(unit_fields(unit))
        if BUNDLE_POINT in cloud_side:
            cloud_fields |= {'gps_latitude', 'gps_longitude'}
        if BUNDLE_GEOGRAPHY in cloud_side:
            cloud_fields |= {'country_code', 'region_id'}
        cloud_fields.discard('species_guess')
        if choices.get(GUESS_CHOICE) == CHOICE_CLOUD:
            cloud_fields.add('species_guess')
    elif str(local.get('region_id') or '').strip() != str(cloud_obs.get('region_id') or '').strip():
        cloud_fields.add('region_id')        # the server-derived region of the same country

    children: list[ChildRebase] = []
    keep_items = [item for item in items if item.get('choice') in {'keep_local', 'keep_cloud'}]
    # Photo removals this device still has queued for a cloud photo the user
    # now keeps or downloads: cancelled in the commit.
    cancel_removals: list[str] = []
    withdrawn: dict[str, set] = {}
    # Photos first: a measurement's parent may be a photo this Apply links.
    for item in sorted(items, key=lambda entry: entry.get('kind') == 'measurement'):
        kind, choice, side = item.get('kind'), item.get('choice'), item.get('side')
        item_local = _safe_int(item.get('local_id')) or None
        item_cloud = str(item.get('cloud_id') or '').strip() or None
        if kind == 'measurement' and side == 'matched':
            _link_parent_photo(measurements.get(str(item_cloud or '')), photos, local_images, children)
        if kind == 'image_metadata':
            children.append(_decided_child('photo', item_local, item_cloud, choice, photos, local_images))
        elif kind == 'measurement' and side == 'matched':
            children.append(_decided_measurement(item_local, item_cloud, choice, measurements,
                                                 local_measurements, local_images, children))
        elif kind in {'image', 'measurement'}:
            child_kind = 'photo' if kind == 'image' else 'measurement'
            if choice in {'upload', 'keep_local'} and item_local:
                # A linked row offered as this device's only (its cloud row is
                # gone from the cloud observation) is reviewed under its cloud
                # key: the decision covers that review and ends the stale link
                # (R2a part 2 round 1 item 10); it is kept (above).
                stale = _linked_cloud_id(child_kind, item_local, local_images, local_measurements)
                children.append(ChildRebase(child_kind, (f'{child_kind}:local:{item_local}',)
                                            + ((f'{child_kind}:{stale}',) if stale else ()),
                                            local_id=item_local, pending=choice == 'upload',
                                            unlink_cloud_id=stale))
                if choice == 'upload':
                    withdrawn.setdefault(f'local_only_{kind}s', set()).add(item_local)
            elif choice == 'download' and item_cloud:
                children.append(_downloaded_child(child_kind, item_cloud, photos, measurements,
                                                  local_images, local_measurements, children))
                if child_kind == 'photo' and item_cloud in photos:
                    cancel_removals.append(item_cloud)      # (only a photo this comparison showed)
                withdrawn.setdefault(f'cloud_only_{kind}s', set()).add(item_cloud)
            elif choice == 'move_here' and child_kind == 'photo' and item_cloud in photos:
                children.append(_moved_photo(int(local_id), photos[item_cloud], measurements))
            elif choice == 'delete_cloud' and child_kind == 'measurement' and item_cloud in measurements:
                row = measurements[item_cloud]
                children.append(ChildRebase('measurement', (state.measurement_unit(item_cloud),), item_cloud, None,
                                            measurement_snapshot_element(row), _version(row), pending=True,
                                            sync_key=row.get('sync_key'), parent_cloud_id=str(row.get('image_id')),
                                            deletion=True))
            elif choice == 'keep_cloud' and item_cloud:
                children.append(ChildRebase(child_kind, (f'{child_kind}:{item_cloud}',), cloud_id=None,
                                            absent_cloud_id=item_cloud))
                if child_kind == 'photo' and item_cloud in photos:
                    cancel_removals.append(item_cloud)      # (only a photo this comparison showed)
            else:
                raise CloudSyncError(f'Conflict plan item {item.get("key") or kind} has no row to decide')
    if converge:
        for cloud_photo_id, row in photos.items():
            img = _local_image_for_cloud_photo(cloud_photo_id, local_images)
            if img is not None:
                children.append(ChildRebase('photo', (state.photo_unit(cloud_photo_id),), cloud_photo_id,
                                            _safe_int(img.get('id')), image_snapshot_element(row),
                                            _version(row)))
        for cloud_meas_id, row in measurements.items():
            match = next((m for m in local_measurements if str(m.get('cloud_id') or '').strip() == cloud_meas_id),
                         None)
            if match is not None:
                children.append(ChildRebase('measurement', (state.measurement_unit(cloud_meas_id),), cloud_meas_id,
                                            _safe_int(match.get('id')), measurement_snapshot_element(row),
                                            _version(row)))

    for child in children:
        if child.kind == 'measurement' and child.deletion is None and child.local_id is None:
            # Kept or downloaded: a queued deletion of it (perhaps by its key) ends.
            child.deletion = False
            child.sync_key = (measurements.get(str(child.cloud_id or child.absent_cloud_id)) or {}).get('sync_key')

    asymmetry = _build_accepted_asymmetry_from_plan(
        keep_items, local_images=local_images, remote_images=list(photos.values()),
        local_measurements=local_measurements, remote_measurements=list(measurements.values()),
    ) if keep_items else None

    # Which reviews this Apply decides.
    decided_child_keys = {key for child in children for key in child.unit_keys}
    shown_ids = {str(unit): int(review_id) for unit, review_id in (shown.get('review_ids') or {}).items()}
    decided_review_names = _b2_review_units(decided - {GUESS_CHOICE}) | (
        {'species_guess'} if GUESS_CHOICE in decided or BUNDLE_IDENTITY in decided else set())
    if BUNDLE_IDENTITY in decided:
        decided_review_names.add(BUNDLE_IDENTITY)
    offered_units = set(shown.get('field_units') or ())
    offered_children = set(shown.get('child_keys') or ())
    decided_spec_keys = {_spec_key(item) for item in items}
    all_children = offered_children <= decided_spec_keys
    every_row = converge or (offered_units <= decided | ({STATISTICS_UNIT} if stats_requested else set())
                             and all_children and (not shown.get('statistics') or stats_requested))
    if not every_row and state.WHOLE_ROW_REVIEW in {state._review_unit_name(u) for u in shown_ids}:
        # A whole-row review (an adoption, a row without a baseline) is
        # decided whole: a partial plan would rebase units the review keeps
        # locked (their cloud values could not be taken locally).
        raise CloudSyncError(f'Observation {local_id}: every difference shown is decided together; '
                             f'choose all of them, then apply.')
    if install_link and not every_row:
        raise CloudSyncError(f'Observation {local_id}: linking to its cloud copy needs every difference decided.')
    # This device's side of a keep choice is the local row's own record
    # (§10.5 (a)); the observation baseline holds the cloud side only.
    kept_local: list[tuple[str, int, dict]] = []
    for key, child_kind in (('local_only_images', 'photo'), ('local_only_measurements', 'measurement')):
        kept_local.extend((child_kind, _safe_int(entry.get('local_id')), entry)
                          for entry in (asymmetry or {}).pop(key, None) or []
                          if isinstance(entry, dict) and _safe_int(entry.get('local_id')))
    withdraw_kept = [(child_kind, int(row_id))
                     for key, child_kind in (('local_only_images', 'photo'), ('local_only_measurements', 'measurement'))
                     for row_id in withdrawn.pop(key, set())]
    baseline_text = _observation_baseline_text(previous_text, cloud_obs, decided, asymmetry,
                                               full=every_row, withdrawn=withdrawn)

    end: set[str] = set()
    covered: set[str] = set()
    for stored in shown_ids:
        name = state._review_unit_name(stored)
        if state.is_child_unit(stored):
            if stored in decided_child_keys:
                end.add(stored)
                covered.add(stored)
        elif name in {'images', 'measurements'}:
            if decided_child_keys:
                covered.add(stored)
            if all_children or converge:
                end.add(stored)
        elif name == state.WHOLE_ROW_REVIEW:
            covered.add(stored)
            if every_row:
                end.add(stored)
        elif name in decided_review_names or (stats_decided and name == STATISTICS_UNIT):
            covered.add(stored)
            covering = {unit for unit in offered_units if name in _b2_review_units({unit})}
            if covering <= decided:
                end.add(stored)
        elif every_row:
            end.add(stored)         # shown, nothing left to decide in it
    return Rebase(
        observation_id=int(local_id), cloud_id=cloud_id, install_link=install_link, sync_key=sync_key,
        edit_seq=int(shown.get('edit_seq') or 0), link_generation=int(shown.get('link_generation') or 0),
        baseline_revision=int(shown.get('baseline_revision') or 0), shown_review_ids=shown_ids,
        end_reviews=end, covered_reviews=covered | end, baseline_text=baseline_text,
        cloud_fields=cloud_fields, cloud_observation=cloud_obs,
        apply_cloud_fields=lambda cursor: _FACADE_HOOKS['apply_remote_fields'](
            int(local_id), cloud_obs, fields=set(cloud_fields), cursor=cursor),
        local_units=_b2_units(local_side - {GUESS_CHOICE}),
        restate_units=_b2_units(restate),
        restate_context={unit: {'restate': True, 'dependency': _restated_dependency_value(unit, local)}
                         for unit in _b2_units(restate)},  # (the dependency's intent revision: the commit)
        cloud_units=_b2_units(cloud_side - {GUESS_CHOICE}),
        children=children, statistics=stats_decided, converge=converge,
        shown_marker=shown.get('create_marker'),
        shown_child_state=dict(shown.get('child_state') or {}),
        guess_decided=GUESS_CHOICE in choices,
        forget_photo_signatures=tuple(sorted({int(child.local_id) for child in children
                                              if child.pending and child.kind == 'photo' and child.local_id
                                              and not child.move_from})),
        write_settings=_precision_confirmation(int(local_id), plan),
        cancel_removals=tuple(cancel_removals),
        kept_local=tuple(kept_local),
        withdraw_kept=tuple(withdraw_kept),
    )


def _linked_cloud_id(kind: str, local_id: int, local_images: list[dict], local_measurements: list[dict]) -> str | None:
    rows = local_images if kind == 'photo' else local_measurements
    row = next((r for r in rows if _safe_int(r.get('id')) == int(local_id)), None)
    return str((row or {}).get('cloud_id') or '').strip() or None


def _precision_confirmation(local_id: int, plan: dict) -> dict:
    """The dialog's explicit confirmation of this device's location
    precision (after the publish notice), as the setting the precision guard
    reads: committed with the Apply, so a stop after it cannot lose it."""
    from utils.cloud_sync_impl.location_precision import _confirmed_location_precision_key

    value = str(plan.get('precision_confirmed') or '').strip()
    if not value:
        return {}
    return {_confirmed_location_precision_key(local_id): ObservationDB._normalize_location_precision(value)}


def _version(row: dict) -> int | None:
    value = (row or {}).get('row_version')
    return int(value) if isinstance(value, int) and not isinstance(value, bool) else None


def _spec_key(item: dict) -> str:
    return coverage_key(item)


def _moved_photo(observation_id: int, row: dict, measurements: dict) -> ChildRebase:
    """This device's copy of a photo the cloud moved to ``observation_id``,
    moved there and linked to it. Its acknowledged baseline moves along; a
    copy without one (it was kept only here) gets the shown row only when
    their values agree, so an edit of either side is never overwritten: the
    next sync shows that photo for review. The same for its measurements."""
    from utils.cloud_sync_impl.measurement_decision import MEASUREMENT_NONE, classify_measurement
    from utils.cloud_sync_impl.photo_decision import NONE

    held = photo_held_in_another_observation(observation_id, row)
    if held is None:
        raise CloudSyncError(f'Cloud photo {row.get("id")}: this device\'s copy is not in another observation any '
                             f'more; reopen the conflict')
    decision = classify_photo(dict(ImageDB.get_image(held['id']) or {}), row, None)
    agrees = decision.action == NONE
    cloud_id = str(row['id'])
    by_key = {str(m.get('sync_key') or '').strip(): m for m in MeasurementDB.get_measurements_for_image(held['id'])
              if not str(m.get('cloud_id') or '').strip()}
    links = []
    for remote in measurements.values():
        key = str(remote.get('sync_key') or '').strip()
        if str(remote.get('image_id')) == cloud_id and key and key in by_key:
            same = classify_measurement(by_key[key], remote, None, cloud_image_id=cloud_id).action == MEASUREMENT_NONE
            links.append((key, str(remote['id']), measurement_snapshot_element(remote) if same else None,
                          _version(remote)))
    return ChildRebase('photo', (state.photo_unit(cloud_id),), cloud_id, held['id'],
                       image_snapshot_element(row) if agrees else None, _version(row) if agrees else None,
                       sync_key=str(row.get('sync_key') or '').strip() or None, pending=True,
                       guard_keys=(f'photo:local:{held["id"]}',), move_from=held['observation_id'],
                       measurement_links=tuple(links))


def _decided_child(kind: str, local_id: int | None, cloud_id: str | None, choice: str, photos: dict,
                   local_images: list[dict]) -> ChildRebase:
    row = photos.get(str(cloud_id or ''))
    img = next((r for r in local_images if _safe_int(r.get('id')) == local_id), None)
    if row is None or img is None or choice not in (CHOICE_LOCAL, CHOICE_CLOUD):
        raise CloudSyncError(f'Photo {local_id or cloud_id}: not in the comparison; reopen the conflict')
    linked = str(img.get('cloud_id') or '').strip()
    link = not linked
    if linked and linked != str(cloud_id):
        raise CloudSyncError(f'Photo {local_id} is linked to another cloud photo; reopen the conflict')
    key = str(img.get('sync_key') or '').strip() or None
    if link and (not key or str(row.get('sync_key') or '').strip() != key):
        raise CloudSyncError(f'Photo {local_id} is not linked to cloud photo {cloud_id}; reopen the conflict')
    units = (state.photo_unit(cloud_id),) + ((f'photo:local:{local_id}',) if link else ())
    return ChildRebase(
        'photo', units, str(cloud_id), local_id, image_snapshot_element(row), _version(row), link=link,
        sync_key=key, local_columns=_photo_local_columns(img, row) if choice == CHOICE_CLOUD else {},
        pending=choice == CHOICE_LOCAL,
    )


def _link_parent_photo(cloud_row: dict | None, photos: dict, local_images: list[dict],
                       children: list[ChildRebase]) -> None:
    """A measurement decided under a photo whose local row is not linked yet
    but carries the cloud photo's own key: the photo is linked in the same
    commit (identity by ``sync_key``; nothing of the photo is decided)."""
    parent_id = str((cloud_row or {}).get('image_id') or '').strip()
    if not parent_id or _local_image_for_cloud_photo(parent_id, local_images) is not None \
            or any(child.kind == 'photo' and child.link and child.cloud_id == parent_id for child in children):
        return
    key = str((photos.get(parent_id) or {}).get('sync_key') or '').strip()
    match = [row for row in local_images if key and not str(row.get('cloud_id') or '').strip()
             and str(row.get('sync_key') or '').strip() == key]
    if len(match) == 1:
        local_id = _safe_int(match[0].get('id'))
        children.append(ChildRebase('photo', (), parent_id, local_id, link=True, sync_key=key,
                                    guard_keys=(f'photo:local:{local_id}', state.photo_unit(parent_id))))


def _decided_measurement(local_id: int | None, cloud_id: str | None, choice: str, measurements: dict,
                         local_measurements: list[dict], local_images: list[dict],
                         children: list[ChildRebase]) -> ChildRebase:
    row = measurements.get(str(cloud_id or ''))
    meas = next((m for m in local_measurements if _safe_int(m.get('id')) == local_id), None)
    if row is None or meas is None or choice not in (CHOICE_LOCAL, CHOICE_CLOUD):
        raise CloudSyncError(f'Measurement {local_id or cloud_id}: not in the comparison; reopen the conflict')
    linked = str(meas.get('cloud_id') or '').strip()
    link = not linked
    if linked and linked != str(cloud_id):
        raise CloudSyncError(f'Measurement {local_id} is linked to another cloud row; reopen the conflict')
    key = str(meas.get('sync_key') or '').strip() or None
    if link and (not key or str(row.get('sync_key') or '').strip() != key):
        raise CloudSyncError(f'Measurement {local_id} is not linked to cloud row {cloud_id}; reopen the conflict')
    columns: dict = {}
    if choice == CHOICE_CLOUD:
        parent_id = str(row.get('image_id') or '')
        parent = _local_image_for_cloud_photo(parent_id, local_images) or next(
            ({'id': child.local_id} for child in children if child.kind == 'photo' and child.link
             and child.cloud_id == parent_id), None)
        if parent is None:
            raise CloudSyncError(f'Measurement {local_id}: its cloud photo is not on this device; '
                                 f'download the photo first')
        columns = _measurement_local_columns(row, _safe_int(parent.get('id')))
    units = (state.measurement_unit(cloud_id),) + ((f'measurement:local:{local_id}',) if link else ())
    return ChildRebase(
        'measurement', units, str(cloud_id), local_id, measurement_snapshot_element(row), _version(row),
        link=link, sync_key=key, local_columns=columns, pending=choice == CHOICE_LOCAL,
    )


def _downloaded_child(kind: str, cloud_id: str, photos: dict, measurements: dict, local_images: list[dict],
                      local_measurements: list[dict], children: list[ChildRebase]) -> ChildRebase:
    """A cloud-only row chosen for this device: inserted locally by the
    Apply's commit, with its own baseline at the version shown (the bytes of
    a photo are downloaded by the next sync, which finds its file missing)."""
    from utils.cloud_sync_impl.pull_identity import remote_sync_key
    from utils.cloud_sync_impl.reconcile_child import PHOTO_CONTENT_FIELDS, _photo_apply

    unit = (state.photo_unit(cloud_id) if kind == 'photo' else state.measurement_unit(cloud_id),)
    if kind == 'photo':
        row = photos.get(str(cloud_id))
        if row is None or row.get('deleted_at') is not None:
            raise CloudSyncError(f'Cloud photo {cloud_id}: not in the comparison; reopen the conflict')
        if _local_image_for_cloud_photo(cloud_id, local_images) is not None:
            raise CloudSyncError(f'Cloud photo {cloud_id} is already on this device; reopen the conflict')
        columns, values = _photo_apply(0, row, PHOTO_CONTENT_FIELDS)
        insert = dict(zip(columns, values))
        insert.update({'image_type': str(row.get('image_type') or 'field'), 'filepath': '',
                       'sync_key': remote_sync_key(row)})
        if 'ingest_method' in row:
            insert['ingest_method'] = row.get('ingest_method')
        return ChildRebase('photo', unit, str(cloud_id), None, image_snapshot_element(row), _version(row),
                           download=True, insert=insert)
    row = measurements.get(str(cloud_id))
    if row is None:
        raise CloudSyncError(f'Cloud measurement {cloud_id}: not in the comparison; reopen the conflict')
    if any(str(m.get('cloud_id') or '').strip() == str(cloud_id) for m in local_measurements):
        raise CloudSyncError(f'Cloud measurement {cloud_id} is already on this device; reopen the conflict')
    parent_cloud = str(row.get('image_id') or '').strip()
    parent = _local_image_for_cloud_photo(parent_cloud, local_images) or next(
        ({'id': child.local_id} for child in children if child.kind == 'photo' and child.link
         and child.local_id and child.cloud_id == parent_cloud), None)    # linked by this Apply
    in_this_apply = parent is None and any(
        child.kind == 'photo' and child.download and child.cloud_id == parent_cloud for child in children)
    if parent is None and not in_this_apply:
        raise CloudSyncError(f'Cloud measurement {cloud_id}: its photo is not on this device; '
                             f'download the photo too')
    insert = _measurement_local_columns(row, _safe_int(parent.get('id')) if parent else 0)
    insert['gallery_rotation'] = _safe_int(row.get('gallery_rotation'))
    insert['sync_key'] = remote_sync_key(row)
    return ChildRebase('measurement', unit, str(cloud_id), None, measurement_snapshot_element(row), _version(row),
                       download=True, insert=insert, parent_cloud_id=parent_cloud if in_this_apply else None)


@exclusive_sync_entry(waits=True)
def apply_resolution(local_id: int, plan: dict, *, converge: bool = False) -> dict:
    """Apply a plan as a local rebase (module docstring): no network. Raises
    ``CloudSyncError`` when anything it decides on changed since the
    comparison (nothing is then written). ``converge``: the gate's
    acknowledgement of identical copies (``finalize_sync_candidates``, after
    its own equality check); never a plan's."""
    from utils.cloud_sync_impl.sync_commit import commit_resolution

    rebase = build_rebase(int(local_id), plan, converge=converge)
    # A moved photo's cloud-storage choice is kept per observation: copied
    # before the commit (a stop in between never makes an unchecked photo look
    # undecided there), cleared at the source after it.
    moved = [child for child in rebase.children if child.move_from]
    for child in moved:
        carry_cloud_image_storage_intent(child.move_from, rebase.observation_id, [child.local_id], keep_source=True)
    result = commit_resolution(rebase)
    if result.committed:
        for child in moved:
            carry_cloud_image_storage_intent(child.move_from, rebase.observation_id, [child.local_id])
    if not result.committed:
        raise CloudSyncError(
            f'Observation {int(local_id)} changed since the comparison was read ({result.reason}); '
            f'nothing was applied. Reopen the conflict.'
        )
    return {
        'local_id': int(local_id), 'cloud_id': rebase.cloud_id, 'applied': True,
        'reviews_ended': sorted(rebase.end_reviews),
        'pending': bool(rebase.local_units or rebase.restate_units
                        or any(child.pending for child in rebase.children)),
        'downloads': any(child.download for child in rebase.children),
    }


def _restated_dependency_value(unit: str, local: dict) -> dict:
    """The dependency value a restatement was chosen beside (the point for
    the country, the identity for the assessment): a later edit of it ends
    the restatement (``observation_save_push._restated_units``)."""
    dependency = dict((dependent, dep) for dependent, dep in _DEPENDENT_PAIRS).get(unit)
    return state._unit_value(local, dependency) if dependency else {}
