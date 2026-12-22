"""Read-only conflict detail for the review dialog: ``get_conflict_detail``,
the observation display name, the compared fields and their labels, and the
image-change summary helpers it alone uses.

``get_conflict_detail`` performs no cloud or local write.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S7 of the cloud-sync extraction.
"""

from __future__ import annotations


from database import observation_sync_state

from database.models import (
    ImageDB,
    MeasurementDB,
    ObservationDB,
)

import utils.cloud_sync_impl.reconciliation.compare as compare
from utils.cloud_sync_impl.baseline import (
    _load_cloud_observation_snapshot,
    accepted_asymmetry_with_kept,
    _parse_cloud_observation_snapshot,
)
from utils.cloud_sync_impl.common import (
    _normalize_cloud_media_key,
    _safe_int,
)
from utils.cloud_sync_impl.conflict_plan import (
    _conflict_plan_local_observation_fingerprint,
    build_conflict_plan_baseline,
)
from utils.cloud_sync_impl.errors import CloudSyncError
from utils.cloud_sync_impl.image_payloads import (
    _apply_pushed_sample_fields,
    _deleted_remote_image_identity_keys,
    _remote_image_payload,
)
from utils.cloud_sync_impl.image_policy import should_pull_cloud_image_to_desktop
from utils.cloud_sync_impl.location_precision import _guard_local_location_precision
from utils.cloud_sync_impl.preflight import (
    _load_local_measurement_lookup,
    _local_image_snapshot_payload,
    _locally_tombstoned_snapshot_image_identity_keys,
    _no_baseline_image_differences,
)
from utils.cloud_sync_impl.pull_identity import photo_held_in_another_observation
from utils.cloud_sync_impl.push_payloads import (
    _analyze_observation_field_changes,
    _baseline_observation_compare_payload,
    _observation_compare_payload,
)
from utils.cloud_sync_impl.reconciliation.asymmetry import (
    _filter_accepted_one_sided_images,
    _filter_accepted_one_sided_measurements,
)
from utils.cloud_sync_impl.reconciliation.location_provenance import (
    LOCATION_CLOUD_ONLY_BUNDLE_FIELDS,
    LOCATION_COORDINATE_FIELDS,
    LOCATION_PROVENANCE_FIELDS,
)
from utils.cloud_sync_impl.identity_refusals import identity_refused_by_cloud_release
from utils.cloud_sync_impl.installed_taxonomy import _installed_release_resolves_tuple
from utils.cloud_sync_impl.reconciliation.identity import (
    _classify_identity_sync_change,
    _local_identity_is_claim,
    _remote_identity_changed_since,
    TAXON_IDENTITY_SYNC_FIELD,
)
from utils.cloud_sync_impl.reconciliation.images import (
    _image_compare_key,
    _image_identity_keys,
    _image_metadata_payload,
)
from utils.cloud_sync_impl.reconciliation.measurements import (
    _baseline_measurement_compare_payload,
    _local_measurement_snapshot_payload,
    _measurement_payloads_match,
    _measurement_push_diff_fields,
    _remote_measurement_snapshot_payload,
)
from utils.cloud_sync_impl.reconciliation.fields import (
    CLASSIFIED_OBSERVATION_FIELDS,
    CONFLICT_DIALOG_FIELDS,
    CONFLICT_FIELD_LABELS,
)
from utils.cloud_sync_impl.reconciliation.values import (
    _normalize_snapshot_value,
    _normalize_sync_key_value,
)
from utils.cloud_sync_impl.capabilities import read_child_inventory


# The per-field rows (``CONFLICT_DIALOG_FIELDS``) and their labels
# (``CONFLICT_FIELD_LABELS``) come from the field registry.


def _image_label(image_row: dict | None) -> str:
    row = dict(image_row or {})
    filename = str(row.get('original_filename') or '').strip()
    image_type = str(row.get('image_type') or '').strip()
    if filename and image_type:
        return f'{filename} ({image_type})'
    if filename:
        return filename
    cloud_id = str(row.get('id') or row.get('cloud_id') or '').strip()
    local_id = str(row.get('local_id') or '').strip()
    if cloud_id:
        return f'cloud image {cloud_id}'
    if local_id:
        return f'local image {local_id}'
    return 'image'


def _image_kind_noun(image_row: dict | None, *, plural: bool = False) -> str:
    """Human-readable name for what kind of image a row is.

    We group by (image_type, micro_category) so summaries can say
    "2 microscope photos" instead of listing filenames the user cannot
    map back to what they saw in the app.
    """
    row = dict(image_row or {})
    image_type = str(row.get('image_type') or '').strip().lower()
    micro_category = str(row.get('micro_category') or '').strip().lower()
    if image_type == 'microscope':
        if micro_category == 'spore':
            singular = 'spore photo'
        elif micro_category:
            singular = f'{micro_category} microscope photo'
        else:
            singular = 'microscope photo'
    elif image_type == 'field':
        singular = 'field photo'
    elif image_type:
        singular = f'{image_type} photo'
    else:
        singular = 'photo'
    return singular + ('s' if plural and not singular.endswith('s') else '')


def _pluralize_image_count(rows: list[dict]) -> str:
    """Turn a list of image rows into 'N x' where x collapses by kind.

    Examples: '2 microscope photos'; '1 field photo and 1 spore photo';
    '3 photos' when kinds are mixed and there are many.
    """
    if not rows:
        return ''
    buckets: dict[str, list[dict]] = {}
    order: list[str] = []
    for row in rows:
        key = _image_kind_noun(row, plural=False)
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append(row)
    parts: list[str] = []
    for key in order:
        count = len(buckets[key])
        noun = key if count == 1 else (key + 's' if not key.endswith('s') else key)
        parts.append(f'{count} {noun}')
    if len(parts) == 1:
        return parts[0]
    if len(parts) == 2:
        return f'{parts[0]} and {parts[1]}'
    return ', '.join(parts[:-1]) + f', and {parts[-1]}'


_IMAGE_METADATA_FIELD_GROUPS = (
    (
        'the AI crop',
        {
            'ai_crop_x1',
            'ai_crop_y1',
            'ai_crop_x2',
            'ai_crop_y2',
            'ai_crop_source_w',
            'ai_crop_source_h',
            'ai_crop_is_custom',
            'crop_mode',
        },
    ),
    (
        'the microscope calibration',
        {
            'calibration_uuid',
            'objective_name',
            'scale_microns_per_pixel',
            'resample_scale_factor',
        },
    ),
    (
        'the microscope settings',
        {
            'mount_medium',
            'stain',
            'sample_type',
            'contrast',
            'measure_color',
        },
    ),
    ('the notes', {'notes'}),
    ('the photo type', {'image_type', 'micro_category'}),
    ('the GPS source', {'gps_source'}),
)


def _image_metadata_group_for_field(field: str) -> str:
    normalized = str(field or '').strip()
    for label, members in _IMAGE_METADATA_FIELD_GROUPS:
        if normalized in members:
            return label
    return _format_image_metadata_field_label(normalized)


def _format_image_metadata_field_label(field: str) -> str:
    labels = {
        'captured_at': 'capture time',
        'measure_color': 'measurement color',
        'crop_mode': 'crop mode',
        'ai_crop_x1': 'AI crop left',
        'ai_crop_y1': 'AI crop top',
        'ai_crop_x2': 'AI crop right',
        'ai_crop_y2': 'AI crop bottom',
        'ai_crop_source_w': 'AI crop source width',
        'ai_crop_source_h': 'AI crop source height',
        'ai_crop_is_custom': 'custom crop',
    }
    return labels.get(field, field.replace('_', ' '))


def _summarize_image_changes(
    current_images: list[dict],
    baseline_images: list[dict],
    *,
    ignored_keys: set[str] | None = None,
) -> list[str]:
    """Return short, user-facing lines describing what changed to images.

    We group by "kind of change" (crop, notes, calibration) and by
    "kind of image" (microscope photo, field photo) rather than listing
    raw filenames — the user sees results in the app UI, they don't
    remember `img_1.webp`.
    """
    current = [dict(row or {}) for row in (current_images or [])]
    baseline = [dict(row or {}) for row in (baseline_images or [])]
    ignored = {str(key or '').strip() for key in (ignored_keys or set()) if str(key or '').strip()}
    current_keys = [_image_compare_key(row) for row in current]
    baseline_keys = [_image_compare_key(row) for row in baseline]
    current_map = {_image_compare_key(row): row for row in current}
    baseline_map = {_image_compare_key(row): row for row in baseline}

    added = [current_map[key] for key in current_keys if key not in baseline_map and key not in ignored]
    removed = [baseline_map[key] for key in baseline_keys if key not in current_map and key not in ignored]
    shared_keys = [key for key in current_keys if key in baseline_map and key not in ignored]

    lines: list[str] = []

    # {group_label: [image_row, ...]} — each image row is only recorded
    # once per group even when several fields inside the group changed.
    change_buckets: dict[str, list[dict]] = {}
    change_order: list[str] = []
    for key in shared_keys:
        c_meta = _image_metadata_payload(current_map[key])
        b_meta = _image_metadata_payload(baseline_map[key])
        if compare.rows_same(compare.PHOTO, c_meta, b_meta):
            continue
        seen_groups: set[str] = set()
        for field, value in c_meta.items():
            if compare.same_photo(field, value, b_meta.get(field)):
                continue
            group = _image_metadata_group_for_field(field)
            if group in seen_groups:
                continue
            seen_groups.add(group)
            if group not in change_buckets:
                change_buckets[group] = []
                change_order.append(group)
            change_buckets[group].append(current_map[key])

    if added:
        # This is a comparison with the stored sync snapshot, not evidence
        # that a particular app or device originally added the photo. Older
        # observation-only snapshots may contain no photo history at all.
        lines.append(
            f'Present now but not recorded in the previous sync: '
            f'{_pluralize_image_count(added)}.'
        )
    if removed:
        lines.append(f'Removed {_pluralize_image_count(removed)}.')
    for group in change_order:
        rows = change_buckets[group]
        lines.append(f'Changed {group} on {_pluralize_image_count(rows)}.')
    if not lines and len(current) != len(baseline) and not ignored:
        lines.append(f'Photo count went from {len(baseline)} to {len(current)}.')
    return lines


def _observation_display_name(obs: dict | None) -> str:
    record = obs or {}
    parts = [
        str(record.get('genus') or '').strip(),
        str(record.get('species') or '').strip(),
    ]
    name = " ".join(part for part in parts if part).strip()
    if name:
        return name
    species_guess = str(record.get('species_guess') or '').strip()
    if species_guess:
        return species_guess
    location = str(record.get('location') or '').strip()
    if location:
        return location
    obs_id = str(record.get('id') or '').strip()
    return f'observation {obs_id}' if obs_id else 'observation'


_MEASUREMENT_PRESENTATION_FIELDS = ('gallery_rotation',)


def _apply_location_bundle_to_conflict_rows(
    local_obs: dict,
    remote_obs: dict | None,
    baseline_obs: dict,
    *,
    local_payload: dict,
    remote_payload: dict,
    field_rows: list[dict],
    automatic_field_decisions: list[dict],
) -> None:
    """Classify latitude/longitude as one bundle, as ordinary sync does.

    The per-field pass above sees each coordinate alone; this replaces its
    coordinate rows and decisions with the bundle classification of
    ``_analyze_observation_field_changes`` (which also weighs the cloud's
    provenance pair, altitude and accuracy). A bundle conflict lists both
    coordinates; the review resolves them together from one side.
    """
    coordinates = set(LOCATION_COORDINATE_FIELDS)
    field_rows[:] = [row for row in field_rows if row.get('field') not in coordinates]
    automatic_field_decisions[:] = [
        entry for entry in automatic_field_decisions if entry.get('field') not in coordinates
    ]
    changes = _analyze_observation_field_changes(local_obs, remote_obs, baseline_obs)
    conflict = coordinates & set(changes['conflict_fields'])
    local_only = coordinates & set(changes['local_only_fields'])
    remote_only = coordinates & set(changes['remote_only_fields'])
    for field in LOCATION_COORDINATE_FIELDS:
        values = {
            'local': local_payload.get(field),
            'remote': remote_payload.get(field),
            'baseline': baseline_obs.get(field),
        }
        if conflict:
            field_rows.append({
                'field': field,
                'label': CONFLICT_FIELD_LABELS.get(field, field),
                **values,
                'local_changed': not compare.same_observation(field, values['local'], values['baseline']),
                'remote_changed': True,
                'bundle': 'location',
            })
        elif field in local_only:
            automatic_field_decisions.append({'field': field, 'action': 'push_local', **values})
        elif field in remote_only:
            automatic_field_decisions.append({'field': field, 'action': 'pull_cloud', **values})


#: A dependent unit and the unit it depends on (D0 §4.4, §5.3).
_DEPENDENCY_OF = {'assessment': 'identity', 'geography': 'point'}


def _add_secondary_field_rows(
    local_obs: dict,
    remote_obs: dict | None,
    baseline_obs: dict,
    *,
    local_payload: dict,
    remote_payload: dict,
    field_rows: list[dict],
    adoption_review: bool,
    reviewed: set[str] = frozenset(),
) -> None:
    """Rows for the classified fields outside the per-field dialog list (the
    assessment, the country, the AI selection, citation and the rest), so
    nothing the user must decide is held without a chooser.

    A unit gets rows when it changed on both sides, when its dependency (the
    taxon, the point) has a row and the two sides hold different values (it
    travels with the side chosen there, and may be chosen apart), or, for an
    adoption review, whenever it differs. Every row names its D0 ``unit``;
    a unit of several fields is one ``bundle`` whose ``bundle_leader`` row
    carries the choice. ``region_id`` follows the country (never chosen).
    """
    from utils.cloud_sync_impl.observation_save_push import dependency_replaces_dependent, field_unit

    if not remote_obs:
        return
    for row in field_rows:
        row.setdefault('unit', field_unit(str(row.get('field') or '')))
    shown_fields = {str(row.get('field') or '') for row in field_rows}
    dialog_fields = set(CONFLICT_DIALOG_FIELDS) | set(LOCATION_COORDINATE_FIELDS)
    changes = _analyze_observation_field_changes(local_obs, remote_obs, baseline_obs)
    conflict_fields = set(changes.get('conflict_fields') or ())
    local_only = set(changes.get('local_only_fields') or ())
    remote_only = set(changes.get('remote_only_fields') or ())
    shown_units = {row.get('unit') for row in field_rows if row.get('unit')}
    units: dict[str, list[str]] = {}
    for field in CLASSIFIED_OBSERVATION_FIELDS:
        unit = field_unit(field)
        if unit is None or field in dialog_fields or field in shown_fields:
            continue
        units.setdefault(unit, []).append(field)
    for unit, fields in units.items():
        differing = [
            field for field in fields
            if not compare.same_observation(field, local_payload.get(field), remote_payload.get(field))
        ]
        if not differing:
            continue
        two_sided = bool(set(fields) & conflict_fields) or (
            bool(set(fields) & local_only) and bool(set(fields) & remote_only)
        )
        with_dependency = _DEPENDENCY_OF.get(unit) in shown_units
        under_review = observation_sync_state.WHOLE_ROW_REVIEW in set(reviewed) or any(
            _unit_under(field, reviewed) for field in fields)
        if not (adoption_review or two_sided or with_dependency or under_review):
            continue
        for index, field in enumerate(fields):
            row = {
                'field': field,
                'label': CONFLICT_FIELD_LABELS.get(field, field.replace('_', ' ').title()),
                'baseline': baseline_obs.get(field),
                'local': local_payload.get(field), 'remote': remote_payload.get(field),
                'local_changed': adoption_review or field in local_only or field in conflict_fields,
                'remote_changed': adoption_review or field in remote_only or field in conflict_fields,
                'unit': unit,
            }
            if len(fields) > 1:
                row['bundle'] = unit
                row['bundle_leader'] = index == 0
            if with_dependency:
                row['dependent_of'] = _DEPENDENCY_OF[unit]
                if not any(f in local_only or f in conflict_fields or f in set(changes.get('shared_same_fields') or ())
                           for f in fields) and dependency_replaces_dependent(
                        _DEPENDENCY_OF[unit], local_obs, remote_obs):
                    # This device never changed it: beside this device's new
                    # taxon or point it is the old one's, which the
                    # replacement clears (D0 §4.4, §5.1).
                    row['cleared_with_dependency'] = True
            field_rows.append(row)


def _review_read_states(observation_id: int) -> dict[str, bool]:
    """The row's review units (intent-store names) and whether each was read."""
    return _review_states_and_ids(observation_id)[0]


def _review_states_and_ids(observation_id: int) -> tuple[dict[str, bool], dict[str, int]]:
    """One read of the row's reviews: their read states by unit name, and
    their ids by stored unit (the ids a comparison shows)."""
    from database.schema import get_connection

    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT unit, cloud_read, review_id FROM observation_sync_reviews WHERE observation_id = ?",
            (int(observation_id),),
        ).fetchall()
    finally:
        conn.close()
    states: dict[str, bool] = {}
    for unit, read, _review_id in rows:
        name = observation_sync_state._review_unit_name(unit)
        states[name] = states.get(name, True) and bool(read)
    return states, {str(unit): int(review_id) for unit, _read, review_id in rows}


def _unit_under(field, review_units: set[str]) -> bool:
    """Whether ``field``'s unit is among these review units (``*`` is the
    whole row only for an adoption review, decided by the caller)."""
    return observation_sync_state.review_protects(set(review_units) - {observation_sync_state.WHOLE_ROW_REVIEW},
                                                  str(field or ''))


def _add_adoption_location_rows(local_obs: dict, remote_obs: dict | None, field_rows: list[dict]) -> None:
    """An adoption review shows a differing location provenance pair with
    the point (one bundle, one choice), even at equal coordinates."""
    from utils.cloud_sync_impl.reconciliation.location_provenance import (
        LOCATION_PROVENANCE_FIELDS,
        provenance_pair,
        row_carries_provenance,
    )

    if not remote_obs or not row_carries_provenance(remote_obs):
        return
    local_pair, remote_pair = provenance_pair(local_obs), provenance_pair(remote_obs)
    if local_pair == remote_pair:
        return
    present = {str(row.get('field') or '') for row in field_rows}
    for field in LOCATION_COORDINATE_FIELDS:
        if field not in present:
            field_rows.append({
                'field': field, 'label': CONFLICT_FIELD_LABELS.get(field, field),
                'baseline': None, 'local': local_obs.get(field), 'remote': remote_obs.get(field),
                'local_changed': True, 'remote_changed': True, 'bundle': 'location', 'unit': 'point',
            })
    for field, local_value, remote_value in zip(LOCATION_PROVENANCE_FIELDS, local_pair, remote_pair):
        field_rows.append({
            'field': field, 'label': field.replace('_', ' ').capitalize(),
            'baseline': None, 'local': local_value, 'remote': remote_value,
            'local_changed': True, 'remote_changed': True, 'bundle': 'location', 'unit': 'point',
        })


def _held_copy(held: dict) -> dict:
    """This device's copy of a photo the cloud moved to the observation
    compared (``photo_held_in_another_observation``), for display and for the
    choice that moves it, with its fingerprint (read before its values)."""
    from database.schema import get_connection
    from utils.cloud_sync_impl.sync_commit import child_state

    conn = get_connection()
    try:
        fingerprint = child_state(conn.cursor(), 'photo', held['id'], held['observation_id'])
    finally:
        conn.close()
    raw = dict(ImageDB.get_image(held['id']) or {})
    observation = ObservationDB.get_observation(held['observation_id'])
    return {
        **_local_image_snapshot_payload(raw), 'local_id': held['id'], 'observation_id': held['observation_id'],
        'title': _observation_display_name(observation), 'date': str((observation or {}).get('date') or ''),
        'thumbnail_source': str(raw.get('filepath') or '').strip() or None,
        'measurement_count': len(MeasurementDB.get_measurements_for_image(held['id'])),
        'child_state': {f'photo:{held["id"]}': fingerprint},
    }


def _adoption_link_under_review(observation_id: int) -> bool:
    """Whether an adoption link's review is still open (its resolution was
    interrupted before its acknowledgement)."""
    from database import observation_sync_state as sync_state
    from database.schema import get_connection

    conn = get_connection()
    try:
        return sync_state.adoption_review_open(conn.cursor(), int(observation_id))
    finally:
        conn.close()


def _surface_automatically_held_units(
    local_obs: dict,
    remote_obs: dict | None,
    baseline_obs: dict | None,
    *,
    field_rows: list[dict],
    automatic_field_decisions: list[dict],
) -> None:
    """Move to the dialog the one-sided rows the ordinary push would hold.

    The push never lets a one-sided change drop a dependent that either side
    changed (``_apply_dependent_rules``): a taxon or point beside an
    assessment or country it would replace or leave stale stays in review.
    The dialog has no assessment or country row, so the dependency itself
    becomes a manual row, and its choice carries the dependent of the same
    side. Computed with the push's own classification, so the push and the
    dialog never disagree about what is held.
    """
    from utils.cloud_sync_impl.observation_save_push import (
        DECISION_CONFLICT,
        _apply_dependent_rules,
        classify_units,
        field_unit,
    )
    from utils.cloud_sync_impl.push_payloads import _analyze_observation_field_changes

    if not remote_obs or not baseline_obs:
        return
    choices = {field_unit(str(entry.get('field') or '')) for entry in automatic_field_decisions} - {None}
    if not choices:
        return
    # The ordinary push's own rule (``save_linked_observation``): the pair a
    # one-sided change would hold is a review.
    classified = classify_units(_analyze_observation_field_changes(local_obs, remote_obs, baseline_obs))
    decisions = dict(classified.decisions)
    _apply_dependent_rules(local_obs, remote_obs, classified.decisions, decisions, {}, set(decisions),
                           classified.field_changes)
    held = {unit for unit in choices if decisions.get(unit) == DECISION_CONFLICT}
    if not held:
        return
    for entry in [e for e in automatic_field_decisions if field_unit(str(e.get('field') or '')) in held]:
        automatic_field_decisions.remove(entry)
        field = entry['field']
        row = {
            'field': field,
            'label': CONFLICT_FIELD_LABELS.get(field, field.replace('_', ' ').title()),
            'baseline': entry.get('baseline'), 'local': entry.get('local'), 'remote': entry.get('remote'),
            'local_changed': entry.get('action') == 'push_local',
            'remote_changed': entry.get('action') == 'pull_cloud',
            'held_with_dependent': True,
        }
        if field in LOCATION_COORDINATE_FIELDS:
            row['bundle'] = 'location'
        field_rows.append(row)


def get_conflict_detail(client: "SporelyCloudClient", local_id: int, cloud_id: str | None = None) -> dict:
    """Enhanced conflict details with filename-level media differences.

    ``plan_baseline['shown']`` records what this comparison showed (the
    cloud rows with their versions, the local row's revision, link and
    baseline revision read before them, the reviews read): Apply rebases
    onto exactly that, or refuses (``resolution.apply_resolution``)."""
    from utils.cloud_sync_impl.tombstones import _queued_deletions
    from utils.cloud_sync_impl.sync_commit import read_guard

    guard = read_guard(int(local_id))
    # The local child rows' fingerprints are read before any value shown:
    # a sync-owned child write landing after it refuses the Apply instead of
    # being recorded as what the comparison showed.
    local_state = local_child_state(int(local_id))
    local_obs = ObservationDB.get_observation(int(local_id))
    if not local_obs:
        raise CloudSyncError(f'Local observation {local_id} not found')

    resolved_cloud_id = str(cloud_id or local_obs.get('cloud_id') or '').strip()
    # One coherent read (R2a): the observation, its photos and their
    # measurements from one snapshot, never several GETs.
    inventory = read_child_inventory(client, resolved_cloud_id)
    remote_obs = dict(inventory['observation'])
    remote_images_raw = [dict(row) for row in inventory['images']]
    snapshot = _parse_cloud_observation_snapshot(_load_cloud_observation_snapshot(resolved_cloud_id))
    baseline_obs = _baseline_observation_compare_payload(snapshot.get('observation') or {})
    baseline_images = [dict(row or {}) for row in (snapshot.get('images') or [])]
    tombstoned_remote_image_keys = (
        _deleted_remote_image_identity_keys(remote_images_raw)
        | _locally_tombstoned_snapshot_image_identity_keys(baseline_images)
    )
    remote_images = [
        dict(row or {})
        for row in remote_images_raw
        if not str(row.get('deleted_at') or '').strip() and should_pull_cloud_image_to_desktop(row)
    ]
    shown_photo_ids = {str(row.get('id') or '').strip() for row in remote_images}
    remote_measurements = [dict(row) for row in inventory['measurements']
                           if str(row.get('image_id') or '').strip() in shown_photo_ids]

    # 1. Field comparisons — simplified sync model.
    #
    # The dialog receives ONLY genuine two-sided divergence.  One-sided
    # changes (local moved, cloud unchanged — or vice versa) are handled by
    # ordinary sync and merely reported in ``automatic_decisions``.  The
    # ``is_draft`` field never opens the dialog; if both sides changed
    # differently it resolves automatically to Draft (the safer state) and is
    # also reported in ``automatic_decisions``.
    raw_local_obs = local_obs
    if not set(_review_read_states(int(local_id))) & {observation_sync_state.WHOLE_ROW_REVIEW, 'location_precision'}:
        # (A reviewed precision is shown as stored: the user decides it.)
        local_obs = _guard_local_location_precision(local_obs, baseline_obs, remote_obs)
    local_payload = _observation_compare_payload(local_obs, local=True)
    remote_payload = _observation_compare_payload(remote_obs, local=False)
    field_rows: list[dict] = []
    automatic_field_decisions: list[dict] = []
    for field in CONFLICT_DIALOG_FIELDS:
        l_val = local_payload.get(field)
        r_val = remote_payload.get(field)
        b_val = baseline_obs.get(field)
        # (a) already converged — no work.
        if compare.same_observation(field, l_val, r_val):
            continue
        local_changed = not compare.same_observation(field, l_val, b_val)
        remote_changed = not compare.same_observation(field, r_val, b_val)
        # (b) only local changed → push local automatically.
        if local_changed and not remote_changed:
            automatic_field_decisions.append({
                'field': field, 'action': 'push_local',
                'local': l_val, 'remote': r_val, 'baseline': b_val,
            })
            continue
        # (c) only cloud changed → pull cloud automatically.
        if remote_changed and not local_changed:
            automatic_field_decisions.append({
                'field': field, 'action': 'pull_cloud',
                'local': l_val, 'remote': r_val, 'baseline': b_val,
            })
            continue
        # (d) is_draft: both changed differently → automatically choose Draft.
        if field == 'is_draft' and local_changed and remote_changed:
            # Draft = truthy 'is_draft'.  Prefer whichever side is Draft.
            local_is_draft = bool(l_val)
            remote_is_draft = bool(r_val)
            chosen_side = 'local' if local_is_draft else 'cloud'
            if remote_is_draft and not local_is_draft:
                chosen_side = 'cloud'
            elif local_is_draft and not remote_is_draft:
                chosen_side = 'local'
            elif not local_is_draft and not remote_is_draft:
                # Both flipped to Published — treat as converged Published.
                # (This can only happen if the values reported by
                # compare.same_observation differ despite both being
                # falsy; extremely unlikely but handled defensively.)
                chosen_side = 'local'
            automatic_field_decisions.append({
                'field': field,
                'action': 'auto_draft_wins' if (local_is_draft or remote_is_draft) else 'converged',
                'chosen_side': chosen_side,
                'local': l_val, 'remote': r_val, 'baseline': b_val,
            })
            continue
        # (e) genuine two-sided divergence — user must choose.
        field_rows.append({
            'field': field,
            'label': CONFLICT_FIELD_LABELS.get(field, field.replace('_', ' ').title()),
            'baseline': b_val, 'local': l_val, 'remote': r_val,
            'local_changed': local_changed, 'remote_changed': remote_changed,
        })

    _apply_location_bundle_to_conflict_rows(
        local_obs, remote_obs, baseline_obs,
        local_payload=local_payload,
        remote_payload=remote_payload,
        field_rows=field_rows,
        automatic_field_decisions=automatic_field_decisions,
    )

    # The taxonomy identity is classified by its own three-way rule, never by
    # plain equality: a cloud-derived local token is not a local edit, and an
    # identity follows the identification (genus/species) it names.
    identity_change = _classify_identity_sync_change(
        local_obs, remote_obs, baseline_obs,
        identification_locally_owned=any(
            row['field'] in {'genus', 'species'} for row in field_rows
        ) or any(
            entry['field'] in {'genus', 'species'} and entry['action'] == 'push_local'
            for entry in automatic_field_decisions
        ),
        release_resolves_tuple=_installed_release_resolves_tuple,
        refused_by_cloud_release=identity_refused_by_cloud_release,
    )
    identity_values = {
        'local': local_payload.get(TAXON_IDENTITY_SYNC_FIELD),
        'remote': remote_payload.get(TAXON_IDENTITY_SYNC_FIELD),
        'baseline': baseline_obs.get(TAXON_IDENTITY_SYNC_FIELD),
    }
    if identity_change == 'local_only':
        automatic_field_decisions.append({
            'field': TAXON_IDENTITY_SYNC_FIELD, 'action': 'push_local', **identity_values,
        })
    elif identity_change == 'remote_only':
        automatic_field_decisions.append({
            'field': TAXON_IDENTITY_SYNC_FIELD, 'action': 'pull_cloud', **identity_values,
        })
    elif identity_change == 'conflict':
        # A local name edit is part of the identification in conflict: pushed
        # on its own it would make both names agree and leave no evidence
        # that the desktop changed the identification, so the identity would
        # follow the cloud without a choice. It waits for the same review.
        for entry in [
            entry for entry in automatic_field_decisions
            if entry['field'] in {'genus', 'species'} and entry['action'] == 'push_local'
        ]:
            automatic_field_decisions.remove(entry)
            field_rows.append({
                'field': entry['field'],
                'label': CONFLICT_FIELD_LABELS.get(entry['field'], entry['field'].title()),
                'baseline': entry['baseline'], 'local': entry['local'], 'remote': entry['remote'],
                'local_changed': True, 'remote_changed': False,
            })
        field_rows.append({
            'field': TAXON_IDENTITY_SYNC_FIELD,
            'label': CONFLICT_FIELD_LABELS[TAXON_IDENTITY_SYNC_FIELD],
            **identity_values,
            'local_changed': _local_identity_is_claim(local_obs),
            'remote_changed': _remote_identity_changed_since(remote_obs, baseline_obs),
        })

    _surface_automatically_held_units(
        local_obs, remote_obs, snapshot.get('observation') or None,
        field_rows=field_rows, automatic_field_decisions=automatic_field_decisions,
    )
    adoption_review = not str(local_obs.get('cloud_id') or '').strip() or _adoption_link_under_review(int(local_id))
    # The reviews this comparison shows, read once, with their ids (S3):
    # Apply decides only these, so a review re-recorded after this read
    # stays open.
    reviews, shown_review_ids = _review_states_and_ids(int(local_id))
    if automatic_field_decisions:
        # An unlinked row beside its keyed copy (a create-adoption review),
        # or one a resolution linked to it and did not finish: no baseline
        # says which side changed what (a local clear reads as unchanged
        # against the empty base, a local value as a local change against
        # the judged copy), so every difference is the user's to choose;
        # none is automatic. The same for a unit under an unread review (a
        # cloud change after a save whose receipt lost its image): only the
        # user decides it.
        for entry in list(automatic_field_decisions):
            if entry.get('action') not in {'push_local', 'pull_cloud'}:
                continue
            if not adoption_review and snapshot and observation_sync_state.WHOLE_ROW_REVIEW not in reviews \
                    and not _unit_under(entry.get('field'), set(reviews)):
                # (Every unit under review is the user's: the review rule
                # lets no automatic path decide it.)
                continue
            automatic_field_decisions.remove(entry)
            field = entry['field']
            row = {
                'field': field,
                'label': CONFLICT_FIELD_LABELS.get(field, field.replace('_', ' ').title()),
                'baseline': entry.get('baseline'), 'local': entry.get('local'), 'remote': entry.get('remote'),
                'local_changed': True, 'remote_changed': True,
            }
            if field in LOCATION_COORDINATE_FIELDS:
                row['bundle'] = 'location'
            field_rows.append(row)
    if adoption_review or observation_sync_state.WHOLE_ROW_REVIEW in reviews \
            or _unit_under('gps_latitude', set(reviews)):
        _add_adoption_location_rows(local_obs, remote_obs, field_rows)
    _add_secondary_field_rows(
        local_obs, remote_obs, baseline_obs, local_payload=local_payload, remote_payload=remote_payload,
        field_rows=field_rows, adoption_review=adoption_review or not snapshot,
        reviewed=set(reviews),
    )

    # 2. Detailed Image Differences
    local_images_raw = ImageDB.get_images_for_observation(int(local_id))
    local_images_raw_by_id = {_safe_int(row.get('id')): dict(row or {}) for row in local_images_raw}
    # The key pairs an unlinked local image; snapshot payloads leave it out.
    local_image_payloads = [
        {**_local_image_snapshot_payload(img), 'sync_key': _normalize_sync_key_value(img.get('sync_key'))}
        for img in local_images_raw
    ]
    remote_image_payloads = [_remote_image_payload(img) for img in remote_images]

    # Conflict review deliberately uses identity stricter than the historical
    # snapshot compare key.  A filename/type/order resemblance is useful as a
    # suggestion, but is never authoritative enough to put two images in the
    # same row or to drive a resolution.
    remote_by_cloud_id = {
        str(row.get('id') or '').strip(): (raw, row)
        for raw, row in zip(remote_images, remote_image_payloads)
        if str(row.get('id') or '').strip()
    }
    # Pairing: cloud id, then sync_key. Integer local ids are never cloud
    # identities, so a cloud row's desktop_id never pairs it.
    remote_by_sync_key: dict[str, list[tuple[dict, dict]]] = {}
    for raw, row in zip(remote_images, remote_image_payloads):
        sync_key = _normalize_sync_key_value(row.get('sync_key'))
        if sync_key:
            remote_by_sync_key.setdefault(sync_key, []).append((raw, row))

    local_image_ids_by_key: dict[str, set[int]] = {}
    for raw, row in zip(local_images_raw, local_image_payloads):
        sync_key = _normalize_sync_key_value(row.get('sync_key'))
        if sync_key:
            local_image_ids_by_key.setdefault(sync_key, set()).add(_safe_int(raw.get('id')))

    local_cloud_id_counts: dict[str, int] = {}
    for row in local_images_raw:
        linked_cloud_id = str(row.get('cloud_id') or '').strip()
        if linked_cloud_id:
            local_cloud_id_counts[linked_cloud_id] = local_cloud_id_counts.get(linked_cloud_id, 0) + 1

    paired_remote_ids: set[str] = set()
    image_pairs: list[dict] = []
    local_pair_by_id: dict[int, dict] = {}
    remote_pair_by_id: dict[str, dict] = {}

    def _review_image(raw: dict | None, payload: dict | None, *, local: bool) -> dict | None:
        if not raw or not payload:
            return None
        result = dict(payload)
        if local:
            result.update({
                'local_id': _safe_int(raw.get('id')),
                'cloud_id': str(raw.get('cloud_id') or '').strip() or None,
                # Internal rendering input.  The dialog never displays it.
                'thumbnail_source': str(raw.get('filepath') or '').strip() or None,
            })
        else:
            result.update({
                'cloud_id': str(raw.get('id') or '').strip() or None,
                # A cloud row never names a local row.
                'local_id': None,
                'thumbnail_source': _normalize_cloud_media_key(raw.get('storage_path')) or None,
            })
        return result

    for raw, payload in zip(local_images_raw, local_image_payloads):
        if _image_identity_keys(payload) & tombstoned_remote_image_keys:
            continue
        local_image_id = _safe_int(raw.get('id'))
        local_cloud_id = str(raw.get('cloud_id') or '').strip()
        local_key = _normalize_sync_key_value(payload.get('sync_key'))
        match: tuple[dict, dict] | None = None
        match_basis = ''
        identity_reasons: list[str] = []
        cloud_match = remote_by_cloud_id.get(local_cloud_id) if local_cloud_id else None
        key_candidates = remote_by_sync_key.get(local_key, []) if local_key else []
        if local_cloud_id and local_cloud_id_counts.get(local_cloud_id, 0) > 1:
            identity_reasons.append('multiple local images share the same cloud ID')
        if len(key_candidates) > 1:
            identity_reasons.append('multiple cloud images carry this image\'s sync key')
        if cloud_match:
            cloud_key = _normalize_sync_key_value(cloud_match[1].get('sync_key'))
            if local_image_ids_by_key.get(cloud_key or '', set()) - {local_image_id}:
                identity_reasons.append('the linked cloud image carries another local image\'s sync key')
        if cloud_match and len(key_candidates) == 1:
            key_cloud_id = str(key_candidates[0][1].get('id') or '').strip()
            if key_cloud_id and key_cloud_id != local_cloud_id:
                identity_reasons.append('cloud ID and sync key identify different cloud images')
        if cloud_match and str(cloud_match[1].get('id') or '').strip() in paired_remote_ids:
            identity_reasons.append('the cloud image is already paired with another local image')
        if identity_reasons:
            remote_raw, remote_payload = cloud_match or (
                key_candidates[0] if len(key_candidates) == 1 else (None, None)
            )
            remote_id = str((remote_payload or {}).get('id') or '').strip()
            if remote_id:
                paired_remote_ids.add(remote_id)
            pair = {
                'pairing': 'identity_conflict',
                'match_basis': None,
                'identity_conflict_reasons': identity_reasons,
                'local': _review_image(raw, payload, local=True),
                'remote': _review_image(remote_raw, remote_payload, local=False),
                'status': 'identity_conflict',
            }
            image_pairs.append(pair)
            if local_image_id > 0:
                local_pair_by_id[local_image_id] = pair
            if remote_id:
                remote_pair_by_id[remote_id] = pair
            continue
        if local_cloud_id and local_cloud_id in remote_by_cloud_id:
            match = remote_by_cloud_id[local_cloud_id]
            match_basis = 'cloud_id'
        elif not local_cloud_id and local_key:
            candidates = [
                candidate for candidate in key_candidates
                if str(candidate[1].get('id') or '').strip() not in paired_remote_ids
            ]
            if len(candidates) == 1:
                match = candidates[0]
                match_basis = 'sync_key'
        remote_raw, remote_payload = match if match else (None, None)
        remote_id = str((remote_payload or {}).get('id') or '').strip()
        if remote_id:
            paired_remote_ids.add(remote_id)
        pair = {
            'pairing': 'authoritative' if match else 'unpaired',
            'match_basis': match_basis or None,
            'local': _review_image(raw, payload, local=True),
            'remote': _review_image(remote_raw, remote_payload, local=False),
        }
        image_pairs.append(pair)
        if local_image_id > 0:
            local_pair_by_id[local_image_id] = pair
        if remote_id:
            remote_pair_by_id[remote_id] = pair

    for raw, payload in zip(remote_images, remote_image_payloads):
        remote_id = str(payload.get('id') or '').strip()
        if remote_id in paired_remote_ids:
            continue
        pair = {
            'pairing': 'unpaired',
            'match_basis': None,
            'local': None,
            'remote': _review_image(raw, payload, local=False),
        }
        held = photo_held_in_another_observation(int(local_id), raw)
        if held is not None:
            # Moved here in the cloud; this device's copy is elsewhere.
            pair['held_copy'] = _held_copy(held)
            local_state['child_state'].update(pair['held_copy'].pop('child_state'))
        image_pairs.append(pair)
        if remote_id:
            remote_pair_by_id[remote_id] = pair

    # Unique fallback resemblances are displayed only as warnings.  They stay
    # as two distinct unpaired cards and never affect sync identity.
    unpaired_local = [row for row in image_pairs if row.get('local') and not row.get('remote')]
    unpaired_remote = [row for row in image_pairs if row.get('remote') and not row.get('local')]
    for local_pair in unpaired_local:
        local_image = dict(local_pair.get('local') or {})
        candidates = []
        for remote_pair in unpaired_remote:
            remote_image = dict(remote_pair.get('remote') or {})
            if (
                str(local_image.get('original_filename') or '').casefold()
                and str(local_image.get('original_filename') or '').casefold()
                == str(remote_image.get('original_filename') or '').casefold()
                and str(local_image.get('image_type') or '') == str(remote_image.get('image_type') or '')
                and local_image.get('sort_order') == remote_image.get('sort_order')
            ):
                candidates.append(remote_pair)
        if len(candidates) == 1:
            remote_pair = candidates[0]
            local_pair['possible_counterpart'] = {
                'cloud_id': (remote_pair.get('remote') or {}).get('cloud_id'),
                'reason': 'filename, image type, and sort position match',
            }
            remote_pair['possible_counterpart'] = {
                'local_id': local_image.get('local_id'),
                'reason': 'filename, image type, and sort position match',
            }

    _, local_measurements_by_id = _load_local_measurement_lookup(int(local_id))
    local_measurements = [dict(row or {}) for row in local_measurements_by_id.values()]
    baseline_measurements = [dict(row or {}) for row in (snapshot.get('measurements') or [])]
    baseline_by_cloud_id = {
        str(row.get('id') or '').strip(): row
        for row in baseline_measurements if str(row.get('id') or '').strip()
    }
    baseline_by_sync_key = {
        key: row
        for row in baseline_measurements
        if (key := _normalize_sync_key_value(row.get('sync_key')))
    }
    remote_measurements_by_id = {
        str(row.get('id') or '').strip(): dict(row)
        for row in remote_measurements if str(row.get('id') or '').strip()
    }
    remote_measurements_by_sync_key: dict[str, list[dict]] = {}
    for row in remote_measurements:
        sync_key = _normalize_sync_key_value(row.get('sync_key'))
        if sync_key:
            remote_measurements_by_sync_key.setdefault(sync_key, []).append(dict(row))
    local_measurement_ids_by_key: dict[str, set[int]] = {}
    for row in local_measurements:
        sync_key = _normalize_sync_key_value(row.get('sync_key'))
        if sync_key:
            local_measurement_ids_by_key.setdefault(sync_key, set()).add(_safe_int(row.get('id')))
    local_measurement_cloud_counts: dict[str, int] = {}
    for row in local_measurements:
        measurement_cloud_id = str(row.get('cloud_id') or '').strip()
        if measurement_cloud_id:
            local_measurement_cloud_counts[measurement_cloud_id] = (
                local_measurement_cloud_counts.get(measurement_cloud_id, 0) + 1
            )

    geometry_fields = tuple(
        f'p{point}_{axis}' for point in range(1, 5) for axis in ('x', 'y')
    )

    def _geometry_available(values: dict | None) -> bool:
        return any((values or {}).get(field) is not None for field in geometry_fields)

    def _geometry_change_summary(current: dict | None, baseline: dict | None) -> str:
        if baseline is None:
            return 'Current geometry' if _geometry_available(current) else 'No geometry'
        changed_length = any(
            not compare.same_measurement(field, (current or {}).get(field), baseline.get(field))
            for field in ('p1_x', 'p1_y', 'p2_x', 'p2_y')
        )
        changed_width = any(
            not compare.same_measurement(field, (current or {}).get(field), baseline.get(field))
            for field in ('p3_x', 'p3_y', 'p4_x', 'p4_y')
        )
        if changed_length and changed_width:
            return 'Length and width axes moved'
        if changed_length:
            return 'Length axis moved'
        if changed_width:
            return 'Width axis moved'
        return 'Unchanged'

    def _measurement_review_pair(
        local_measurement: dict | None,
        remote_measurement: dict | None,
        *,
        status: str,
        pairing: str,
        identity_reasons: list[str] | None = None,
    ) -> dict:
        local_row = dict(local_measurement or {})
        remote_row = dict(remote_measurement or {})
        local_id_value = _safe_int(local_row.get('id'))
        remote_id_value = str(remote_row.get('id') or '').strip()
        # An unlinked local row never agreed with its keyed cloud copy (a
        # differing copy is refused, never adopted), so a baseline row says
        # nothing about which side changed: reviewed without one.
        unlinked_pair = bool(local_row) and bool(remote_row) and not str(
            local_row.get('cloud_id') or ''
        ).strip()
        baseline_row = None if unlinked_pair else (
            baseline_by_cloud_id.get(remote_id_value)
            or baseline_by_cloud_id.get(str(local_row.get('cloud_id') or '').strip())
            or (
                None if str(local_row.get('cloud_id') or '').strip()
                else baseline_by_sync_key.get(
                    _normalize_sync_key_value(local_row.get('sync_key')) or ''
                )
            )
        )
        local_values = _local_measurement_snapshot_payload(local_row) if local_row else None
        remote_values = _remote_measurement_snapshot_payload(remote_row) if remote_row else None
        baseline_values = (
            _baseline_measurement_compare_payload(baseline_row) if baseline_row else None
        )
        local_geometry = _geometry_change_summary(local_values, baseline_values)
        remote_geometry = _geometry_change_summary(remote_values, baseline_values)
        if (
            baseline_values
            and local_values
            and remote_values
            and local_geometry == remote_geometry
            and local_geometry not in {'Unchanged', 'No geometry'}
            and any(
                not compare.same_measurement(
                    field, local_values.get(field), remote_values.get(field)
                )
                for field in geometry_fields
            )
        ):
            remote_geometry += ' differently'
        result = {
            'pairing': pairing,
            'status': status,
            'local_id': local_id_value or None,
            'cloud_id': remote_id_value or str(local_row.get('cloud_id') or '').strip() or None,
            'local_image_id': _safe_int(local_row.get('image_id')) or None,
            'cloud_image_id': str(remote_row.get('image_id') or '').strip() or None,
            'local_values': local_values,
            'remote_values': remote_values,
            'baseline_values': baseline_values,
            'baseline_available': baseline_values is not None,
            'geometry_baseline': (
                'Original geometry' if _geometry_available(baseline_values) else 'No geometry'
            ) if baseline_values is not None else 'Previous baseline unavailable',
            'geometry_local': local_geometry if local_values else 'Missing',
            'geometry_cloud': remote_geometry if remote_values else 'Missing',
            'identity_conflict_reasons': list(identity_reasons or []),
            'presentation_differences': [
                {
                    'field': field,
                    'local': (local_values or {}).get(field),
                    'remote': (remote_values or {}).get(field),
                    'automatic_policy': 'local_desktop',
                }
                for field in _MEASUREMENT_PRESENTATION_FIELDS
                if local_values and remote_values and not compare.same_measurement(
                    field, local_values.get(field), remote_values.get(field)
                )
            ],
        }
        if local_values and remote_values:
            local_image = next(
                (
                    row for row in local_images_raw
                    if _safe_int(row.get('id')) == _safe_int(local_row.get('image_id'))
                ),
                {},
            )
            diff_fields = _measurement_push_diff_fields(
                local_row,
                remote_row,
                cloud_image_id=str(local_image.get('cloud_id') or '').strip(),
            )
            result['fields'] = diff_fields
            if baseline_values is None:
                result['change_origin'] = 'baseline_unavailable'
            else:
                local_changed = any(
                    not compare.same_measurement(
                        field, local_values.get(field), baseline_values.get(field)
                    )
                    for field in diff_fields
                )
                remote_changed = any(
                    not compare.same_measurement(
                        field, remote_values.get(field), baseline_values.get(field)
                    )
                    for field in diff_fields
                )
                result['change_origin'] = (
                    'both' if local_changed and remote_changed
                    else 'local' if local_changed
                    else 'cloud' if remote_changed
                    else 'unknown'
                )
        else:
            result['fields'] = []
            result['change_origin'] = (
                'added_local' if local_values else 'added_cloud'
            )
        return result

    measurement_pairs: list[dict] = []
    paired_remote_measurement_ids: set[str] = set()
    for local_measurement in local_measurements:
        local_measurement_id = _safe_int(local_measurement.get('id'))
        linked_cloud_id = str(local_measurement.get('cloud_id') or '').strip()
        local_key = _normalize_sync_key_value(local_measurement.get('sync_key'))
        cloud_match = remote_measurements_by_id.get(linked_cloud_id) if linked_cloud_id else None
        key_candidates = remote_measurements_by_sync_key.get(local_key, []) if local_key else []
        identity_reasons: list[str] = []
        if linked_cloud_id and local_measurement_cloud_counts.get(linked_cloud_id, 0) > 1:
            identity_reasons.append('multiple local measurements share the same cloud ID')
        if len(key_candidates) > 1:
            identity_reasons.append('multiple cloud measurements carry this measurement\'s sync key')
        if cloud_match:
            cloud_key = _normalize_sync_key_value(cloud_match.get('sync_key'))
            if local_measurement_ids_by_key.get(cloud_key or '', set()) - {local_measurement_id}:
                identity_reasons.append('the linked cloud measurement carries another local measurement\'s sync key')
        if cloud_match and len(key_candidates) == 1:
            key_cloud_id = str(key_candidates[0].get('id') or '').strip()
            if key_cloud_id and key_cloud_id != linked_cloud_id:
                identity_reasons.append('cloud ID and sync key identify different measurements')
        match = cloud_match
        pairing = 'cloud_id' if cloud_match else ''
        if match is None and not linked_cloud_id and len(key_candidates) == 1:
            match = key_candidates[0]
            pairing = 'sync_key'
        matched_remote_id = str((match or {}).get('id') or '').strip()
        if matched_remote_id in paired_remote_measurement_ids:
            identity_reasons.append('the cloud measurement is already paired with another local measurement')
        if identity_reasons:
            status = 'identity_conflict'
            pairing = 'identity_conflict'
        elif match is None:
            status = 'local_only'
            pairing = 'unpaired'
        else:
            local_image = next(
                (
                    row for row in local_images_raw
                    if _safe_int(row.get('id')) == _safe_int(local_measurement.get('image_id'))
                ),
                {},
            )
            status = (
                'same'
                if _measurement_payloads_match(
                    local_measurement,
                    match,
                    cloud_image_id=str(local_image.get('cloud_id') or '').strip(),
                )
                else 'values_differ'
            )
            paired_remote_measurement_ids.add(matched_remote_id)
        measurement_pairs.append(_measurement_review_pair(
            local_measurement,
            match,
            status=status,
            pairing=pairing,
            identity_reasons=identity_reasons,
        ))

    automatic_media_decisions: list[dict] = []
    queued_deletions = _queued_deletions(int(local_id))
    for remote_measurement in remote_measurements:
        remote_measurement_id = str(remote_measurement.get('id') or '').strip()
        if remote_measurement_id in paired_remote_measurement_ids:
            continue
        if (remote_pair_by_id.get(str(remote_measurement.get('image_id') or '')) or {}).get('held_copy'):
            continue                # goes where its photo goes
        deleted_here = observation_sync_state.queued_deletion_of(queued_deletions, remote_measurement) is not None
        if deleted_here and not adoption_review and not set(reviews) & {
                observation_sync_state.WHOLE_ROW_REVIEW, 'measurements',
                observation_sync_state.measurement_unit(remote_measurement_id)}:
            # Deleted on this device and not under review: the next sync
            # deletes it in the cloud.
            automatic_media_decisions.append({
                'kind': 'measurement', 'side': 'cloud_only', 'action': 'delete_automatic',
                'local_id': None, 'cloud_id': remote_measurement_id,
            })
            continue
        if any(
            pair.get('cloud_id') == remote_measurement_id
            for pair in measurement_pairs
            if pair.get('status') == 'identity_conflict'
        ):
            continue
        measurement_pairs.append({**_measurement_review_pair(
            None,
            remote_measurement,
            status='cloud_only',
            pairing='unpaired',
        ), 'deleted_here': deleted_here})

    measurement_differences = [
        pair for pair in measurement_pairs if pair.get('status') != 'same'
    ]
    for measurement_pair in measurement_pairs:
        image_pair = (
            local_pair_by_id.get(_safe_int(measurement_pair.get('local_image_id')))
            or remote_pair_by_id.get(str(measurement_pair.get('cloud_image_id') or ''))
        )
        if image_pair is not None:
            image_pair.setdefault('measurement_pairs', []).append(measurement_pair)
            if measurement_pair.get('status') != 'same':
                image_pair.setdefault('measurement_conflicts', []).append(measurement_pair)

    local_measurement_counts: dict[int, int] = {}
    for row in local_measurements_by_id.values():
        image_id = _safe_int(row.get('image_id'))
        local_measurement_counts[image_id] = local_measurement_counts.get(image_id, 0) + 1
    remote_measurement_counts: dict[str, int] = {}
    for row in remote_measurements:
        image_id = str(row.get('image_id') or '').strip()
        remote_measurement_counts[image_id] = remote_measurement_counts.get(image_id, 0) + 1

    image_metadata_fields = compare.PHOTO_REVIEW_FIELDS

    for pair in image_pairs:
        local_image = pair.get('local') or {}
        remote_image = pair.get('remote') or {}
        if local_image:
            local_image['measurement_count'] = local_measurement_counts.get(
                _safe_int(local_image.get('local_id')), 0
            )
        if remote_image:
            remote_image['measurement_count'] = remote_measurement_counts.get(
                str(remote_image.get('cloud_id') or ''), 0
            )

        metadata_diff: list[str] = []
        if local_image and remote_image:
            pair['presentation_differences'] = [
                {
                    'field': 'sort_order',
                    'local': local_image.get('sort_order'),
                    'remote': remote_image.get('sort_order'),
                    'automatic_policy': 'local_desktop',
                }
            ] if not compare.same_photo(
                'sort_order', local_image.get('sort_order'), remote_image.get('sort_order')
            ) else []
            # As for measurements: an unlinked local image is reviewed
            # without a baseline row against its keyed cloud copy.
            baseline_image = None if not local_image.get('cloud_id') else next(
                (
                    row for row in baseline_images
                    if (
                        str(row.get('id') or '').strip()
                        and str(row.get('id') or '').strip()
                        == str(remote_image.get('cloud_id') or '').strip()
                    ) or (
                        _normalize_sync_key_value(row.get('sync_key'))
                        and _normalize_sync_key_value(row.get('sync_key'))
                        == _normalize_sync_key_value(local_image.get('sync_key'))
                    )
                ),
                None,
            )
            metadata_details = []
            local_raw = local_images_raw_by_id.get(_safe_int(local_image.get('local_id')))
            if baseline_image is None:
                # No baseline row: the push gate's comparison, so every image
                # it blocks has a difference here to decide.
                no_baseline_diff = _no_baseline_image_differences(local_image, local_raw, remote_image)
                metadata_diff = list(no_baseline_diff)
                for field, (local_value, remote_value) in no_baseline_diff.items():
                    metadata_details.append({
                        'field': field,
                        'baseline': None,
                        'local': local_value,
                        'remote': remote_value,
                        'change_origin': 'baseline_unavailable',
                    })
            else:
                # The push's sample spelling on every side, as the preflight
                # compares them ('Not_set' is NULL; legacy Spore_print is a
                # source); the rows still show the values as stored.
                local_cmp = dict(local_image)
                _apply_pushed_sample_fields(local_cmp, local_raw or local_image)
                remote_cmp = dict(remote_image)
                _apply_pushed_sample_fields(remote_cmp, dict(remote_image))
                base_cmp = dict(baseline_image)
                _apply_pushed_sample_fields(base_cmp, dict(baseline_image))
                metadata_diff = compare.differing(compare.PHOTO, image_metadata_fields, local_cmp, remote_cmp)
                for field in metadata_diff:
                    baseline_value = baseline_image.get(field)
                    local_changed = not compare.same_photo(field, local_cmp.get(field), base_cmp.get(field))
                    cloud_changed = not compare.same_photo(field, remote_cmp.get(field), base_cmp.get(field))
                    metadata_details.append({
                        'field': field,
                        'baseline': baseline_value,
                        'local': local_image.get(field),
                        'remote': remote_image.get(field),
                        'change_origin': (
                            'both' if local_changed and cloud_changed
                            else 'local' if local_changed
                            else 'cloud' if cloud_changed
                            else 'unknown'
                        ),
                    })
            pair['metadata_diff_fields'] = metadata_diff
            pair['metadata_diff_details'] = metadata_details

        if pair.get('pairing') == 'identity_conflict':
            pair['status'] = 'identity_conflict'
        elif pair.get('measurement_conflicts'):
            pair['status'] = 'measurements_differ'
        elif metadata_diff:
            pair['status'] = 'metadata_differs'
        elif local_image and remote_image:
            pair['status'] = 'same'
        elif local_image:
            pair['status'] = 'possible_match' if pair.get('possible_counterpart') else 'local_only'
        else:
            pair['status'] = 'possible_match' if pair.get('possible_counterpart') else 'cloud_only'

    image_pairs.sort(key=lambda pair: (
        0 if str(((pair.get('local') or pair.get('remote') or {}).get('image_type') or '')).lower() == 'field' else 1,
        _safe_int((pair.get('local') or pair.get('remote') or {}).get('sort_order')),
        _safe_int((pair.get('local') or {}).get('local_id')),
        str((pair.get('remote') or {}).get('cloud_id') or ''),
    ))

    image_mismatches = [
        {
            'filename': _image_label(pair.get('local') or pair.get('remote')),
            'status': pair.get('status'),
        }
        for pair in image_pairs
        if pair.get('status') in {'local_only', 'cloud_only', 'possible_match', 'identity_conflict'}
    ]

    # ── B3: filter out accepted-asymmetry items whose fingerprint is unchanged ──
    # The cloud side from the baseline, this device's side from the rows' own
    # records (§10.5 (a)).
    accepted_asymmetry = accepted_asymmetry_with_kept(
        snapshot.get('accepted_asymmetry') if isinstance(snapshot, dict) else None)
    local_meas_all_raw = list(MeasurementDB.get_measurements_for_observation(int(local_id)) or [])
    image_pairs, filtered_image_pair_ids = _filter_accepted_one_sided_images(
        image_pairs, accepted_asymmetry, local_images_raw, remote_images,
    )
    measurement_pairs, filtered_measurement_pair_ids = _filter_accepted_one_sided_measurements(
        measurement_pairs, accepted_asymmetry, local_meas_all_raw, remote_measurements,
    )
    # A recompute is offered only when spore measurements exist on either side
    # (non-spore measurements give no statistics, and an Apply requesting a
    # recompute without a source is refused whole: R2a part 2 round 2 item 11).
    # (The spore types are ``MeasurementDB.statistics_from_measurements``'s.)
    # A measurement kept only in the cloud is never downloaded, so it is no
    # source (R2c round 2 item 12).
    kept_in_cloud = {str(cloud or '').strip() for local, cloud in filtered_measurement_pair_ids if not local}
    measurement_data_available = any(
        m.get('measurement_type') in (None, '', 'manual', 'spore', 'spores') and m.get('length_um') is not None
        for m in [*local_measurements, *(m for m in remote_measurements
                                          if str(m.get('id') or '').strip() not in kept_in_cloud)])
    derived_statistics_rows = [
        row for row in field_rows if row.get('field') == 'spore_statistics'
    ]
    if derived_statistics_rows:
        field_rows = [row for row in field_rows if row.get('field') != 'spore_statistics']
    derived_statistics = {
        'status': (
            'recompute_from_measurements'
            if measurement_data_available
            else 'diagnostic_without_measurements'
        ),
        'rows': derived_statistics_rows,
    } if derived_statistics_rows else None

    # If a paired measurement is filtered we may still have its parent image
    # pair; drop empty measurement_conflicts referring to filtered rows.
    measurement_differences = [
        diff for diff in measurement_differences
        if (
            _safe_int(diff.get('local_id')), str(diff.get('cloud_id') or '').strip()
        ) not in filtered_measurement_pair_ids
    ]

    # ── Simplified sync model: drop additive one-sided items from the dialog ──
    #
    # A local-only image or measurement without an explicit tombstone is an
    # additive change handled by ordinary sync (upload/import automatic).  A
    # cloud-only image/measurement is likewise additive on the cloud side.
    # We keep such pairs ONLY when identity is ambiguous or a real error
    # blocks safe automatic handling (indicated by ``status`` in
    # {'identity_conflict', 'possible_match'} or a ``pairing`` of
    # ``identity_conflict``).  Everything else surfaces as an automatic
    # decision so the dialog does not falsely present it as a conflict.
    def _pair_is_ambiguous(pair: dict) -> bool:
        return (
            pair.get('pairing') == 'identity_conflict'
            or pair.get('status') in {'identity_conflict', 'possible_match'}
        )

    kept_image_pairs: list[dict] = []
    children_reviewed = adoption_review or observation_sync_state.covers_children(reviews)
    for pair in image_pairs:
        status = pair.get('status')
        if children_reviewed and status in {'local_only', 'cloud_only'}:
            # An adoption review is the user's whole: unpaired media stay
            # choices of the dialog, never automatic.
            kept_image_pairs.append(pair)
            continue
        if status == 'local_only' and not _pair_is_ambiguous(pair):
            local_side = dict(pair.get('local') or {})
            automatic_media_decisions.append({
                'kind': 'image', 'side': 'local_only',
                'action': 'upload_automatic',
                'local_id': _safe_int(local_side.get('local_id')) or None,
                'cloud_id': None,
            })
            continue
        if status == 'cloud_only' and not _pair_is_ambiguous(pair):
            remote_side = dict(pair.get('remote') or {})
            automatic_media_decisions.append({
                'kind': 'image', 'side': 'cloud_only',
                'action': 'download_automatic',
                'local_id': None,
                'cloud_id': str(remote_side.get('cloud_id') or '').strip() or None,
            })
            continue
        # An authoritatively-paired photo whose differences all moved on ONE
        # side flows through ordinary sync. A photo changed on both sides, in
        # the same field or in different ones, is one decision shown whole:
        # no automatic photo merge (owner decision 2026-12-17), so none of its
        # fields is split off as automatic. Without a baseline which side
        # changed is unknown: the photo is the user's too.
        if pair.get('pairing') == 'authoritative' and pair.get('metadata_diff_details'):
            origins = {str(row.get('change_origin') or '').strip()
                       for row in pair.get('metadata_diff_details') or []}
            one_sided = origins <= {'local'} or origins <= {'cloud'}
            filtered_details = []
            for detail_row in pair.get('metadata_diff_details') or []:
                change_origin = str(detail_row.get('change_origin') or '').strip()
                if not one_sided or children_reviewed:
                    # (Children under review are the user's: the review rule.)
                    filtered_details.append(detail_row)
                else:
                    automatic_media_decisions.append({
                        'kind': 'image_metadata',
                        'field': detail_row.get('field'),
                        'action': f'auto_apply_{change_origin}',
                        'local_id': _safe_int((pair.get('local') or {}).get('local_id')) or None,
                        'cloud_id': str((pair.get('remote') or {}).get('cloud_id') or '').strip() or None,
                    })
            if filtered_details:
                pair = dict(pair)
                pair['metadata_diff_details'] = filtered_details
            else:
                # No genuine two-sided metadata conflict remains → drop the pair
                # UNLESS it still has a measurement conflict on it.
                if not pair.get('measurement_conflicts'):
                    continue
                pair = dict(pair)
                pair.pop('metadata_diff_details', None)
        kept_image_pairs.append(pair)
    image_pairs = kept_image_pairs

    kept_measurement_pairs: list[dict] = []
    for pair in measurement_pairs:
        status = pair.get('status')
        if children_reviewed and status in {'local_only', 'cloud_only'}:
            # Reviewed children: an unpaired measurement is the user's choice.
            kept_measurement_pairs.append(pair)
            continue
        if status == 'local_only':
            automatic_media_decisions.append({
                'kind': 'measurement', 'side': 'local_only',
                'action': 'upload_automatic',
                'local_id': _safe_int(pair.get('local_id')) or None,
                'cloud_id': None,
            })
            continue
        if status == 'cloud_only':
            automatic_media_decisions.append({
                'kind': 'measurement', 'side': 'cloud_only',
                'action': 'download_automatic',
                'local_id': None,
                'cloud_id': str(pair.get('cloud_id') or '').strip() or None,
            })
            continue
        if status == 'identity_conflict':
            kept_measurement_pairs.append(pair)
            continue
        # Matched measurement conflicts: check change_origin.  Only 'both'
        # requires manual review; 'local' / 'cloud' auto-sync.
        change_origin = str(pair.get('change_origin') or '').strip()
        if status == 'values_differ' and change_origin in {'local', 'cloud'} and not children_reviewed:
            automatic_media_decisions.append({
                'kind': 'measurement', 'side': 'matched',
                'action': f'auto_apply_{change_origin}',
                'local_id': _safe_int(pair.get('local_id')) or None,
                'cloud_id': str(pair.get('cloud_id') or '').strip() or None,
            })
            continue
        kept_measurement_pairs.append(pair)
    measurement_pairs = kept_measurement_pairs
    # Also drop measurement_conflicts (top-level) whose paired row was auto-resolved.
    kept_conflict_ids: set = {
        (_safe_int(p.get('local_id')) or 0, str(p.get('cloud_id') or '').strip())
        for p in measurement_pairs
    }
    measurement_differences = [
        d for d in measurement_differences
        if (_safe_int(d.get('local_id')) or 0,
            str(d.get('cloud_id') or '').strip()) in kept_conflict_ids
    ]

    detail = {
        'local_id': int(local_id),
        'cloud_id': resolved_cloud_id,
        'title': _observation_display_name(local_obs),
        'local_observation': dict(local_obs or {}),
        'remote_observation': dict(remote_obs or {}),
        'field_rows': field_rows,
        'image_mismatches': image_mismatches,
        'image_pairs': image_pairs,
        'identity_conflicts': [
            pair for pair in image_pairs if pair.get('status') == 'identity_conflict'
        ],
        'local_image_changes': _summarize_image_changes(
            local_image_payloads,
            baseline_images,
            ignored_keys=tombstoned_remote_image_keys,
        ),
        'remote_image_changes': _summarize_image_changes(
            remote_image_payloads,
            baseline_images,
            ignored_keys=tombstoned_remote_image_keys,
        ),
        'local_measurement_count': len(local_meas_all_raw),
        'measurement_pairs': measurement_pairs,
        'measurement_conflicts': measurement_differences,
        'derived_statistics': derived_statistics,
        'baseline_available': bool(snapshot),
        'accepted_asymmetry': accepted_asymmetry or None,
        # Simplified sync model: additive one-sided items and pure one-sided
        # scalar changes are reported here for the sync log, NOT surfaced in
        # the manual conflict dialog.  The dialog opens only when at least
        # one of ``field_rows``, ``image_pairs`` (with divergence), or
        # ``measurement_pairs`` has content.
        'automatic_decisions': {
            'fields': automatic_field_decisions,
            'media': automatic_media_decisions,
        },
        'has_manual_conflicts': bool(
            field_rows
            # An adoption review is the user's whole: its unpaired media too.
            or (children_reviewed and any(p.get('status') in {'local_only', 'cloud_only'} for p in image_pairs))
            or ((children_reviewed or 'spore_statistics' in set(reviews)) and bool(derived_statistics))
            or [
                p for p in measurement_pairs
                if p.get('status') in {'values_differ', 'identity_conflict'}
            ]
            or [
                p for p in image_pairs
                if p.get('status') in {'identity_conflict', 'possible_match'}
                or p.get('measurement_conflicts')
                or (p.get('pairing') == 'authoritative' and p.get('metadata_diff_details'))
            ]
        ),
        'plan_baseline': build_conflict_plan_baseline(
            local_obs=local_obs,
            remote_obs=remote_obs,
            local_images=list(local_images_raw),
            remote_images=list(remote_images),
            local_measurements=local_meas_all_raw,
            remote_measurements=list(remote_measurements or []),
        ) | {'review_units': sorted(reviews), 'review_ids': shown_review_ids,
             'local_observation_raw': _conflict_plan_local_observation_fingerprint(raw_local_obs)},
    }
    detail['plan_baseline']['shown'] = shown_state(
        local_id=int(local_id), guard=guard, cloud_id=resolved_cloud_id, remote_obs=remote_obs,
        remote_images=remote_images, remote_measurements=list(remote_measurements or []),
        review_ids=shown_review_ids, detail=detail, local_state=local_state,
    )
    return detail


STATISTICS_UNIT = 'spore_statistics'
#: The plan key of the guess (no unit, D0 §1.4); ``observation_save_push.GUESS_CHOICE``.
_GUESS_CHOICE = 'species_guess'


def item_unit(name: str) -> str | None:
    """The unit a plan item's field decides (a bundle member decides its
    bundle; the guess is its own key)."""
    from utils.cloud_sync_impl.observation_save_push import field_unit
    from utils.cloud_sync_impl.reconciliation.fields import BUNDLE_GEOGRAPHY, BUNDLE_POINT

    name = str(name or '').strip()
    if name == 'species_guess':
        return _GUESS_CHOICE
    if name == 'region_id':
        return BUNDLE_GEOGRAPHY
    if name in LOCATION_PROVENANCE_FIELDS or name in LOCATION_CLOUD_ONLY_BUNDLE_FIELDS:
        return BUNDLE_POINT
    if name == STATISTICS_UNIT:
        return STATISTICS_UNIT
    return field_unit(name)



# ── What the comparison showed ───────────────────────────────────────────────

def local_child_state(local_id: int) -> dict:
    """The fingerprints of the observation's local child rows (each with its
    child baseline) and of its create marker, read in one snapshot."""
    from database.schema import get_connection
    from utils.cloud_sync_impl.sync_commit import _marker_state, child_state

    conn = get_connection()
    try:
        cursor = conn.cursor()
        children = {}
        for kind, sql in (('photo', 'SELECT id FROM images WHERE observation_id = ?'),
                          ('measurement', 'SELECT m.id FROM spore_measurements m JOIN images i '
                                          'ON i.id = m.image_id WHERE i.observation_id = ?')):
            for (row_id,) in cursor.execute(sql, (int(local_id),)).fetchall():
                children[f'{kind}:{int(row_id)}'] = child_state(cursor, kind, int(row_id), int(local_id))
        marker = _marker_state(cursor, int(local_id))
        revision = observation_sync_state.baseline_revision(cursor, int(local_id))
        conn.commit()
    finally:
        conn.close()
    return {'child_state': children, 'create_marker': marker, 'baseline_revision': revision}


def shown_state(*, local_id: int, guard, cloud_id: str, remote_obs: dict, remote_images: list[dict],
                remote_measurements: list[dict], review_ids: dict[str, int], detail: dict,
                local_state: dict) -> dict:
    """The ``shown`` record of a comparison (``get_conflict_detail``): the
    cloud rows it read (with their versions), the local revision, link,
    baseline revision and child fingerprints read before them, the reviews
    read, and the decision keys it offered (so Apply knows whether every
    shown row was decided)."""
    specs = choice_specs(detail)
    return {
        'observation_id': int(local_id),
        'child_state': dict(local_state.get('child_state') or {}),
        'create_marker': local_state.get('create_marker'),
        'cloud_id': str(cloud_id or '').strip(),
        'edit_seq': int(guard.edit_seq) if guard is not None else None,
        'link_generation': int(guard.link_generation) if guard is not None else None,
        # Read before the cloud rows; the Apply compares it in its
        # transaction (a sync may run while the dialog is open).
        'baseline_revision': int(local_state.get('baseline_revision') or 0) if guard is not None else None,
        'review_ids': {str(unit): int(review_id) for unit, review_id in (review_ids or {}).items()},
        'cloud_observation': dict(remote_obs or {}),
        'cloud_photos': {str(row.get('id')): dict(row) for row in remote_images or [] if row.get('id') is not None},
        'cloud_measurements': {str(row.get('id')): dict(row) for row in remote_measurements or []
                               if row.get('id') is not None},
        'field_units': sorted({unit for spec in specs if spec['kind'] == 'field'
                               for unit in [item_unit(spec['field'])] if unit}),
        'child_keys': sorted(coverage_key(spec) for spec in specs if spec['kind'] != 'field'),
        'statistics': (detail.get('derived_statistics') or {}).get('status'),
    }


def coverage_key(item: dict) -> str:
    """The identity of one offered choice, for a resolution's coverage:
    kind, side and both ids (never one integer standing for either side)."""
    kind = item.get('kind')
    if kind == 'field':
        return f"field:{item.get('field')}"
    local_id = item.get('local_id')
    try:
        local_id = int(local_id) if local_id not in (None, '') else ''
    except (TypeError, ValueError):
        local_id = ''
    return f"{kind}:{item.get('side') or ''}:{local_id or ''}:{str(item.get('cloud_id') or '').strip()}"


def choice_specs(detail: dict) -> list[dict]:
    """The choices a comparison offers, as the dialog builds them: one per
    field row (a bundle by its members, any of which decides it), photo
    metadata difference, one-sided photo and measurement."""
    specs: list[dict] = []
    for row in detail.get('field_rows') or []:
        name = str(row.get('field') or '')
        if name:
            specs.append({'kind': 'field', 'field': name, 'key': f'field:{name}'})
    for pair in detail.get('image_pairs') or []:
        local = pair.get('local') or {}
        remote = pair.get('remote') or {}
        identity = str(local.get('local_id') or remote.get('cloud_id') or '')
        if pair.get('metadata_diff_details'):
            specs.append({'kind': 'image_metadata', 'identity': identity, 'key': f'image_metadata:{identity}',
                          'local_id': local.get('local_id'), 'cloud_id': remote.get('cloud_id')})
        if local and not remote:
            specs.append({'kind': 'image', 'side': 'local_only', 'identity': identity, 'key': f'image:{identity}',
                          'local_id': local.get('local_id'), 'cloud_id': local.get('cloud_id')})
        elif remote and not local:
            specs.append({'kind': 'image', 'side': 'cloud_only', 'identity': identity, 'key': f'image:{identity}',
                          'local_id': remote.get('local_id'), 'cloud_id': remote.get('cloud_id'),
                          'held_image_id': (pair.get('held_copy') or {}).get('local_id')})
        for comparison in pair.get('measurement_conflicts') or []:
            status = str(comparison.get('status') or 'values_differ')
            side = {'values_differ': 'matched', 'local_only': 'local_only', 'cloud_only': 'cloud_only'}.get(status)
            if side is None:
                continue
            m_identity = str(comparison.get('local_id') or comparison.get('cloud_id') or '')
            specs.append({'kind': 'measurement', 'side': side, 'identity': m_identity,
                          'key': f'measurement:{m_identity}',
                          'local_id': comparison.get('local_id'), 'cloud_id': comparison.get('cloud_id'),
                          'deleted_here': bool(comparison.get('deleted_here'))})
    return specs


