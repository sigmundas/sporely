"""The snapshot baseline: codec, settings load/store/clear, and storing the
remote snapshot after sync.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S4 of the cloud-sync extraction.
"""

from __future__ import annotations

import json
import sqlite3

from database.models import (
    ImageDB,
    MeasurementDB,
    SettingsDB,
)
from database import observation_sync_state
from database.schema import get_connection

from utils.cloud_sync_impl.common import (
    _normalize_cloud_media_key,
    _safe_int,
)
from utils.cloud_sync_impl.image_policy import should_pull_cloud_image_to_desktop
from utils.cloud_sync_impl.progress import _cloud_sync_current_profiler
from utils.cloud_sync_impl.reconciliation.asymmetry import (
    _counterpart_ids,
    _reconcile_accepted_asymmetry,
)
from utils.cloud_sync_impl.reconciliation.identity import (
    _remote_identity_claim,
    TAXON_IDENTITY_SYNC_FIELD,
)
from utils.cloud_sync_impl.reconciliation.location_provenance import (
    LOCATION_CLOUD_ONLY_BUNDLE_FIELDS,
    LOCATION_PROVENANCE_FIELDS,
    row_carries_provenance,
)
from utils.cloud_sync_impl.reconciliation.fields import SNAPSHOT_OBSERVATION_FIELDS
from utils.cloud_sync_impl.reconciliation.values import (
    _normalize_image_captured_at_for_cloud,
    _normalize_snapshot_value,
    _normalize_sync_key_value,
    _SNAPSHOT_IMG_FIELDS,
    _SNAPSHOT_IMG_PASSIVE_FIELDS,
    _SNAPSHOT_MEAS_FIELDS,
)
from utils.cloud_sync_impl.push_payloads import (
    EXPLICIT_GUESS_SNAPSHOT_KEY,
    _baseline_observation_compare_payload,
)
from utils.cloud_sync_impl.remote_reads import _pull_remote_measurements_for_images


def _parse_cloud_observation_snapshot(snapshot: str | None) -> dict:
    """Parse a snapshot payload.

    Backward-compatible across both schema versions:

    * older snapshots without ``schema_version`` continue to load; no
      accepted-asymmetry is invented for them (the section is absent);
    * schema-2 payloads preserve the ``schema_version`` and
      ``accepted_asymmetry`` sections verbatim.
    """
    text = str(snapshot or '').strip()
    if not text:
        return {}
    try:
        data = json.loads(text)
    except Exception:
        return {}
    if not isinstance(data, dict):
        return {}
    images = data.get('images')
    if isinstance(images, list):
        data['images'] = [
            dict(row or {})
            for row in images
            if should_pull_cloud_image_to_desktop(row)
        ]
    measurements = data.get('measurements')
    if isinstance(measurements, list):
        data['measurements'] = [dict(row or {}) for row in measurements]
    # Preserve accepted_asymmetry when present.  When absent (pre-B3 snapshots)
    # leave the key unset — do NOT synthesize acceptance.
    asymmetry = data.get('accepted_asymmetry')
    if isinstance(asymmetry, dict):
        data['accepted_asymmetry'] = {
            key: [dict(entry) for entry in asymmetry.get(key) or [] if isinstance(entry, dict)]
            for key in (
                'local_only_images',
                'cloud_only_images',
                'local_only_measurements',
                'cloud_only_measurements',
            )
        }
    return data


_CLOUD_OBSERVATION_SNAPSHOT_SCHEMA_VERSION = 2


def _cloud_observation_snapshot(
    remote: dict,
    remote_images: list[dict] | None,
    remote_measurements: list[dict] | None = None,
    *,
    include_images: bool = True,
    include_measurements: bool = True,
    accepted_asymmetry: dict | None = None,
) -> str:
    """Deterministic snapshot payload.

    Turn-B B3: adds an optional ``accepted_asymmetry`` section that records
    intentionally one-sided items the user chose to keep.  Older callers that
    do not pass it still produce a schema-2 payload with an empty asymmetry
    section (kept backward-compatible on the read side by
    ``_parse_cloud_observation_snapshot``).
    """
    obs_part = {
        field: _normalize_snapshot_value((remote or {}).get(field))
        for field in SNAPSHOT_OBSERVATION_FIELDS
    }
    identity_claim = _remote_identity_claim(remote)
    if identity_claim is not None:
        obs_part[TAXON_IDENTITY_SYNC_FIELD] = identity_claim.key
    # Location provenance is recorded only when the cloud row carries the
    # columns: a snapshot without the keys means "pair not recorded", which
    # comparison treats as equal to the current cloud pair.
    if row_carries_provenance(remote):
        for field in LOCATION_PROVENANCE_FIELDS:
            obs_part[field] = _normalize_snapshot_value(remote.get(field))
    # Cloud-only bundle members (altitude, accuracy): recorded when read, so a
    # later cloud change to them is a bundle change.
    for field in LOCATION_CLOUD_ONLY_BUNDLE_FIELDS:
        if field in (remote or {}):
            obs_part[field] = _normalize_snapshot_value(remote.get(field))
    # D3: the content version this baseline acknowledges (sporely-web D1).
    # Pull candidates compare it; a row without it has an unknown version.
    row_version = (remote or {}).get('row_version')
    if row_version is not None and not isinstance(row_version, bool):
        try:
            obs_part['row_version'] = int(row_version)
        except (TypeError, ValueError):
            pass
    payload: dict = {
        'schema_version': _CLOUD_OBSERVATION_SNAPSHOT_SCHEMA_VERSION,
        'observation': obs_part,
    }
    if include_images:
        images_part = []
        filtered_images = [
            dict(row or {})
            for row in (remote_images or [])
            if should_pull_cloud_image_to_desktop(row)
        ]
        for image in sorted(filtered_images, key=lambda row: (int(row.get('sort_order') or 0), str(row.get('id') or ''))):
            images_part.append(image_snapshot_element(image))
        payload['images'] = images_part
    if include_measurements:
        measurements_part = []
        filtered_measurements = [dict(row or {}) for row in (remote_measurements or [])]
        for measurement in sorted(
            filtered_measurements,
            key=lambda row: (
                str(row.get('image_id') or ''),
                str(row.get('id') or ''),
            ),
        ):
            measurements_part.append(measurement_snapshot_element(measurement))
        payload['measurements'] = measurements_part
    # ── Accepted-asymmetry section ────────────────────────────────────────
    # Only include the section when meaningful; older readers ignore it.
    if accepted_asymmetry:
        payload['accepted_asymmetry'] = _normalize_accepted_asymmetry_for_snapshot(
            accepted_asymmetry
        )
    return json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def image_snapshot_element(image: dict) -> dict:
    """One photo's baseline element: the projection the observation snapshot
    stores and the per-row acknowledgement stores (S4), the same for both."""
    image_payload = {
        field: _normalize_snapshot_value(image.get(field))
        for field in _SNAPSHOT_IMG_FIELDS
    }
    image_payload['captured_at'] = _normalize_image_captured_at_for_cloud(
        image.get('captured_at'), local=False
    )
    for field in _SNAPSHOT_IMG_PASSIVE_FIELDS:
        passive_value = _normalize_cloud_media_key(image.get(field))
        if passive_value:
            image_payload[field] = _normalize_snapshot_value(passive_value)
    _record_sync_key(image_payload, image)
    return image_payload


def measurement_snapshot_element(measurement: dict) -> dict:
    """One measurement's baseline element: the projection the observation
    snapshot stores and the per-row acknowledgement stores (S4b)."""
    measurement_payload = {
        field: _normalize_snapshot_value(measurement.get(field))
        for field in _SNAPSHOT_MEAS_FIELDS
    }
    _record_sync_key(measurement_payload, measurement)
    return measurement_payload


def _linked_observation_id_strict(cloud_value: str) -> int:
    """The local observation linked to ``cloud_value`` (0 for none); a
    failed read raises (a baseline is never stored unprotected)."""
    conn = get_connection()
    try:
        row = conn.execute('SELECT id FROM observations WHERE cloud_id = ? LIMIT 1', (cloud_value,)).fetchone()
        conn.commit()
    except sqlite3.OperationalError as exc:
        if 'no such table' not in str(exc):
            raise
        row = None              # a database without observations links none
    finally:
        conn.close()
    return int(row[0]) if row else 0


def _local_measurements_by_cloud_id(observation_id: int) -> dict[str, dict]:
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        rows = [dict(row) for row in conn.execute(
            'SELECT m.*, i.cloud_id AS image_cloud_id FROM spore_measurements m '
            'JOIN images i ON i.id = m.image_id WHERE i.observation_id = ?',
            (int(observation_id),),
        ).fetchall()]
    finally:
        conn.close()
    return {str(row.get('cloud_id') or '').strip(): row for row in rows if str(row.get('cloud_id') or '').strip()}


def _queued_removals(cloud_ids: set[str]) -> set[str]:
    from database.models import get_image_tombstones_by_deleted_cloud_id

    pending = get_image_tombstones_by_deleted_cloud_id(sorted(cloud_ids - {''})) if cloud_ids - {''} else {}
    return {cloud_id for cloud_id, row in pending.items() if not (row or {}).get('delete_synced_at')}


def held_child_rows(cloud_value: str, images: list[dict] | None, measurements: list[dict] | None
                    ) -> tuple[list[dict] | None, list[dict] | None, dict[str, list[str]]]:
    """Split the cloud child rows a bulk snapshot read into the ones it may
    take as their baseline and the held ones (V6: a classified read of a
    unit, never a cloud value the local row does not hold): a linked photo
    or measurement whose local row differs from the cloud read, in content
    or (a photo) order. A held row keeps the baseline it has when the
    snapshot is committed (``observation_sync_state.HELD_CHILDREN_KEY``,
    read in the commit's own transaction, which also holds every row with an
    outstanding operation), or none. Its difference is then classified by
    the next sync against what this desktop last acknowledged."""
    from utils.cloud_sync_impl.measurement_decision import MEASUREMENT_NONE, classify_measurement
    from utils.cloud_sync_impl.photo_decision import NONE, classify_photo

    held: dict[str, list[str]] = {'photo': [], 'measurement': []}
    observation_id = _linked_observation_id_strict(cloud_value)
    if not observation_id:
        return images, measurements, held
    kept_images = None
    if images is not None:
        # A photo whose removal is queued here keeps the baseline it was
        # removed against: a cloud edit since must still read as one.
        queued = _queued_removals({str(row.get('id') or '').strip() for row in images})
        local_by_cloud_id = {
            str(img.get('cloud_id') or '').strip(): dict(img)
            for img in ImageDB.get_images_for_observation(int(observation_id))
            if str(img.get('cloud_id') or '').strip()
        }
        kept_images = []
        for row in images:
            cloud_id = str(row.get('id') or '').strip()
            if cloud_id in queued:
                held['photo'].append(cloud_id)
                continue
            img = local_by_cloud_id.get(cloud_id)
            if img is not None:
                decision = classify_photo(img, row, None)
                if decision.action != NONE or decision.order != NONE:
                    held['photo'].append(cloud_id)
                    continue
            kept_images.append(row)
    kept_measurements = None
    if measurements is not None:
        local_by_cloud_id = _local_measurements_by_cloud_id(observation_id)
        linked_photos = {
            str(img.get('cloud_id') or '').strip()
            for img in ImageDB.get_images_for_observation(int(observation_id))
            if str(img.get('cloud_id') or '').strip()
        }
        kept_measurements = []
        for row in measurements:
            cloud_id = str(row.get('id') or '').strip()
            local = local_by_cloud_id.get(cloud_id)
            if local is None and str(row.get('image_id') or '').strip() in linked_photos:
                # A cloud measurement of a linked photo not imported yet: no
                # baseline until the pull imports it (it would read as known).
                held['measurement'].append(cloud_id)
                continue
            if local is not None and classify_measurement(
                    local, row, None, cloud_image_id=str(local.get('image_cloud_id') or '').strip(),
            ).action != MEASUREMENT_NONE:
                held['measurement'].append(cloud_id)
                continue
            kept_measurements.append(row)
    return kept_images, kept_measurements, held


def with_held_children(snapshot: str, held: dict[str, list[str]]) -> str:
    """``snapshot`` naming the held child rows for the committer."""
    if not any(held.values()):
        return snapshot
    data = json.loads(snapshot)
    data[observation_sync_state.HELD_CHILDREN_KEY] = {kind: sorted(ids) for kind, ids in held.items() if ids}
    return json.dumps(data, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def _record_sync_key(part: dict, row: dict | None) -> None:
    """Record a cloud row's ``sync_key`` in its baseline entry, when it has one.

    The key pairs a baseline row with its local row when the local
    ``cloud_id`` is missing; it is identity, never compared as content. A
    snapshot without the key means the cloud row had none (or predates keys).
    """
    sync_key = _normalize_sync_key_value((row or {}).get('sync_key'))
    if sync_key:
        part['sync_key'] = sync_key


def _normalize_accepted_asymmetry_for_snapshot(raw: dict | None) -> dict:
    """Canonicalize the accepted-asymmetry section for stable serialization.

    Each collection is a list of entries; each entry always carries:

    * ``side``: ``"local_only"`` or ``"cloud_only"``;
    * ``kind``: ``"image"`` or ``"measurement"``;
    * ``local_id`` and ``cloud_id`` (one of them will be null);
    * ``owning_local_image_id`` / ``owning_cloud_image_id`` for measurements;
    * ``fingerprint``: normalized content fingerprint at acceptance time;
    * ``accepted_at``: ISO timestamp (diagnostic only; never a privacy path);
    * ``choice``: ``"keep_local"`` or ``"keep_cloud"``.

    No secrets, tokens, or filesystem paths are stored.
    """
    if not isinstance(raw, dict):
        return {
            'local_only_images': [],
            'cloud_only_images': [],
            'local_only_measurements': [],
            'cloud_only_measurements': [],
        }
    result = {
        'local_only_images': [],
        'cloud_only_images': [],
        'local_only_measurements': [],
        'cloud_only_measurements': [],
    }
    for key in result.keys():
        for entry in raw.get(key) or []:
            if not isinstance(entry, dict):
                continue
            result[key].append(_normalize_accepted_asymmetry_entry(entry))
        # Stable sort so snapshots round-trip byte-for-byte.
        result[key].sort(key=lambda e: (
            str(e.get('local_id') or ''),
            str(e.get('cloud_id') or ''),
        ))
    return result


def _normalize_accepted_asymmetry_entry(entry: dict) -> dict:
    return {
        'side': str(entry.get('side') or ''),
        'kind': str(entry.get('kind') or ''),
        'local_id': _safe_int(entry.get('local_id')) or None,
        'cloud_id': str(entry.get('cloud_id') or '').strip() or None,
        'owning_local_image_id': _safe_int(entry.get('owning_local_image_id')) or None,
        'owning_cloud_image_id': str(entry.get('owning_cloud_image_id') or '').strip() or None,
        'fingerprint': entry.get('fingerprint') if isinstance(entry.get('fingerprint'), dict) else {},
        'accepted_at': str(entry.get('accepted_at') or '').strip() or None,
        'choice': str(entry.get('choice') or '').strip() or None,
    }


def kept_only_on_this_device(obs_cloud_id: str) -> tuple[set[int], set[int]]:
    """The local photo and measurement ids the user chose to keep only on
    this device ("Keep only on this device", the baseline's accepted
    asymmetry): the ordinary push never uploads or creates them."""
    asymmetry = _parse_cloud_observation_snapshot(
        _load_cloud_observation_snapshot(str(obs_cloud_id or '').strip())).get('accepted_asymmetry') or {}
    def ids(key: str) -> set[int]:
        return {_safe_int(entry.get('local_id')) for entry in asymmetry.get(key) or []
                if isinstance(entry, dict) and _safe_int(entry.get('local_id')) > 0}
    return ids('local_only_images'), ids('local_only_measurements')


def _normalized_snapshot_text(snapshot: str | None) -> str:
    text = str(snapshot or '').strip()
    if not text:
        return ''
    parsed = _parse_cloud_observation_snapshot(text)
    if not parsed:
        return text
    return json.dumps(parsed, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def _load_cloud_observation_snapshot(cloud_id: str) -> str:
    """The baseline of the observation linked to ``cloud_id`` (B2: the
    ``observation_sync_baselines`` row stored for that link)."""
    conn = get_connection()
    try:
        raw = observation_sync_state.load_baseline(conn.cursor(), cloud_id)
        conn.commit()  # a first use may have created the state (self-healing)
    finally:
        conn.close()
    return _normalized_snapshot_text(raw)


def _store_cloud_observation_snapshot(cloud_id: str, snapshot: str) -> None:
    """Seed a baseline without a sync result: tests and the repair script.

    Sync paths never call this: their baselines are written only by
    ``commit_sync_result``, guarded and together with the row's state
    (``tests/test_cloud_sync_b2_state.py`` checks production code).
    """
    cloud_value = str(cloud_id or '').strip()
    if not cloud_value:
        return
    conn = get_connection()
    try:
        cursor = conn.cursor()
        row = observation_sync_state.linked_observation(cursor, cloud_value)
        observation_sync_state.write_baseline(
            cursor,
            int(row[0]) if row is not None else None,
            cloud_value,
            _normalized_snapshot_text(snapshot),
            int(row[1] or 0) if row is not None else 0,
        )
        conn.commit()
    finally:
        conn.close()


def _clear_cloud_observation_snapshot(cloud_id: str) -> None:
    """Delete the baseline stored for ``cloud_id`` (tests and the repair script)."""
    cloud_value = str(cloud_id or '').strip()
    if not cloud_value:
        return
    conn = get_connection()
    try:
        observation_sync_state.write_baseline(conn.cursor(), None, cloud_value, '', 0)
        conn.commit()
    finally:
        conn.close()


def _local_observation_id_by_cloud_id(cloud_id: str) -> int:
    """Resolve local observation id from cloud id via SQL, best-effort."""
    text = str(cloud_id or '').strip()
    if not text:
        return 0
    try:
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            "SELECT id FROM observations WHERE cloud_id = ? LIMIT 1",
            (text,),
        )
        row = cursor.fetchone()
        if row:
            return int(row[0])
    except Exception:
        return 0
    return 0


# Child rows (images, measurements) linked without a write in this push are
# judged on the row the adoption fetched. That row, not a later read, is their
# baseline: an edit made elsewhere after the adoption GET stays a remote change.
_JUDGED_CHILD_ROWS_ATTR = '_judged_child_rows'


def remember_judged_child_row(client, table: str, row: dict) -> None:
    rows = getattr(client, _JUDGED_CHILD_ROWS_ATTR, None)
    if not isinstance(rows, dict):
        rows = {}
        setattr(client, _JUDGED_CHILD_ROWS_ATTR, rows)
    cloud_id = str((row or {}).get('id') or '').strip()
    if cloud_id:
        rows[(str(table), cloud_id)] = dict(row)


def forget_judged_child_rows(client) -> None:
    """Drop judged rows a push did not store; they never outlive the push."""
    if isinstance(getattr(client, _JUDGED_CHILD_ROWS_ATTR, None), dict):
        setattr(client, _JUDGED_CHILD_ROWS_ATTR, {})


_JUDGED_CHILD_PARENT_COLUMNS = {
    'observation_images': 'observation_id',
    'spore_measurements': 'image_id',
}


def _with_judged_child_rows(
    client, table: str, rows: list[dict], parent_ids: set[str],
) -> list[dict]:
    """``rows`` with each judged child of ``parent_ids`` as its judged row, once.

    A judged child missing from the later read (deleted or purged since the
    adoption read) is kept as judged, so its removal stays a remote change.
    """
    judged = getattr(client, _JUDGED_CHILD_ROWS_ATTR, None)
    if not isinstance(judged, dict) or not judged:
        return rows
    result = []
    for row in rows:
        key = (str(table), str((row or {}).get('id') or '').strip())
        result.append(dict(judged.pop(key)) if key in judged else row)
    parent_column = _JUDGED_CHILD_PARENT_COLUMNS[str(table)]
    for key in [key for key in judged if key[0] == str(table)]:
        if str(judged[key].get(parent_column) or '').strip() in parent_ids:
            result.append(dict(judged.pop(key)))
    return result


def _store_remote_snapshot(
    client: "SporelyCloudClient",
    cloud_id: str,
    remote: dict | None = None,
    remote_images: list[dict] | None = None,
    remote_measurements: list[dict] | None = None,
    *,
    include_images: bool = True,
    include_measurements: bool = True,
    accepted_asymmetry: dict | None = None,
    before_store_images=None,
    withhold_image_ids: set[str] | frozenset[str] = frozenset(),
    keep_previous_observation_keys: set[str] | frozenset[str] = frozenset(),
    keep_observation_section: bool = False,
    commit=None,
):
    """Store the observation's baseline from the current cloud rows.

    ``commit(snapshot)`` stores it (B2): sync paths pass a call of
    ``commit_sync_result`` that writes the baseline together with the row's
    state, guarded by what the sync read, and its result is returned. With
    no ``commit`` (tests seeding a baseline) it is stored unguarded.

    ``withhold_image_ids`` names cloud images whose difference from the local
    row is still undecided (no baseline row, no explicit choice): they get no
    baseline row, so every later push and pull still treats them as
    unreviewed instead of reading the cloud copy as the agreed state.

    ``keep_previous_observation_keys`` names snapshot observation keys of
    units an acknowledgement did not settle (D0 §7.3: a unit kept at its
    previous value): they keep the previous baseline's value, or stay
    unrecorded when it had none. Only ``acknowledge`` passes it, unit whole.

    ``keep_observation_section`` stores the previous baseline's observation
    section verbatim: for a caller whose ``remote`` is that section itself
    (media materialized from cached snapshot data), which a rebuild through
    the live-row field list would lose keys of (the identity key, the
    explicit-guess marker).
    """
    cloud_value = str(cloud_id or '').strip()
    if not cloud_value:
        return None
    remote_obs = remote or client.get_observation(cloud_value)
    if not remote_obs:
        return None
    profiler = _cloud_sync_current_profiler()
    if profiler is not None:
        try:
            profiler.record_store_remote_snapshot_fetch(images=include_images and remote_images is None)
            profiler.record_store_remote_snapshot_fetch(
                measurements=include_measurements and remote_measurements is None
            )
        except Exception:
            pass
    if include_images:
        images = (
            [dict(row or {}) for row in (remote_images or [])]
            if remote_images is not None
            else [dict(row or {}) for row in (client.pull_image_metadata(cloud_value) or [])]
        )
    else:
        images = []
    images = (
        _with_judged_child_rows(client, 'observation_images', images, {cloud_value})
        if include_images else images
    )
    if before_store_images is not None and include_images:
        # The caller updates local rows from the rows this baseline records,
        # before the baseline is written.
        before_store_images(images)
    if include_measurements:
        if remote_measurements is not None:
            measurements = [dict(row or {}) for row in remote_measurements]
        else:
            measurements = list(_pull_remote_measurements_for_images(
                client,
                [str(row.get('id') or '').strip() for row in images if str(row.get('id') or '').strip()],
            ))
        measurements = _with_judged_child_rows(
            client, 'spore_measurements', measurements,
            {str(row.get('id') or '').strip() for row in images if str(row.get('id') or '').strip()},
        )
    else:
        measurements = []
    # ── B3 + final Fix 2: reconcile accepted-asymmetry on every schema-2
    # snapshot write.  Ordinary sync callers do NOT supply
    # ``accepted_asymmetry`` — they invoke this helper to persist a fresh
    # baseline.  We must never create new acceptance in that path, but we
    # MUST prune existing entries whose stable identity is no longer one-sided
    # or no longer exists.  Only the plan resolver passes a non-None
    # ``accepted_asymmetry`` (containing new / replacement entries) — those
    # additions come from ``_reconcile_accepted_asymmetry`` upstream and are
    # respected verbatim here.
    previous = _parse_cloud_observation_snapshot(
        _load_cloud_observation_snapshot(cloud_value)
    )
    prev_asym = previous.get('accepted_asymmetry')
    additions_from_caller = accepted_asymmetry if isinstance(accepted_asymmetry, dict) else None
    partial_snapshot = not (include_images and include_measurements)
    if partial_snapshot and additions_from_caller is None:
        # Child rows were not read: pruning against an empty set would drop
        # every cloud-side acceptance, so the previous section is kept as is.
        accepted_asymmetry = prev_asym if isinstance(prev_asym, dict) else None
    elif additions_from_caller is not None or isinstance(prev_asym, dict):
        # Best-effort resolve local observation id from cloud id so we can
        # apply local-side pruning rules (row deleted / relinked).  If we
        # cannot resolve it, we degrade gracefully to remote-only pruning.
        # (A failed lookup raises: it is no evidence that kept rows are gone.)
        local_observation_id = _linked_observation_id_strict(cloud_value)
        current_local_images: list[dict] = []
        current_local_measurements: list[dict] = []
        if local_observation_id:
            # A failed read is no evidence that a kept row is gone: it
            # propagates, and the baseline (with its keep-only choices) is
            # not replaced by this write.
            current_local_images = ImageDB.get_images_for_observation(int(local_observation_id))
            current_local_measurements = MeasurementDB.get_measurements_for_observation(
                int(local_observation_id)
            )
        # Determine matched IDs (counterpart appearance): a local cloud_id
        # link or a shared sync_key, never a cloud desktop_id.
        matched_local_image_ids, matched_cloud_image_ids = _counterpart_ids(
            current_local_images, images,
        )
        matched_local_measurement_ids, matched_cloud_measurement_ids = _counterpart_ids(
            current_local_measurements, measurements,
        )
        # Ordinary sync path: additions_from_caller is None → we only prune.
        # Plan-resolver path: additions_from_caller carries new entries → they
        # are added on top of the pruned survivors.
        new_entries_source = additions_from_caller if additions_from_caller is not None else {
            'local_only_images': [],
            'cloud_only_images': [],
            'local_only_measurements': [],
            'cloud_only_measurements': [],
        }
        reconciled = _reconcile_accepted_asymmetry(
            prev_asym, new_entries_source,
            plan_items=[],  # ordinary sync has no plan; overrides come from additions_from_caller only
            current_local_images=current_local_images,
            current_remote_images=images,
            current_local_measurements=current_local_measurements,
            current_remote_measurements=measurements,
            matched_local_image_ids=matched_local_image_ids,
            matched_cloud_image_ids=matched_cloud_image_ids,
            matched_local_measurement_ids=matched_local_measurement_ids,
            matched_cloud_measurement_ids=matched_cloud_measurement_ids,
        )
        # If reconciliation produced nothing meaningful, drop the section
        # entirely (empty dict) so the snapshot stays lean.
        if any(reconciled.get(key) for key in (
            'local_only_images', 'cloud_only_images',
            'local_only_measurements', 'cloud_only_measurements',
        )):
            accepted_asymmetry = reconciled
        else:
            accepted_asymmetry = None
    withheld = {str(image_id or '').strip() for image_id in (withhold_image_ids or ())} - {''}
    stored_images = [
        row for row in images if str(row.get('id') or '').strip() not in withheld
    ] if withheld else images
    stored_images, measurements, held = held_child_rows(
        cloud_value, stored_images if include_images else None, measurements if include_measurements else None,
    )
    stored_images = stored_images or []
    measurements = measurements or []
    snapshot = _cloud_observation_snapshot(
        remote_obs,
        stored_images if include_images else None,
        measurements if include_measurements else None,
        include_images=include_images,
        include_measurements=include_measurements,
        accepted_asymmetry=accepted_asymmetry,
    )
    previous_observation = previous.get('observation') if isinstance(previous, dict) else None
    kept_section = bool(
        keep_observation_section and isinstance(previous_observation, dict) and previous_observation
    )
    if kept_section:
        data = json.loads(snapshot)
        data['observation'] = dict(previous_observation)
        snapshot = json.dumps(data, ensure_ascii=True, sort_keys=True, separators=(',', ':'))
    withheld_fields = {str(field or '').strip() for field in (keep_previous_observation_keys or ())} - {''}
    if withheld_fields and not kept_section:
        snapshot = _with_previous_observation_fields(snapshot, previous, withheld_fields)
    if partial_snapshot:
        snapshot = _with_previous_child_baseline(
            snapshot,
            _load_cloud_observation_snapshot(cloud_value),
            keep_images=not include_images,
            keep_measurements=not include_measurements,
        )
    snapshot = with_held_children(snapshot, held)
    if commit is not None:
        return commit(snapshot)
    _store_cloud_observation_snapshot(cloud_value, snapshot)
    return None


_GUESS_NAME_FIELDS = frozenset(('genus', 'species', 'species_guess'))


def _guess_meaning(observation: dict):
    """What a snapshot observation's ``species_guess`` means: ``None`` when
    it only repeats that observation's own name (unless marked explicit)."""
    return _normalize_snapshot_value(
        _baseline_observation_compare_payload(observation).get('species_guess')
    )


def _with_previous_observation_fields(snapshot: str, previous: dict, fields: set[str]) -> str:
    """``snapshot`` with ``fields`` of its observation part taken from the
    parsed ``previous`` snapshot (removed where that one did not record them).

    A guess equal to the name it is stored with reads as "no guess"
    (`_baseline_observation_compare_payload`). When the guess and the name
    come from different snapshots, the guess keeps what it meant against its
    own name, and a guess that equals the final name is marked explicit.
    """
    data = json.loads(snapshot)
    observation = dict(data.get('observation') or {})
    previous_observation = previous.get('observation') if isinstance(previous, dict) else None
    previous_observation = previous_observation if isinstance(previous_observation, dict) else {}
    mixes_name_and_guess = bool(fields & _GUESS_NAME_FIELDS)
    guess_source = previous_observation if 'species_guess' in fields else observation
    guess_recorded = 'species_guess' in guess_source
    meaning = _guess_meaning(guess_source) if mixes_name_and_guess and guess_recorded else None
    for field in fields:
        if field in previous_observation:
            observation[field] = previous_observation[field]
        else:
            observation.pop(field, None)
    observation.pop(EXPLICIT_GUESS_SNAPSHOT_KEY, None)
    if mixes_name_and_guess and guess_recorded:
        observation['species_guess'] = meaning
        genus = str(observation.get('genus') or '').strip()
        species = str(observation.get('species') or '').strip()
        if meaning and genus and species and str(meaning).strip() == f'{genus} {species}':
            observation[EXPLICIT_GUESS_SNAPSHOT_KEY] = True
    data['observation'] = observation
    return json.dumps(data, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


def _with_previous_child_baseline(
    snapshot: str,
    previous_snapshot: str | None,
    *,
    keep_images: bool,
    keep_measurements: bool,
) -> str:
    """Carry the previous baseline's child rows into an observation-only write.

    A snapshot stored without images or measurements (the child rows were not
    re-read, or local media changes are still pending) must not erase the
    child baseline: with no image rows every cloud image reads as "added"
    and the next pull re-applies cloud images over linked local rows.
    """
    try:
        previous = json.loads(str(previous_snapshot or '').strip() or '{}')
    except Exception:
        return snapshot
    if not isinstance(previous, dict):
        return snapshot
    payload = json.loads(snapshot)
    for key, keep in (('images', keep_images), ('measurements', keep_measurements)):
        if keep and isinstance(previous.get(key), list):
            payload[key] = previous[key]
    return json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(',', ':'))
