"""The snapshot baseline: codec, settings load/store/clear, and storing the
remote snapshot after sync.

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S4 of the cloud-sync extraction.
"""

from __future__ import annotations

import json
import sqlite3

from database import observation_sync_state
from database.schema import get_connection

from utils.cloud_sync_impl.common import (
    _normalize_cloud_media_key,
    _safe_int,
)
from utils.cloud_sync_impl.image_policy import should_pull_cloud_image_to_desktop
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
    A linked observation's child arrays seed its child baselines, one per
    child row (each at the ``row_version`` it carries; a part given replaces
    that kind's rows).

    Sync paths never call this: their baselines are written only by
    ``commit_sync_result`` and, per child row, the child committer, guarded
    and together with the row's state (``tests/test_cloud_sync_b2_state.py``
    checks production code).
    """
    cloud_value = str(cloud_id or '').strip()
    if not cloud_value:
        return
    conn = get_connection()
    try:
        cursor = conn.cursor()
        row = observation_sync_state.linked_observation(cursor, cloud_value)
        if row is not None:
            document = _parse_cloud_observation_snapshot(snapshot)
            for part, kind in observation_sync_state.CHILD_PARTS.items():
                if isinstance(document.get(part), list):
                    # A seeded part is the whole set of its rows' baselines.
                    cursor.execute('DELETE FROM child_sync_baselines WHERE observation_id = ? AND kind = ?',
                                   (int(row[0]), kind))
                for element in document.get(part) or []:
                    child = str((element or {}).get('id') or '').strip()
                    if not child:
                        continue
                    version = element.get('row_version')
                    observation_sync_state.write_child_baseline(
                        cursor, kind=kind, cloud_id=child, observation_id=int(row[0]),
                        link_generation=int(row[1] or 0), local_id=None,
                        row_version=version if isinstance(version, int) and not isinstance(version, bool) else None,
                        snapshot=dict(element),
                    )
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


def _store_remote_snapshot(
    client,
    cloud_id: str,
    remote: dict | None = None,
    *,
    keep_previous_observation_keys: set[str] | frozenset[str] = frozenset(),
    keep_observation_section: bool = False,
    commit=None,
):
    """Store the observation's own baseline (its section and the accepted
    asymmetry): child rows are never baselined here (R2a: one row at a time,
    ``child_reconcile``).

    ``commit(snapshot)`` stores it (B2): sync paths pass a call of
    ``commit_sync_result`` that writes the baseline together with the row's
    state, guarded by what the sync read, and its result is returned. With
    no ``commit`` (tests seeding a baseline) it is stored unguarded.

    ``keep_previous_observation_keys`` names snapshot observation keys of
    units an acknowledgement did not settle (D0 §7.3: a unit kept at its
    previous value): they keep the previous baseline's value, or stay
    unrecorded when it had none. Only ``acknowledge`` passes it, unit whole.

    ``keep_observation_section`` stores the previous baseline's observation
    section verbatim: for a caller whose ``remote`` is that section itself,
    which a rebuild through the live-row field list would lose keys of (the
    identity key, the explicit-guess marker).

    The accepted asymmetry ("keep only on this device / in the cloud") is
    carried over; an entry of a local row that no longer exists, or that is
    linked now, is dropped (a row moved to another observation keeps it:
    owner decision 2026-12-21)."""
    cloud_value = str(cloud_id or '').strip()
    if not cloud_value:
        return None
    remote_obs = remote or client.get_observation(cloud_value)
    if not remote_obs:
        return None
    previous = _parse_cloud_observation_snapshot(_load_cloud_observation_snapshot(cloud_value))
    prev_asym = previous.get('accepted_asymmetry')
    snapshot = _cloud_observation_snapshot(
        remote_obs, None, None, include_images=False, include_measurements=False,
        accepted_asymmetry=_prune_local_keep_entries(prev_asym) if isinstance(prev_asym, dict) else None,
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
    if commit is not None:
        return commit(snapshot)
    _store_cloud_observation_snapshot(cloud_value, snapshot)
    return None


def _prune_local_keep_entries(asymmetry: dict) -> dict | None:
    """``asymmetry`` without the keep-only entries of local rows that are
    gone or linked now (a failed read propagates: no evidence)."""
    result = {key: list(value or []) for key, value in asymmetry.items() if isinstance(value, list)}
    for key, table in (('local_only_images', 'images'), ('local_only_measurements', 'spore_measurements')):
        entries = [entry for entry in result.get(key) or [] if isinstance(entry, dict)]
        ids = [_safe_int(entry.get('local_id')) for entry in entries if _safe_int(entry.get('local_id')) > 0]
        unlinked: set[int] = set()
        if ids:
            conn = get_connection()
            try:
                rows = conn.execute(
                    f"SELECT id FROM {table} WHERE TRIM(COALESCE(cloud_id, '')) = '' "
                    f"AND id IN ({', '.join('?' for _ in ids)})", ids).fetchall()
                conn.commit()
            finally:
                conn.close()
            unlinked = {int(row[0]) for row in rows}
        result[key] = [entry for entry in entries if _safe_int(entry.get('local_id')) in unlinked]
    if not any(result.get(key) for key in result):
        return None
    return result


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
