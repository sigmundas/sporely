"""One version-checked save per observation (sync-integrity D3).

The desktop's write path for a linked observation's own fields: classify by
unit, persist an attempt, send one ``save_observation``, and acknowledge the
answer in one guarded local transaction. Normative text:
``docs/plans/active/2026-12-14-d0-save-observation-contract.md`` §3.4
(retries), §3.6 (recovery), §4 (identity), §5 (location), §7.2 (the attempt
record) and §7.3 (acknowledgement); ``docs/plans/active/2026-12-14-sync-
integrity-audit.md`` §7.3.

- **Units.** The field classifier (``_analyze_observation_field_changes``,
  kept as the three-way core) is lifted to the D0 units of the C1 registry.
  A unit is sent whole; a unit changed on both sides is a conflict even when
  its fields differ (I5).
- **The attempt** (``observation_sync_baselines.attempt``) is written before
  dispatch: mutation id, request, expected version, the classification's
  revision and link generation, the read remote row, each unit's decision
  and the captured local projection. One per observation.
- **Dispatch** sends the identical request (same id) up to four times for a
  transport failure or a transaction abort. A clean 429 records the
  next-eligible time; a ``save_budget`` 429 pauses every save of the owner
  (persisted, D0 §3.4). An attempt whose outcome is unknown is never sent
  again: the next sync settles it (``settle_save_attempt``).
- **Acknowledgement** (D0 §7.3). ``A`` is the answer's row (a live
  ``updated``/``no_change``), the receipt's acknowledged image (a replay of
  ``updated``) or the read remote row (a replay of ``no_change``). A unit
  the user edited since the classification keeps its local value and its
  intent: a sent unit's baseline still becomes ``A`` (the local edit then
  reads as a local change against it); a cloud unit is not applied and its
  baseline keeps the previous value. The rest of the row takes ``A``.
  Baseline, local values, the retired intents and the consumed attempt are
  one ``commit_sync_result`` transaction.
"""

from __future__ import annotations

import contextlib
import json
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from database import observation_sync_state as state
from database.schema import get_connection
from utils.taxon_identity import SPORELY_SOURCE_SYSTEM, STATE_EXTERNAL_UNRESOLVED, TaxonIdentity

from utils.cloud_sync_impl import observation_save as wire
from utils.cloud_sync_impl.errors import CloudSyncError, CloudWriteRejectedError
from utils.cloud_sync_impl.observation_identity import (  # the create comparator shares them
    _requested_identity_columns,
    _text_or_none,
    build_identity_operation,
)
from utils.cloud_sync_impl.reconciliation.fields import (
    BUNDLE_AI_SELECTION,
    BUNDLE_ASSESSMENT,
    BUNDLE_GEOGRAPHY,
    BUNDLE_IDENTITY,
    BUNDLE_POINT,
    FIELDS_BY_NAME,
    OBSERVATION_FIELDS,
    PRESERVE_ONLY,
    SCALAR_INPUT_COLUMNS,
    TAXON_IDENTITY_FIELD,
)
from utils.cloud_sync_impl.sync_commit import (
    SyncGuard,
    commit_sync_result,
    discard_save_attempt,
    record_save_attempt,
    in_resolution_scope,
    attempt_shown_reviews,
    children_locked,
    outside_resolution_scope,
    shown_reviews,
    resolution_scope,
    sends_reviewed_unit,
    update_save_attempt,
)

# Decisions (D0 §7.2).
DECISION_SEND = 'send'
DECISION_APPLY_REMOTE = 'apply_remote'
DECISION_SHARED_SAME = 'shared_same'
DECISION_UNCHANGED = 'unchanged'
DECISION_CONFLICT = 'conflict'
DECISION_WITHHELD = 'withheld'

#: Deliveries of one request (the first and three resends, D0 §3.4).
MAX_DELIVERIES = 4
#: The attempt deadline (D0 §6): an older attempt is settled, never resent.
ATTEMPT_DEADLINE = timedelta(days=25)

# Attempt states.
STATE_RECORDED = 'recorded'     # written; its delivery may be in flight
STATE_WAITING = 'waiting'       # answered by a clean 429: safe to resend later
STATE_RECOVERY = 'recovery'     # outcome unknown: settle only

_AI_FIELDS = tuple(f.name for f in OBSERVATION_FIELDS if f.bundle == BUNDLE_AI_SELECTION)
_ASSESSMENT_FIELDS = ('red_list_category', 'red_list_categories_json')
_NAME_FIELDS = ('genus', 'species', 'common_name')
_POINT_FIELDS = ('gps_latitude', 'gps_longitude', 'location_source', 'location_status')


# Facade helpers this owner may not import (the import-direction rule):
# installed by ``utils.cloud_sync`` at import time.
_FACADE_HOOKS: dict = {}


def install_facade_hooks(**hooks) -> None:
    """``apply_remote_fields(local_id, remote, *, fields, cursor)``: the
    pull's sync-owned field apply; ``sleep_backoff(delivery)``: the transport
    backoff between deliveries."""
    _FACADE_HOOKS.update(hooks)


def _now() -> datetime:
    """The scheduler's clock (a test seam)."""
    return datetime.now(timezone.utc)


def _parse_time(value) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


# ── Units ────────────────────────────────────────────────────────────────

def field_unit(name: str) -> str | None:
    """The D0 unit a classified field belongs to; ``None`` for a field that
    is never decided as a unit value (preserve-only ``region_id``, the derived
    ``species_guess``)."""
    if name == TAXON_IDENTITY_FIELD:
        return BUNDLE_IDENTITY
    if name == 'species_guess':
        return None
    entry = FIELDS_BY_NAME.get('visibility' if name == 'sharing_scope' else name)
    if entry is None or entry.ownership == PRESERVE_ONLY:
        return None
    return entry.unit


_field_unit = field_unit


def unit_local_columns(unit: str) -> tuple[str, ...]:
    """The local columns of a unit's projection (compared exactly)."""
    if unit == BUNDLE_IDENTITY:
        return tuple(state.UNIT_COLUMNS['identity'])
    if unit == BUNDLE_POINT:
        return _POINT_FIELDS
    columns = []
    for entry in OBSERVATION_FIELDS:
        if entry.unit == unit and entry.local_column and entry.ownership != PRESERVE_ONLY:
            columns.append(entry.local_column)
    return tuple(dict.fromkeys(columns))


def unit_fields(unit: str) -> tuple[str, ...]:
    """The classifier's field names of a unit (what the pull's apply takes)."""
    if unit == BUNDLE_IDENTITY:
        return (*_NAME_FIELDS, 'species_guess', TAXON_IDENTITY_FIELD)
    if unit == BUNDLE_POINT:
        return _POINT_FIELDS
    return tuple(
        entry.name for entry in OBSERVATION_FIELDS
        if entry.unit == unit and entry.cloud_column and entry.ownership != PRESERVE_ONLY
        and entry.classify is not None
    )


def _b2_units(units) -> set[str]:
    """The B2 intent-store names of registry units (their local columns)."""
    names: set[str] = set()
    for unit in units or ():
        for column in unit_local_columns(unit):
            b2 = state.unit_for_column(column)
            if b2:
                names.add(b2)
    return names


def _all_units() -> set[str]:
    """Every D0 unit the classifier decides."""
    units = {BUNDLE_IDENTITY, BUNDLE_POINT}
    for entry in OBSERVATION_FIELDS:
        unit = field_unit(entry.name)
        if unit is not None:
            units.add(unit)
    return units


def _b2_review_units(units) -> set[str]:
    """Review rows for ``units``: registry units by their B2 names; any
    other name (the plan's ``images``) as it is."""
    names: set[str] = set()
    for unit in units or ():
        names |= _b2_units({unit}) or {str(unit)}
    return names


@dataclass(frozen=True)
class Classification:
    decisions: dict[str, str]
    field_changes: dict

    def units(self, decision: str) -> set[str]:
        return {unit for unit, value in self.decisions.items() if value == decision}

    @property
    def conflicts(self) -> set[str]:
        return self.units(DECISION_CONFLICT)


def _bucket_decision(seen: set[str]) -> str:
    if DECISION_CONFLICT in seen or {DECISION_SEND, DECISION_APPLY_REMOTE} <= seen:
        return DECISION_CONFLICT
    if DECISION_SEND in seen:
        return DECISION_SEND
    if DECISION_APPLY_REMOTE in seen:
        return DECISION_APPLY_REMOTE
    return DECISION_SHARED_SAME


def classify_units(field_changes: dict) -> Classification:
    """Lift the field classification to D0 units (a unit is decided whole)."""
    buckets: dict[str, set[str]] = {}
    for key, decision in (
        ('conflict_fields', DECISION_CONFLICT), ('local_only_fields', DECISION_SEND),
        ('remote_only_fields', DECISION_APPLY_REMOTE), ('shared_same_fields', DECISION_SHARED_SAME),
    ):
        for name in field_changes.get(key) or ():
            unit = field_unit(str(name))
            if unit is not None:
                buckets.setdefault(unit, set()).add(decision)
    decisions: dict[str, str] = {}
    for unit, seen in buckets.items():
        decisions[unit] = _bucket_decision(seen)
    # An unknown local country at a point the desktop did not move is no
    # edit of the geography: the cloud's country for that point is taken,
    # never cleared (the pre-D3 PATCH omitted it; an offline save or the
    # observation-917 dialog leaves the local country NULL).
    local_payload = field_changes.get('local_payload') or {}
    if decisions.get(BUNDLE_GEOGRAPHY) in {DECISION_SEND, DECISION_CONFLICT} \
            and decisions.get(BUNDLE_POINT) not in {DECISION_SEND, DECISION_CONFLICT} \
            and 'country_code' in local_payload and not local_payload.get('country_code'):
        decisions[BUNDLE_GEOGRAPHY] = DECISION_APPLY_REMOTE
    # A dependent decided for a dependency the cloud changed is a conflict
    # (D0 §5.3, intent spec §3.1 rule 3.1): a country for a point the web
    # moved, an assessment for a taxon the web replaced.
    for dependent, dependency in ((BUNDLE_GEOGRAPHY, BUNDLE_POINT), (BUNDLE_ASSESSMENT, BUNDLE_IDENTITY)):
        if decisions.get(dependent) == DECISION_SEND and decisions.get(dependency) in {
            DECISION_APPLY_REMOTE, DECISION_CONFLICT,
        }:
            decisions[dependent] = DECISION_CONFLICT
    return Classification(decisions, field_changes)


# ── The request ──────────────────────────────────────────────────────────

def _identity_columns_of(row: dict) -> dict:
    return {
        'genus': row.get('genus'), 'species': row.get('species'), 'common_name': row.get('common_name'),
        'selected_sporely_taxon_id': row.get('selected_sporely_taxon_id'),
        'taxon_identity_state': row.get('taxon_identity_state'),
        'taxon_identity_source_system': row.get('taxon_identity_source_system'),
        'taxon_identity_namespace': row.get('taxon_identity_namespace'),
        'taxon_identity_external_id': row.get('taxon_identity_external_id'),
        'taxon_identity_raw_external_id': row.get('taxon_identity_raw_external_id'),
    }


def _cloud_holds_concept(remote: dict) -> bool:
    return remote.get('selected_sporely_taxon_id') is not None or bool(
        _text_or_none(remote.get('taxon_identity_state'))
    )


def _restates_cloud_concept(operation: dict, remote: dict) -> bool:
    """A local Sporely-namespace tuple naming exactly the cloud's concept."""
    provider = operation.get('provider') or {}
    return bool(
        operation.get('action') == 'set_external_unresolved'
        and provider.get('source_system') == SPORELY_SOURCE_SYSTEM
        and provider.get('namespace') == 'sporely_taxon_id'
        and remote.get('selected_sporely_taxon_id') is not None
        and str(provider.get('external_id') or '').strip() == str(remote.get('selected_sporely_taxon_id'))
    )


def identity_clear_allowed(local: dict, remote: dict, baseline_obs: dict | None) -> bool:
    """Whether a ``clear`` may drop a concept the cloud holds (the explicit
    clear rule of sync-integrity follow-up 4, ``_maybe_clear_stale_cloud_
    identity``): the baseline proves this desktop last synced a Sporely
    selection, and the committed name changed since. The version check
    supplies the rule's last condition (the cloud still holds the base).
    Without a concept in the cloud a ``clear`` is a plain name change."""
    from utils.cloud_sync_impl.reconciliation.identity import (
        _IDENTITY_BASELINE_UNKNOWN,
        _baseline_identity_key,
        _identification_key,
    )

    if not _cloud_holds_concept(remote):
        return True
    if baseline_obs is None:
        return False
    baseline_key = _baseline_identity_key(baseline_obs)
    if baseline_key is _IDENTITY_BASELINE_UNKNOWN or not str(baseline_key).startswith('sporely:'):
        return False
    return _identification_key(local) != _identification_key(dict(baseline_obs))


def _same_identity(requested: dict, remote: dict) -> bool:
    current = _identity_columns_of(remote)
    for key, value in requested.items():
        other = current.get(key)
        if key == 'selected_sporely_taxon_id':
            try:
                value = int(value) if value is not None else None
                other = int(other) if other is not None else None
            except (TypeError, ValueError):
                return False
        if value != other:
            return False
    return True


def _remote_provider_tuple(remote: dict) -> dict | None:
    columns = ('taxon_identity_source_system', 'taxon_identity_namespace',
               'taxon_identity_external_id', 'taxon_identity_raw_external_id')
    if not any(_text_or_none(remote.get(column)) for column in columns):
        return None
    return {
        'source_system': remote.get('taxon_identity_source_system'),
        'namespace': remote.get('taxon_identity_namespace'),
        'external_id': remote.get('taxon_identity_external_id'),
        'raw_external_id': remote.get('taxon_identity_raw_external_id'),
    }


def _same_taxon(requested: dict, remote: dict) -> bool:
    """Whether a requested identity names the cloud's taxon: the same
    concept, or without one the same provider tuple and the same name up to
    case and spacing."""
    def name(value) -> str:
        return ' '.join(str(value or '').split()).casefold()

    current = _identity_columns_of(remote)
    concept = requested.get('selected_sporely_taxon_id')
    if concept is not None:
        # The same concept is the same taxon, whatever its names or provider
        # tuple (an enrichment or a name edit, D0 §4.2): its assessment holds.
        return _same_identity({'selected_sporely_taxon_id': concept}, remote)
    for key, value in requested.items():
        if key in _NAME_FIELDS:
            if name(value) != name(current.get(key)):
                return False
        elif not _same_identity({key: value}, remote):
            return False
    return True


def _number(value):
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def build_location_operation(local: dict, remote: dict, units: set[str]) -> dict | None:
    """``p_location`` for the sent point and geography units (D0 §5).

    A sent point is ``set_point`` with the desktop's NULL altitude and
    accuracy and its pair when the pair is writable for the new coordinates
    (else no pair: the server's invalidation result). A country sent without
    its point is bound to the cloud's exact point (``annotate_point``), or
    sent with a no-point ``set_point`` when the cloud has none, carrying the
    cloud's recorded no-location pair.
    """
    from utils.cloud_sync_impl.reconciliation.location_provenance import location_pair_is_writable
    from database.reverse_location_lookup import normalize_country_code

    if BUNDLE_POINT in units:
        latitude, longitude = _number(local.get('gps_latitude')), _number(local.get('gps_longitude'))
        if latitude is None or longitude is None:
            latitude = longitude = None
        source, status = local.get('location_source'), local.get('location_status')
        if not (source and status and location_pair_is_writable(source, status, latitude, longitude)):
            source = status = None
        operation = {
            'op': 'set_point', 'latitude': latitude, 'longitude': longitude,
            'altitude': None, 'accuracy': None, 'source': source, 'status': status,
        }
        if BUNDLE_GEOGRAPHY in units:
            operation['country_code'] = normalize_country_code(local.get('country_code'))
        return operation
    if BUNDLE_GEOGRAPHY in units:
        country = normalize_country_code(local.get('country_code'))
        latitude, longitude = _number(remote.get('gps_latitude')), _number(remote.get('gps_longitude'))
        if latitude is None or longitude is None:
            # A no-point ``set_point`` writes the pair it carries: it restates
            # the cloud's recorded no-location outcome (``none``/``denied``,
            # ``none``/``skipped``), which a country edit never changes. The
            # version check keeps it the pair the classification read.
            source, status = remote.get('location_source'), remote.get('location_status')
            if not (source and status and location_pair_is_writable(source, status, None, None)):
                source = status = None
            return {
                'op': 'set_point', 'latitude': None, 'longitude': None, 'altitude': None,
                'accuracy': None, 'source': source, 'status': status, 'country_code': country,
            }
        return {'op': 'annotate_point', 'at': {'latitude': latitude, 'longitude': longitude},
                'country_code': country}
    return None


def _server_clears_region(location: dict, remote: dict) -> bool:
    """Whether ``save_observation`` sets ``region_id`` NULL for this
    location operation: a horizontal move, or a country that changes."""
    from database.reverse_location_lookup import normalize_country_code

    if location.get('op') == 'set_point' and (
        _number(location.get('latitude')), _number(location.get('longitude'))
    ) != (_number(remote.get('gps_latitude')), _number(remote.get('gps_longitude'))):
        return True
    return 'country_code' in location and location.get('country_code') != normalize_country_code(
        remote.get('country_code'))


def _json_value(value):
    """A JSON-safe wire value (the push payload's normalised form)."""
    return json.loads(json.dumps(value, default=str))


def build_save_request(
    local: dict, remote: dict, send_units: set[str], *, mutation_id: str | None = None,
    withhold_identity: bool = False, baseline_obs: dict | None = None,
    defaults: set[str] | None = None, explicit: bool = False,
    restate: set[str] | frozenset[str] = frozenset(),
) -> tuple[wire.SaveRequest, set[str]]:
    """The request for ``send_units``, and the units it actually carries.

    ``local`` is the guarded local row; ``remote`` the classified read.
    An identity ``clear`` the explicit-clear rule does not allow is not
    carried (``identity_clear_allowed``), unless the user chose this
    device's identity in a conflict resolution (``explicit``).
    """
    from utils.cloud_sync_impl.push_payloads import _observation_push_payload

    payload = _observation_push_payload(local, local=True)
    units = set(send_units)
    assessment_pending = BUNDLE_ASSESSMENT in units
    name_only = False
    if withhold_identity and BUNDLE_IDENTITY in units and not _cloud_holds_concept(remote):
        # After a refused identity (D0 §4.3) the name still travels, as a
        # plain-name identity, where the cloud holds no concept: nothing is
        # cleared and no half of an identity is written. The refused
        # concept stays local (#112's refusal record settles the pair) and
        # its assessment is withheld (the replacement clears it).
        name_only = True
        withhold_identity = False
        units.discard(BUNDLE_ASSESSMENT)
    if BUNDLE_IDENTITY in units and not withhold_identity and not name_only:
        operation = build_identity_operation(local)
        if operation.get('action') != 'set_sporely' and _cloud_holds_concept(remote) \
                and not _restates_cloud_concept(operation, remote) \
                and not explicit and not identity_clear_allowed(local, remote, baseline_obs):
            # Only a deliberate re-identification may drop or replace a
            # concept the cloud holds (the explicit-clear rule).
            units.discard(BUNDLE_IDENTITY)
            units.discard(BUNDLE_ASSESSMENT)
    if withhold_identity:
        units.discard(BUNDLE_IDENTITY)
    changes: dict = {}
    identity = None
    carried: set[str] = set()
    if BUNDLE_IDENTITY in units:
        identity = build_identity_operation(local)
        if _restates_cloud_concept(identity, remote):
            # The local tuple is the cloud's own concept the desktop release
            # lacks: restate it with the local name, never drop it.
            identity = {key: identity[key] for key in ('genus', 'species', 'common_name')}
            identity.update(action='set_sporely', sporely_taxon_id=int(remote['selected_sporely_taxon_id']))
        if name_only:
            identity = {key: identity[key] for key in ('genus', 'species', 'common_name')}
            identity['action'] = 'clear'
        remote_tuple = _remote_provider_tuple(remote)
        if identity.get('action') == 'set_sporely' and remote_tuple is not None \
                and str(remote.get('selected_sporely_taxon_id')) == str(identity.get('sporely_taxon_id')):
            # The cloud holds this concept with a provider tuple: its tuple is
            # identification provenance (perhaps a web edit the identity key
            # cannot see) and is restated, never replaced by the desktop's.
            identity['provider'] = remote_tuple
            identity.pop('fallback', None)
        carried.add(BUNDLE_IDENTITY)
        if not _same_identity(_requested_identity_columns(identity), remote):
            # A taxon replacement carries the assessment (D0 §4.4): the
            # local one when the user changed it with the taxon, otherwise
            # an explicit clear (the old taxon's assessment never travels).
            if BUNDLE_ASSESSMENT not in units:
                if BUNDLE_ASSESSMENT in restate:
                    carried.add(BUNDLE_ASSESSMENT)
                if BUNDLE_ASSESSMENT in restate or _same_taxon(_requested_identity_columns(identity), remote):
                    # The same taxon in other letters (case, whitespace): the
                    # cloud's assessment still describes it and is restated
                    # (taken locally as a default, never over a pending
                    # local assessment: ``acknowledge``).
                    changes['red_list_category'] = _json_value(remote.get('red_list_category'))
                    changes['red_list_categories_json'] = _json_value(remote.get('red_list_categories_json'))
                    if defaults is not None:
                        defaults.add(BUNDLE_ASSESSMENT)
                else:
                    changes['red_list_category'] = None
                    changes['red_list_categories_json'] = None
                    if defaults is not None and not (name_only and assessment_pending):
                        # After a refused identity, an assessment this device
                        # changed stays local and pending (D0 §4.3): the
                        # cloud's clear is not taken over it.
                        defaults.add(BUNDLE_ASSESSMENT)
            units.add(BUNDLE_ASSESSMENT)
    elif withhold_identity:
        # After a refusal the assessment of the refused taxon is withheld.
        units.discard(BUNDLE_ASSESSMENT)
    for unit in sorted(units):
        if unit in {BUNDLE_IDENTITY, BUNDLE_POINT, BUNDLE_GEOGRAPHY}:
            continue
        columns = _AI_FIELDS if unit == BUNDLE_AI_SELECTION else (
            _ASSESSMENT_FIELDS if unit == BUNDLE_ASSESSMENT else tuple(
                entry.cloud_column for entry in OBSERVATION_FIELDS
                if entry.unit == unit and entry.cloud_column in SCALAR_INPUT_COLUMNS
            )
        )
        for column in columns:
            if column in changes:
                continue
            changes[column] = _json_value(payload.get(column))
        if columns:
            carried.add(unit)
    location = build_location_operation(local, remote, units)
    if location is not None:
        carried |= units & {BUNDLE_POINT, BUNDLE_GEOGRAPHY}
        if location.get('op') == 'set_point' and BUNDLE_GEOGRAPHY not in units \
                and BUNDLE_GEOGRAPHY in restate and _server_clears_region(location, remote):
            # The cloud's country, chosen by the user beside this device's
            # point, travels with the move (the region is cleared by it).
            from database.reverse_location_lookup import normalize_country_code

            location['country_code'] = normalize_country_code(remote.get('country_code'))
            carried.add(BUNDLE_GEOGRAPHY)
            if defaults is not None:
                defaults.add(BUNDLE_GEOGRAPHY)
        elif location.get('op') == 'set_point' and BUNDLE_GEOGRAPHY not in units and defaults is not None:
            # A move clears the country and region on the server (D0 §5.1).
            # At the cloud's own coordinates the server keeps both: nothing
            # is a default, and a pending local country is never overwritten.
            if _server_clears_region(location, remote):
                defaults.add(BUNDLE_GEOGRAPHY)
        elif BUNDLE_GEOGRAPHY in units and defaults is not None and _server_clears_region(location, remote):
            # The region the server clears beside a sent country (D0 §5.1,
            # §5.2) is taken locally with the acknowledged country.
            defaults.add(BUNDLE_GEOGRAPHY)
    for column, value in list(changes.items()):
        if isinstance(value, str) and not value.strip() and remote.get(column) is None:
            # A blank local text is not an edit of a cloud NULL.
            changes[column] = None
    request = wire.SaveRequest(
        cloud_id=wire.wire_id(remote['id']),
        expected_row_version=int(remote['row_version']),
        mutation_id=mutation_id or wire.new_mutation_id(),
        changes=changes, identity=identity, location=location,
    )
    return request, carried


# ── The attempt record ───────────────────────────────────────────────────

def _projection(row: dict, unit: str) -> dict:
    return {column: row.get(column) for column in unit_local_columns(unit)}


def new_attempt(guard: SyncGuard, request: wire.SaveRequest, classification: Classification,
                local: dict, remote: dict, carried: set[str], defaults: set[str] = frozenset()) -> dict:
    return {
        'defaults': sorted(defaults),
        'mutation_id': request.mutation_id,
        'created_at': _now().isoformat(),
        'state': STATE_RECORDED,
        'deliveries': 0,
        'not_before': None,
        'request': request.to_record(),
        'edit_seq': int(guard.edit_seq),
        'link_generation': int(guard.link_generation),
        'baseline_revision': guard.baseline_revision,
        'remote': remote,
        'sent_units': sorted(carried),
        'decisions': dict(classification.decisions),
        # A decided dependency's dependent is captured too: an edit of it
        # during the save keeps the dependency's cloud value from being
        # applied under it (``acknowledge``).
        'captured': {unit: _projection(local, unit) for unit in (
            set(classification.decisions) | set(defaults)
            | {dependent for dependent, dependency in _DEPENDENT_PAIRS if dependency in classification.decisions}
            | {dependency for dependent, dependency in _DEPENDENT_PAIRS if dependent in classification.decisions}
        )},
    }


# ── Outcomes ─────────────────────────────────────────────────────────────

@dataclass
class SaveOutcome:
    """What happened to one observation's save in this sync."""

    status: str                      # 'acknowledged', 'nothing_to_send', 'pending', 'review', 'paused', 'refused', 'failed'
    detail: str = ''
    answer: wire.SaveAnswer | None = None
    acknowledged_row: dict | None = None
    error: Exception | None = None
    review_units: set[str] = field(default_factory=set)
    # A review decided by the classification alone (nothing was sent): the
    # cloud row it read, the version a narrowing under that review is
    # versioned at (D0 §8).
    classified_row: dict | None = None

    @property
    def settled(self) -> bool:
        return self.status in {'acknowledged', 'nothing_to_send'}

    @property
    def resolved(self) -> bool:
        """A resolution's save landed and left no field unit in review."""
        return self.settled and not self.review_units


class SavePaused(CloudSyncError):
    """The owner-wide save budget is exhausted until ``until`` (D0 §3.4)."""

    def __init__(self, until: datetime):
        super().__init__(f'cloud save budget reached; saves resume after {until.isoformat()}')
        self.until = until


def save_pause_until() -> datetime | None:
    conn = get_connection()
    try:
        value = state.save_paused_until(conn.cursor())
        conn.commit()
    finally:
        conn.close()
    until = _parse_time(value) if value else None
    return until if until is not None and until > _now() else None


def _set_save_pause(seconds: int | None) -> datetime:
    until = _now() + timedelta(seconds=max(1, int(seconds or 60)))
    conn = get_connection()
    try:
        state.set_save_paused_until(conn.cursor(), until.isoformat())
        conn.commit()
    finally:
        conn.close()
    return until


def _local_row(observation_id: int) -> dict | None:
    from database.models import ObservationDB

    row = ObservationDB.get_observation(int(observation_id))
    return dict(row) if row else None


def _acknowledged_row(answer: wire.SaveAnswer, attempt: dict) -> tuple[dict | None, bool]:
    """``A`` for an answer, and whether it is a replay (D0 §7.3)."""
    cloud_id = attempt['request']['cloud_id']
    if answer.status in {wire.UPDATED, wire.NO_CHANGE}:
        return dict(answer.row or {}), False
    original = answer.original or {}
    status = original.get('status')
    if status == wire.UPDATED:
        image = original.get('acknowledged_image')
        if isinstance(image, dict):
            row = dict(image)
            row['id'] = cloud_id
            row['row_version'] = original.get('acknowledged_row_version')
            return row, True
        current = dict(answer.row or {})
        if current.get('row_version') == original.get('acknowledged_row_version'):
            return current, True
        return None, True          # §3.6 rule 3: decided unit by unit
    if status == wire.NO_CHANGE:
        return dict(attempt.get('remote') or {}), True
    return None, True


def _moved_units(attempt: dict, current: dict) -> set[str]:
    """Units the user edited since the classification (exact projection)."""
    moved = set()
    for unit, captured in (attempt.get('captured') or {}).items():
        if _projection(current, unit) != captured:
            moved.add(unit)
    return moved


def acknowledge(client, observation_id: int, attempt: dict, row_a: dict, *, replay: bool,
                identity_outcome: str | None = None, withheld_units: set[str] = frozenset(),
                hold: bool = False, withheld_settled: bool = False,
                resolution: dict | None = None) -> bool:
    """Consume ``attempt`` with the acknowledged row ``A`` (D0 §7.3).

    ``withheld_units`` keep their previous baseline. With
    ``withheld_settled`` (a refused identity, whose #112 refusal record is
    its settled state) their intents retire and they do not hold the row.

    ``resolution`` (an explicit conflict resolution in this process, see
    ``save_resolution``): ``snapshot``, extra arguments of the baseline
    store (the child rows the resolution's media step left, its accepted
    asymmetry); ``settle_children``. The review the resolution leaves is
    persisted with the attempt (``review_after``), so a later settle ends it
    the same way."""
    from utils.cloud_sync_impl.baseline import _store_remote_snapshot
    from utils.cloud_sync_impl.sync_commit import read_guard

    _apply_remote_observation_fields = _FACADE_HOOKS['apply_remote_fields']

    current_guard = read_guard(int(observation_id))
    current = _local_row(int(observation_id))
    if current_guard is None or current is None:
        return False
    if (current_guard.cloud_id or '') != str(attempt['request']['cloud_id']) \
            or int(current_guard.link_generation) != int(attempt['link_generation']):
        # Unlinked or relinked since: the attempt belonged to another binding.
        return False
    if attempt.get('scope') == SCOPE_VISIBILITY_ONLY:
        return _acknowledge_visibility_only(current_guard, attempt)
    resolution = dict(resolution or {})
    decisions = dict(attempt.get('decisions') or {})
    sent = set(attempt.get('sent_units') or ())
    # Compared as classified: the location precision guarded against the
    # cloud's (the captured projection is of the guarded row).
    from utils.cloud_sync_impl.location_precision import _guard_local_location_precision
    moved = _moved_units(attempt, _guard_local_location_precision(current, dict(attempt.get('remote') or {})))
    dependency_moved: set[str] = set()
    for dependent, dependency in _DEPENDENT_PAIRS:
        if dependent in moved and decisions.get(dependency) == DECISION_APPLY_REMOTE:
            # The user edited the dependent (an assessment, a country) for
            # the dependency this device held: the cloud's taxon or point is
            # not applied under that edit; it stays pending for review.
            moved.add(dependency)
        if dependency in moved and dependent not in moved:
            # The user changed the taxon or point during the save: the
            # cloud's assessment or country for the old one is not applied
            # to the new one; it stays for the next classification (a
            # server clear of it still is: it fits the new one too).
            dependency_moved.add(dependent)
    withheld = set(withheld_units)
    apply_units: set[str] = set()
    keep_baseline_units: set[str] = set(withheld)
    for unit in attempt.get('defaults') or ():
        # A companion the server set by default (a cleared assessment or
        # country): taken locally unless the user edited it meanwhile. An
        # assessment default (a clear, or the cloud's restated beside the
        # same taxon) never replaces a local assessment change still
        # pending: it keeps its baseline (a sent country's cleared region is
        # the effect of the local value itself, and is taken).
        if unit == BUNDLE_ASSESSMENT and decisions.get(unit) in {DECISION_SEND, DECISION_CONFLICT}:
            keep_baseline_units.add(unit)
        elif unit in moved or (unit in dependency_moved and any(
                row_a.get(column) not in (None, '') for column in unit_local_columns(unit) if column in row_a)):
            # Edited during the save (or a value of the old taxon or point
            # whose dependency the user changed meanwhile): the server's
            # value is neither applied nor baselined under it.
            keep_baseline_units.add(unit)
        elif all(column in current for column in unit_local_columns(unit)):
            apply_units.add(unit)
    moved |= {unit for unit in dependency_moved
              if unit not in (attempt.get('defaults') or ()) and decisions.get(unit) == DECISION_APPLY_REMOTE}
    for unit, decision in decisions.items():
        if unit in withheld or unit in (attempt.get('defaults') or ()):
            continue
        if unit in sent or decision == DECISION_SEND:
            if unit not in sent:
                # Classified as a local change but not carried (withheld by
                # policy): its baseline stays and the unit stays pending.
                keep_baseline_units.add(unit)
            continue
        if decision == DECISION_APPLY_REMOTE:
            if unit in moved:
                keep_baseline_units.add(unit)
            else:
                apply_units.add(unit)
        elif decision in {DECISION_CONFLICT, DECISION_WITHHELD}:
            keep_baseline_units.add(unit)
    if attempt.get('baseline_units') is not None:
        # Only these units take ``A`` (a receipt without its image, §3.6
        # rule 3): every other unit keeps its previous baseline.
        keep_baseline_units |= _all_units() - set(attempt['baseline_units'])
    withheld_fields = {name for unit in keep_baseline_units for name in unit_fields(unit)}
    apply_fields = {name for unit in apply_units for name in unit_fields(unit)}
    moved_guess = {'species_guess'} if BUNDLE_IDENTITY in moved or (
        'captured_guess' in attempt and 'species_guess' in current
        and current.get('species_guess') != attempt.get('captured_guess')
    ) else set()
    if 'species_guess' not in current or current.get('species_guess') == row_a.get('species_guess'):
        # The derived guess is applied only where the local row holds a
        # different one (deletion item 10 is C3's).
        apply_fields.discard('species_guess')
    if attempt.get('guess_choice') == CHOICE_CLOUD and 'species_guess' in current \
            and current.get('species_guess') != row_a.get('species_guess') and 'species_guess' not in moved_guess:
        # The user chose the cloud's guess (applied locally; never sent).
        apply_fields.add('species_guess')
    elif attempt.get('guess_choice') == CHOICE_LOCAL:
        apply_fields.discard('species_guess')
        withheld_fields.add('species_guess')
    elif 'species_guess' in apply_fields and _local_guess_edited(attempt, current):
        # A guess the desktop changed is never a save input (D0 §1.4) and is
        # not overwritten by the cloud's identity: it stays local, and its
        # baseline keeps the previous value (it stays a local change for the
        # review until C3 derives the guess).
        apply_fields.discard('species_guess')
        withheld_fields.add('species_guess')
    if BUNDLE_POINT in apply_units:
        apply_fields |= {'gps_latitude', 'gps_longitude'}
    if BUNDLE_GEOGRAPHY in apply_units:
        apply_fields |= {'country_code', 'region_id'}
    kept_for_intents = (keep_baseline_units - withheld) if withheld_settled else keep_baseline_units
    keep_intents = _b2_units(kept_for_intents | (set(decisions) & moved))
    # A resolution settles only the child work it read before its media
    # step: a child edit made since stays pending.
    child_pending = attempt['child_pending'] if 'child_pending' in attempt else current_guard.child_pending
    guard = SyncGuard(
        int(observation_id), int(current_guard.edit_seq), current_guard.cloud_id,
        int(current_guard.link_generation), child_pending,
        attempt.get('baseline_revision'),
    )
    held = bool(hold or replay or kept_for_intents or moved)
    if 'review_after' in attempt:
        # An explicit resolution: the review it leaves (undecided work, and
        # a decided unit the user edited while it ran).
        review_after = set(attempt.get('review_after') or ())
        if attempt.get('explicit_resolution'):
            review_after |= moved & (set(decisions) | set(attempt.get('defaults') or ()))
            if moved_guess and 'captured_guess' in attempt:
                review_after.add(BUNDLE_IDENTITY)
            # Undecided units stay reviewed (a one-sided difference the
            # resolution did not choose), and so does a review opened while
            # the resolution ran: it ends only what the user decided.
            already = _open_review_units(int(observation_id))
            review_after |= {unit for unit, decision in decisions.items()
                             if decision in {DECISION_WITHHELD, DECISION_CONFLICT}
                             and (_b2_review_units({unit}) & already)}
        review = _b2_review_units(review_after) if review_after else frozenset()
        if attempt.get('explicit_resolution'):
            review = set(review) | _reviews_recorded_since(int(observation_id), attempt.get('created_at'))
            # A review the user had not seen (opened after the dialog read
            # the conflict) stays too.
            known = attempt.get('known_reviews')
            if known is not None:
                # (Its own privacy narrowing's review is no unseen review.)
                review |= _open_review_units(int(observation_id), except_reason=NARROWING_SAVED) - set(known)
            review = frozenset(review)
    else:
        # A classification without disagreement ends a review; a kept
        # conflict leaves it open.
        review = state_review_unset() if DECISION_CONFLICT in decisions.values() else frozenset()
    results = []

    def _commit(snapshot):
        # Only the acknowledgement of a user's resolution decides reviewed
        # units and ends their reviews (the review rule, ``sync_commit``).
        scope = resolution_scope(int(observation_id), shown=attempt_shown_reviews(int(observation_id), attempt)) \
            if attempt.get('explicit_resolution') else outside_resolution_scope()
        with scope:
            return _commit_in_scope(snapshot)

    def _commit_in_scope(snapshot):
        result = commit_sync_result(
            guard,
            apply=(lambda cursor: _apply_remote_observation_fields(
                int(observation_id), row_a, fields=apply_fields, cursor=cursor,
            )) if apply_fields else None,
            baseline=snapshot,
            settle=True,
            settle_through=int(attempt['edit_seq']),
            settle_children=bool(resolution.get('settle_children', attempt.get('settle_children'))),
            keep_intent_units=keep_intents,
            review=review,
            review_unread=bool(attempt.get('review_unread')),
            review_replaces=bool(attempt.get('explicit_resolution')),
            hold=held,
            acknowledge_attempt=str(attempt['mutation_id']),
        )
        results.append(result)
        return result

    snapshot_options = dict(resolution.get('snapshot') or {})
    if not snapshot_options and isinstance(attempt.get('resolution_snapshot'), dict):
        # A resolution finished by a later settle: its media decisions,
        # with the child rows read again.
        persisted = attempt['resolution_snapshot']
        snapshot_options = {
            'accepted_asymmetry': persisted.get('accepted_asymmetry'),
            'withhold_image_ids': set(persisted.get('withhold_image_ids') or ()),
        }
    if not snapshot_options:
        # The observation section only: the child baselines stay as they
        # were (images and measurements keep their own baselines until D6;
        # the push's final commit re-reads and adopts them).
        snapshot_options = {'include_images': False, 'include_measurements': False}
    _store_remote_snapshot(
        client, str(attempt['request']['cloud_id']), remote=row_a,
        keep_previous_observation_keys=withheld_fields, commit=_commit, **snapshot_options,
    )
    if results and results[-1].committed:
        from utils.cloud_sync_impl.identity_refusals import clear_identity_release_refusal
        from utils.cloud_sync_impl.location_precision import consume_confirmed_location_precision

        consume_confirmed_location_precision(int(observation_id))
        if not TaxonIdentity.from_row(current).is_proven_sporely:
            # A local identity that asserts no concept ends a refusal record,
            # whether or not anything was sent: a later pick of the same
            # concept is a new attempt (2026-12-13).
            clear_identity_release_refusal(str(attempt['request']['cloud_id']))
        return True
    return False


def _local_guess_edited(attempt: dict, current: dict) -> bool:
    """Whether the local ``species_guess`` differs from the stored baseline
    (a desktop edit), read against the attempt's classified cloud row."""
    from utils.cloud_sync_impl.baseline import _load_cloud_observation_snapshot, _parse_cloud_observation_snapshot
    from utils.cloud_sync_impl.push_payloads import _analyze_observation_field_changes

    baseline_obs = _parse_cloud_observation_snapshot(
        _load_cloud_observation_snapshot(str(attempt['request']['cloud_id']))
    ).get('observation')
    if not baseline_obs:
        return False
    changes = _analyze_observation_field_changes(current, dict(attempt.get('remote') or {}), baseline_obs)
    return 'species_guess' in (set(changes.get('local_only_fields') or ()) | set(changes.get('conflict_fields') or ()))


def state_review_unset():
    from utils.cloud_sync_impl.sync_commit import UNSET

    return UNSET


def _record_identity_outcome(cloud_id, local: dict, row_a: dict | None, outcome: str | None) -> None:
    """#112's accepted pair after ``preserved_unresolved`` / ``enrichment_refused``
    (D0 §4.3), and the refusal record of a ``refused`` identity."""
    from utils.cloud_sync_impl.identity_refusals import (
        clear_identity_release_refusal,
        record_identity_release_refusal,
    )
    from utils.cloud_sync_impl.reconciliation.identity import _remote_identity_claim

    if outcome in {'preserved_unresolved', 'enrichment_refused', 'refused'}:
        claim = _remote_identity_claim(row_a) if row_a else None
        record_identity_release_refusal(str(cloud_id), local, cloud_key=claim.key if claim else '')
    elif outcome == 'applied' or not TaxonIdentity.from_row(local).is_proven_sporely:
        # A local identity that asserts no concept ends the refusal: a later
        # pick of the same concept is a new attempt (2026-12-13), not the
        # settled pair. A name-only follow-up of a refusal keeps it (the
        # local concept is still the refused one).
        clear_identity_release_refusal(str(cloud_id))


def tuple_enrichment_due(local: dict, remote: dict) -> bool:
    """Whether a same-concept cloud row should receive this desktop's
    provider tuple (D0 §4.2 case 1): only a selection the desktop resolved
    itself from a provider identifier, onto a row that holds the same
    concept and no tuple at all. A refused enrichment is recorded
    (``enrichment_refused``, §4.3) and not resent for the same pair."""
    from utils.cloud_sync_impl.identity_refusals import identity_refused_by_cloud_release
    from utils.cloud_sync_impl.reconciliation.identity import _remote_identity_claim
    from utils.taxon_identity import PROOF_EXTERNAL_ID_RESOLUTION

    identity = TaxonIdentity.from_row(local)
    if not (identity.is_proven_sporely and identity.identity_proof == PROOF_EXTERNAL_ID_RESOLUTION
            and identity.has_external_evidence and identity.source_system != SPORELY_SOURCE_SYSTEM):
        return False
    try:
        same_concept = int(remote.get('selected_sporely_taxon_id')) == int(identity.sporely_taxon_id)
    except (TypeError, ValueError):
        return False
    if not same_concept or 'taxon_identity_source_system' not in remote:
        return False
    if any(_text_or_none(remote.get(column)) for column in (
        'taxon_identity_source_system', 'taxon_identity_namespace',
        'taxon_identity_external_id', 'taxon_identity_raw_external_id',
    )):
        return False
    claim = _remote_identity_claim(remote)
    return not identity_refused_by_cloud_release(str(remote.get('id')), local, claim.key if claim else '')


# ── The scheduler ────────────────────────────────────────────────────────

def _sleep_between_deliveries(delivery: int) -> None:
    sleep = _FACADE_HOOKS.get('sleep_backoff')
    if sleep is not None:
        sleep(delivery)
    else:  # pragma: no cover - the facade installs the hook
        time.sleep(random.uniform(0.0, min(8.0, 0.5 * (2 ** max(0, int(delivery))))))


def _dispatch(client, observation_id: int, attempt: dict) -> wire.SaveAnswer | Exception:
    """Deliver the recorded request; returns the answer, or the error that
    ended delivery. The attempt record is updated after every delivery."""
    request = wire.SaveRequest.from_record(attempt['request'])
    deliveries = int(attempt.get('deliveries') or 0)
    last_error: Exception | None = None
    while deliveries < MAX_DELIVERIES:
        deliveries += 1
        if deliveries == 1 and attempt.get('scope') != SCOPE_VISIBILITY_ONLY \
                and sends_reviewed_unit(observation_id, attempt):
            # The review rule at the send itself (round 10): a review opened
            # after the attempt was recorded stops it before anything left;
            # never delivered, it is discarded and the next sync classifies
            # the row again.
            discard_save_attempt(observation_id, request.mutation_id)
            return _AttemptStopped('review_opened')
        if deliveries > 1:
            current = _local_row(observation_id) or {}
            if not _carried_units_unchanged(attempt, current) or sends_reviewed_unit(observation_id, attempt):
                # (A unit reviewed since is never resent either: the review
                # rule; the next sync settles the id.)
                # The user changed a unit this request carries: never hand
                # the old payload over again; the next sync settles the id.
                update_save_attempt(observation_id, request.mutation_id, state=STATE_RECOVERY)
                attempt['state'] = STATE_RECOVERY
                return _AttemptStopped('superseded')
        if not update_save_attempt(observation_id, request.mutation_id, deliveries=deliveries, state=STATE_RECORDED):
            # Unlinked, reset or consumed meanwhile: nothing may be sent.
            return _AttemptStopped('attempt_gone')
        attempt['deliveries'] = deliveries
        try:
            return client.save_observation_rpc(request)
        except wire.SaveTransportError as exc:
            last_error = exc
        except CloudWriteRejectedError as exc:
            if wire.rejection_code(exc) in wire.ABORT_CODES:
                last_error = exc
            else:
                return exc
        if deliveries < MAX_DELIVERIES:
            _sleep_between_deliveries(deliveries - 1)
    update_save_attempt(observation_id, request.mutation_id, state=STATE_RECOVERY)
    attempt['state'] = STATE_RECOVERY
    return last_error or CloudSyncError('save_observation: no answer')


class _AttemptStopped(CloudSyncError):
    """Delivery stopped before a handoff (the attempt is gone or superseded)."""


def _ambiguous(attempt: dict) -> bool:
    """Whether an earlier delivery of this id may still have run."""
    return int(attempt.get('deliveries') or 0) > 1 or attempt.get('state') == STATE_RECOVERY


def handle_answer(client, observation_id: int, attempt: dict, answer, *, local: dict,
                  resolution: dict | None = None) -> SaveOutcome:
    """Act on one answer (or the error that ended delivery) for ``attempt``."""
    mutation_id = str(attempt['mutation_id'])
    cloud_id = attempt['request']['cloud_id']
    if isinstance(answer, _AttemptStopped):
        return SaveOutcome('pending', str(answer), error=answer)
    if isinstance(answer, Exception):
        return _handle_error(observation_id, attempt, answer)
    if answer.status in {wire.UPDATED, wire.NO_CHANGE} and not (
        isinstance(answer.row, dict) and answer.row.get('id') is not None and answer.row.get('row_version') is not None
    ):
        # No acknowledgement without its evidence (never a read-back): the
        # outcome is unknown and the next sync settles the id.
        update_save_attempt(observation_id, mutation_id, state=STATE_RECOVERY)
        return SaveOutcome('pending', 'answer_without_row', answer)
    if answer.status in {wire.UPDATED, wire.NO_CHANGE, wire.REPLAY, wire.RECEIPT}:
        original_status = answer.original_status if answer.status in {wire.REPLAY, wire.RECEIPT} else answer.status
        if original_status == wire.ABANDONED:
            discard_save_attempt(observation_id, mutation_id)
            return SaveOutcome('pending', 'abandoned', answer)
        if original_status == wire.REFUSED:
            return _handle_refused(client, observation_id, attempt, answer, local=local)
        if attempt.get('settle_first') and answer.status == wire.RECEIPT:
            # A create found holding phase 2's values (D0 §10 point 3): the
            # receipt gives the outcome; the row settle returned must still
            # hold the phase-2 values, and it is adopted as settled.
            current = dict(answer.row or {})
            outcome = (answer.original or {}).get('identity_outcome')
            if not current or not _row_holds_phase_two(attempt, current):
                discard_save_attempt(observation_id, mutation_id, review={BUNDLE_IDENTITY},
                                     review_reasons=['phase_two_row_moved'])
                return SaveOutcome('review', 'phase_two_row_moved', answer, review_units={BUNDLE_IDENTITY})
            _record_identity_outcome(cloud_id, local, current, outcome)
            acknowledged = acknowledge(client, observation_id, attempt, current, replay=False,
                                       identity_outcome=outcome, resolution=resolution)
            return SaveOutcome('acknowledged' if acknowledged else 'pending', original_status or '', answer,
                               acknowledged_row=current)
        row_a, replay = _acknowledged_row(answer, attempt)
        outcome = answer.identity_outcome if not replay else (answer.original or {}).get('identity_outcome')
        if row_a is None:
            return _acknowledge_without_image(client, observation_id, attempt, answer, local=local)
        if (attempt['request'].get('identity') or {}).get('action') == 'set_sporely' or outcome != 'applied':
            # A name-only follow-up of a refusal never clears its record.
            _record_identity_outcome(cloud_id, local, row_a, outcome)
        acknowledged = acknowledge(client, observation_id, attempt, row_a, replay=replay,
                                   identity_outcome=outcome, resolution=resolution)
        return SaveOutcome('acknowledged' if acknowledged else 'pending', original_status or '', answer,
                           acknowledged_row=row_a)
    if answer.status == wire.ABANDONED:
        discard_save_attempt(observation_id, mutation_id)
        return SaveOutcome('pending', 'abandoned', answer)
    if answer.status == wire.CONFLICT:
        # Nothing was written or recorded (versions only grow, so an earlier
        # delivery of this id would conflict too): reclassify.
        if attempt.get('scope') == SCOPE_VISIBILITY_ONLY:
            # A narrowing stops (D0 §8), in the transaction that ends it.
            review, reasons = _narrowing_stop(attempt, _cloud_visibility((answer.row or {}).get('visibility')))
            discard_save_attempt(observation_id, mutation_id, review=review, review_reasons=reasons)
            return SaveOutcome('pending', 'conflict', answer, acknowledged_row=answer.row)
        discard_save_attempt(observation_id, mutation_id)
        return SaveOutcome('pending', 'conflict', answer, acknowledged_row=answer.row)
    if answer.status == wire.REFUSED:
        return _handle_refused(client, observation_id, attempt, answer, local=local)
    if answer.status == wire.RATE_LIMITED:
        until = _now() + timedelta(seconds=int(answer.retry_after_seconds or 60))
        next_state = STATE_RECOVERY if _ambiguous(attempt) else STATE_WAITING
        update_save_attempt(observation_id, mutation_id, state=next_state, not_before=until.isoformat())
        if answer.reason == wire.SAVE_BUDGET:
            raise SavePaused(_set_save_pause(answer.retry_after_seconds))
        return SaveOutcome('pending', 'taxon_rate', answer)
    return SaveOutcome('failed', f'unexpected answer {answer.status}', answer)


def _handle_error(observation_id: int, attempt: dict, error: Exception) -> SaveOutcome:
    mutation_id = str(attempt['mutation_id'])
    hint = wire.rejection_hint(error)
    if isinstance(error, (wire.SaveTransportError,)) or wire.rejection_code(error) in wire.ABORT_CODES:
        # Unknown outcome after every delivery: settled by a later sync. The
        # cloud is unreachable, so the sync stops here, as for any other
        # outage (the attempt is persisted; nothing is lost).
        from utils.cloud_sync_impl.errors import (
            CloudTemporarilyUnavailableError,
            _CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE,
        )

        raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from error
    if isinstance(error, wire.SaveRpcMissingError):
        discard_save_attempt(observation_id, mutation_id)
        return SaveOutcome('failed', str(error), error=error)
    if hint in wire.WRITER_REFUSALS:
        # Never proves the original failed: kept for settle (D0 §3.4).
        update_save_attempt(observation_id, mutation_id, state=STATE_RECOVERY)
        raise error
    if hint == wire.NOT_OWNER:
        discard_save_attempt(observation_id, mutation_id)
        return SaveOutcome('failed', 'not_owner', error=error)
    if hint in {wire.INVALID_INPUT, wire.INVALID_IDENTITY}:
        discard_save_attempt(observation_id, mutation_id)
        return SaveOutcome('failed', hint, error=error)
    if hint == wire.MUTATION_ID_REUSED:
        sent = set(attempt.get('sent_units') or ())
        discard_save_attempt(observation_id, mutation_id, review=_b2_units(sent) or None,
                             review_reasons=['mutation_id_reused'])
        return SaveOutcome('review', hint, error=error, review_units=sent)
    # A refusal that records no receipt and can change later (privacy quota,
    # a suppressed save, another guard): final for this id unless an earlier
    # delivery is still ambiguous, which a settle decides first.
    if _ambiguous(attempt):
        update_save_attempt(observation_id, mutation_id, state=STATE_RECOVERY)
        return SaveOutcome('pending', 'settle_first', error=error)
    if attempt.get('scope') == SCOPE_VISIBILITY_ONLY and hint == wire.PRIVACY_QUOTA:
        # A quota refusal stops a narrowing (D0 §8), atomically.
        review, reasons = _narrowing_stop(attempt, _cloud_visibility((attempt.get('remote') or {}).get('visibility')))
        discard_save_attempt(observation_id, mutation_id, review=review, review_reasons=reasons)
        return SaveOutcome('failed', hint, error=error)
    discard_save_attempt(observation_id, mutation_id)
    return SaveOutcome('failed', hint or str(error), error=error)


def _handle_refused(client, observation_id: int, attempt: dict, answer: wire.SaveAnswer, *,
                    local: dict) -> SaveOutcome:
    """A refused identity (D0 §4.3): the identity unit stays pending and is
    recorded; the rest goes in a new save, same expected version, without
    the identity and the assessment of the refused taxon."""
    from utils.cloud_sync_impl.identity_refusals import record_identity_release_refusal
    from utils.cloud_sync_impl.reconciliation.identity import _remote_identity_claim

    cloud_id = attempt['request']['cloud_id']
    remote = dict(attempt.get('remote') or {})
    claim = _remote_identity_claim(remote)
    record_identity_release_refusal(str(cloud_id), local, cloud_key=claim.key if claim else '')
    discard_save_attempt(observation_id, str(attempt['mutation_id']), hold=True)
    return SaveOutcome('refused', 'identity_refused', answer)


def decisions_of(attempt: dict) -> dict:
    return dict(attempt.get('decisions') or {})


def _acknowledge_without_image(client, observation_id: int, attempt: dict, answer: wire.SaveAnswer, *,
                               local: dict) -> SaveOutcome:
    """§3.6 rule 3: the save applied but ``A`` is unknown. Each sent unit is
    converged when local equals the cloud, agreed when the cloud holds the
    sent value (its baseline becomes that value; a later local edit stays a
    local change against it), else reviewed. Nothing is applied locally and
    the row is held; the baseline's version is left unknown, so the next
    pull classifies the whole row (another unit may have changed since)."""
    from utils.cloud_sync_impl.push_payloads import _analyze_observation_field_changes

    current_remote = dict(answer.row or {})
    current_local = _local_row(observation_id) or local
    sent = set(attempt.get('sent_units') or ())
    captured = attempt.get('captured') or {}
    as_sent = dict(current_local)
    restated = {unit for unit in sent if decisions_of(attempt).get(unit) == DECISION_APPLY_REMOTE}
    sent_changes = dict((attempt.get('request') or {}).get('changes') or {})
    for unit in sent:
        if unit in restated:
            # The save carried the cloud's value of it (the user's choice).
            as_sent.update(_projection(dict(attempt.get('remote') or {}), unit))
        else:
            as_sent.update(captured.get(unit) or {})
        # What the request carried for it (an implicit clear is sent NULL).
        as_sent.update({column: sent_changes[column] for column in unit_local_columns(unit)
                        if column in sent_changes})
    sent_changes = _analyze_observation_field_changes(as_sent, current_remote, current_remote)
    sent_differs = {field_unit(name) for key in ('local_only_fields', 'conflict_fields')
                    for name in sent_changes.get(key) or ()} - {None}
    agreed = sent - sent_differs
    review = sent & sent_differs
    if attempt.get('explicit_resolution'):
        # A cloud choice the save did not carry is re-decided by the user,
        # never dropped with the decisions this recovery replaces.
        review |= {unit for unit, decision in decisions_of(attempt).items()
                   if decision == DECISION_APPLY_REMOTE and unit not in sent}
    for dependent, dependency in _DEPENDENT_PAIRS:
        if dependency in review and dependent in agreed:
            # Never baselined apart from its dependency under review: the
            # pair is decided together (a later local choice of the taxon
            # still carries the assessment both sides held).
            agreed.discard(dependent)
    if agreed:
        unknown_version = dict(current_remote)
        unknown_version['row_version'] = None
        partial = dict(attempt)
        original = decisions_of(attempt)
        # The resolution's own decisions survive (a restated cloud value
        # stays the cloud's); a cloud choice the save did not carry is
        # re-decided by the user, never dropped.
        partial['decisions'] = {unit: (DECISION_APPLY_REMOTE if original.get(unit) == DECISION_APPLY_REMOTE
                                       else DECISION_SEND) for unit in agreed}
        # Recovery is no user's decision: the review rule holds for it (a
        # review opened since, or left undecided, stays and is protected).
        partial['explicit_resolution'] = False
        if partial.pop('guess_choice', None) is not None:
            # The guess chosen was the cloud's at the resolution's read; the
            # row read now may hold another: the user decides it again.
            review.add(BUNDLE_IDENTITY)
        # An agreed geography holds the sent country, so the cloud's region
        # beside it is the one the server left (cleared by a country
        # change): taken locally, unless the user edited the geography
        # since. No other server default is applied without ``A``.
        sent_against = dict(attempt.get('remote') or {})
        same_point = (_number(sent_against.get('gps_latitude')), _number(sent_against.get('gps_longitude'))) == (
            _number(current_remote.get('gps_latitude')), _number(current_remote.get('gps_longitude')))
        if BUNDLE_POINT in sent:
            location = (attempt.get('request') or {}).get('location') or {}
            same_point = (_number(location.get('latitude')), _number(location.get('longitude'))) == (
                _number(current_remote.get('gps_latitude')), _number(current_remote.get('gps_longitude')))
        def default_taken(unit: str) -> bool:
            if unit not in agreed:
                return False
            if unit == BUNDLE_GEOGRAPHY:
                return same_point
            # A cloud value the user chose (restated) or the server's clear,
            # which the cloud still holds as sent.
            return decisions_of(attempt).get(unit) in {DECISION_APPLY_REMOTE, None}

        partial['defaults'] = [unit for unit in attempt.get('defaults') or () if default_taken(unit)]
        # The resolution's own undecided units stay in review too.
        partial['review_after'] = sorted(review | set(attempt.get('review_after') or ()))
        # The cloud changed a sent unit after the save (its old baseline
        # stays): only the user decides it, never a later push that reads it
        # as this device's change (D0 §3.6 rule 3).
        partial['review_unread'] = True
        partial['baseline_units'] = sorted(agreed)
        if acknowledge(client, observation_id, partial, unknown_version, replay=True):
            return SaveOutcome('review' if review else 'pending', 'receipt_without_image', answer,
                               review_units=review)
    discard_save_attempt(observation_id, str(attempt['mutation_id']), hold=True,
                         review=_b2_units(review) or None, review_reasons=['receipt_without_image'],
                         review_unread=bool(review))
    return SaveOutcome('review' if review else 'pending', 'receipt_without_image', answer, review_units=review)


def settle(client, observation_id: int, attempt: dict, *, local: dict) -> SaveOutcome:
    """Resolve an attempt whose outcome is unknown, read-only (D0 §3.6)."""
    try:
        answer = client.settle_save_attempt_rpc(attempt['request']['cloud_id'], attempt['mutation_id'])
    except wire.SaveTransportError as exc:
        from utils.cloud_sync_impl.errors import (
            CloudTemporarilyUnavailableError,
            _CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE,
        )

        raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from exc
    except CloudWriteRejectedError as exc:
        hint = wire.rejection_hint(exc)
        if hint == wire.NOT_OWNER:
            discard_save_attempt(observation_id, str(attempt['mutation_id']))
            return SaveOutcome('failed', 'not_owner', error=exc)
        if hint in wire.WRITER_REFUSALS:
            raise
        if wire.rejection_code(exc) in wire.ABORT_CODES:
            return SaveOutcome('pending', 'settle_aborted', error=exc)
        if hint == wire.MUTATION_ID_REUSED:
            return _handle_error(observation_id, attempt, exc)
        return SaveOutcome('failed', hint or str(exc), error=exc)
    if answer.status == wire.RATE_LIMITED:
        until = _now() + timedelta(seconds=int(answer.retry_after_seconds or 60))
        update_save_attempt(observation_id, str(attempt['mutation_id']), state=STATE_RECOVERY,
                            not_before=until.isoformat())
        if answer.reason == wire.SAVE_BUDGET:
            raise SavePaused(_set_save_pause(answer.retry_after_seconds))
        return SaveOutcome('pending', 'settle_rate_limited', answer)
    return handle_answer(client, observation_id, attempt, answer, local=local)


def _carried_units_unchanged(attempt: dict, current: dict) -> bool:
    captured = attempt.get('captured') or {}
    for unit in attempt.get('sent_units') or ():
        if unit in captured and _projection(current, unit) != captured[unit]:
            return False
    return True


def resolve_outstanding(client, observation_id: int, attempt: dict) -> SaveOutcome:
    """An attempt left by an earlier sync: resend it (a clean 429 that is
    due, the units still the user's intent) or settle it."""
    local = _local_row(observation_id) or {}
    if attempt.get('unreadable') or not attempt.get('mutation_id') or not attempt.get('request'):
        # Nothing can be settled without its id: hold for review.
        conn = get_connection()
        try:
            state.store_save_attempt(conn.cursor(), int(observation_id), None)
            state.record_review(conn.cursor(), int(observation_id), [state.WHOLE_ROW_REVIEW],
                                reasons=['unreadable_attempt'])
            conn.commit()
        finally:
            conn.close()
        return SaveOutcome('review', 'unreadable_attempt')
    not_before = _parse_time(attempt.get('not_before')) if attempt.get('not_before') else None
    if not_before is not None and not_before > _now():
        return SaveOutcome('pending', 'waiting')
    created = _parse_time(attempt.get('created_at'))
    expired = created is None or created > _now() or _now() - created > ATTEMPT_DEADLINE
    if attempt.get('create_phase_two') and attempt.get('state') == STATE_WAITING \
            and int(attempt.get('deliveries') or 0) == 0 \
            and (expired or not _carried_units_unchanged(attempt, local)):
        # A create's phase 2 never handed to the transport (D0 §10), whose
        # units the user changed since the marker froze them: it is dropped,
        # never sent or settled. The row is classified again from the
        # INSERT's row, and the newer identity goes out as a local change.
        if discard_save_attempt(observation_id, str(attempt['mutation_id']), only_if_unsent=True):
            return SaveOutcome('pending', 'phase_two_superseded')
        return SaveOutcome('pending', 'phase_two_in_flight')
    if attempt.get('state') == STATE_WAITING and not expired and _carried_units_unchanged(attempt, local) \
            and int(attempt.get('deliveries') or 0) < MAX_DELIVERIES \
            and not sends_reviewed_unit(observation_id, attempt):
        # (A unit put under review since is never resent automatically: the
        # attempt is settled instead, the review rule.)
        answer = _dispatch(client, observation_id, attempt)
        return handle_answer(client, observation_id, attempt, answer, local=local)
    return settle(client, observation_id, attempt, local=local)


def send_save(client, guard: SyncGuard, local: dict, remote: dict, classification: Classification, *,
              withhold_identity: bool = False, baseline_obs: dict | None = None,
              explicit: bool = False, review_after: set[str] | None = None,
              resolution: dict | None = None, attempt_extra: dict | None = None) -> SaveOutcome:
    """Record and send one save for the classification's ``send`` units, or
    acknowledge the read when nothing is to be sent."""
    observation_id = int(guard.observation_id)
    send_units = classification.units(DECISION_SEND)
    if send_units and 'row_version' not in remote:
        raise CloudSyncError(
            f'observation {observation_id}: the cloud row has no row_version; '
            f'version-checked saves need the D1 server'
        )
    if send_units:
        defaults: set[str] = set()
        # A cloud dependent the user chose beside this device's dependency
        # travels with it, restated from the cloud row (``build_save_request``).
        restate = {dependent for dependent, dependency in _DEPENDENT_PAIRS
                   if classification.decisions.get(dependency) == DECISION_SEND
                   and classification.decisions.get(dependent) == DECISION_APPLY_REMOTE}
        request, carried = build_save_request(local, remote, send_units, withhold_identity=withhold_identity,
                                              baseline_obs=baseline_obs, defaults=defaults, explicit=explicit,
                                              restate=restate)
        skipped = send_units - carried - {BUNDLE_IDENTITY, BUNDLE_ASSESSMENT} if withhold_identity else set()
        if not withhold_identity and BUNDLE_IDENTITY in send_units and BUNDLE_IDENTITY not in carried:
            # Not a deliberate re-identification (the clear rule): nothing
            # to send for the identity; its baseline follows the cloud.
            classification = Classification(
                {unit: (DECISION_UNCHANGED if unit in {BUNDLE_IDENTITY, BUNDLE_ASSESSMENT}
                        and unit not in carried else decision)
                 for unit, decision in classification.decisions.items()},
                classification.field_changes,
            )
            send_units = classification.units(DECISION_SEND)
        del skipped
    else:
        request, carried = None, set()
    if request is None or request.is_empty:
        # A classification that sends nothing is acknowledged with its own
        # read (intent spec §3.4), through a pseudo attempt.
        attempt = new_attempt(guard, wire.SaveRequest(wire.wire_id(remote['id']), int(remote.get('row_version') or 0),
                                                      wire.new_mutation_id()),
                              classification, local, remote, set())
        if send_units:
            attempt['decisions'] = {unit: (DECISION_WITHHELD if unit in send_units else d)
                                    for unit, d in classification.decisions.items()}
        if review_after is not None:
            attempt['review_after'] = sorted(review_after)
        attempt.update(attempt_extra or {})
        recorded = record_save_attempt(guard, attempt)
        if not recorded:
            return SaveOutcome('pending', f'not recorded ({recorded.reason})')
        ok = acknowledge(client, observation_id, attempt, dict(remote), replay=False,
                         withheld_units=send_units, withheld_settled=withhold_identity,
                         resolution=resolution)
        return SaveOutcome('nothing_to_send' if ok else 'pending', '', acknowledged_row=dict(remote))
    attempt = new_attempt(guard, request, classification, local, remote, carried, defaults)
    if review_after is not None:
        attempt['review_after'] = sorted(review_after)
    attempt.update(attempt_extra or {})
    recorded = record_save_attempt(guard, attempt)
    if not recorded:
        return _not_recorded(observation_id, recorded, report_review=resolution is None, remote=remote)
    answer = _dispatch(client, observation_id, attempt)
    return handle_answer(client, observation_id, attempt, answer, local=local, resolution=resolution)


# ── Entry points for the push ────────────────────────────────────────────

def load_outstanding_save_attempt(observation_id: int) -> dict | None:
    conn = get_connection()
    try:
        attempt = state.load_save_attempt(conn.cursor(), int(observation_id))
        conn.commit()
        return attempt
    finally:
        conn.close()


def _open_review(observation_id: int, units: set[str], reasons) -> None:
    conn = get_connection()
    try:
        state.record_review(conn.cursor(), int(observation_id), _b2_units(units) or [state.WHOLE_ROW_REVIEW],
                            reasons=reasons)
        conn.commit()
    finally:
        conn.close()


def save_linked_observation(client, guard: SyncGuard, local: dict, remote: dict, field_changes: dict | None, *,
                            baseline_obs: dict | None, withhold_identity: bool = False) -> SaveOutcome:
    """Classify, send and acknowledge one linked observation's own fields.

    ``field_changes`` is the three-way classification against the stored
    baseline; ``None`` when the row has none: nothing is then sent, and
    every difference from the cloud opens review (an unknown base proves no
    local change).

    A ``conflict`` answer (the row moved since the read) is reclassified
    once against the answer's row; a refused identity is followed by the
    reduced save at the same expected version (D0 §4.3).
    """
    from utils.cloud_sync_impl.location_precision import _guard_local_location_precision
    from utils.cloud_sync_impl.push_payloads import _analyze_observation_field_changes

    observation_id = int(guard.observation_id)
    guarded = _guard_local_location_precision(local, remote, baseline_obs)
    if field_changes is None:
        # An unknown base proves no local change (intent spec §3.1 rule 2):
        # every difference is reviewed, nothing is sent.
        changes = _analyze_observation_field_changes(guarded, remote, remote)
        differing = {field_unit(name) for name in changes.get('local_only_fields') or ()} - {None}
        if withhold_identity:
            differing.add(BUNDLE_IDENTITY)
        if differing:
            _open_review(observation_id, differing, ['push_blocked', 'no_baseline'])
            return SaveOutcome('review', 'no_baseline', review_units=differing, classified_row=dict(remote))
        field_changes = changes
    conn = get_connection()
    try:
        # Units written from a value the row no longer held, or edited under
        # review, wait for the user (intent spec §2): never sent around the
        # review. A review whose cloud value was read ends when the
        # classification finds no disagreement (audit §7.1.6).
        unread_reviews = {
            str(row[0]) for row in conn.execute(
                "SELECT unit FROM observation_sync_reviews WHERE observation_id = ? AND cloud_read = 0",
                (observation_id,),
            )
        }
        conn.commit()
    finally:
        conn.close()
    reclassified = False
    outcome = SaveOutcome('pending', 'not sent')
    for _round in range(3):
        if field_changes is None:
            changes = _analyze_observation_field_changes(guarded, remote, remote)
        else:
            changes = field_changes
        classification = classify_units(changes)
        if BUNDLE_IDENTITY not in classification.decisions and tuple_enrichment_due(guarded, remote):
            # The identity keys agree (the tuple is no part of them), but the
            # cloud row lacks this desktop's provider tuple: send it once.
            classification = Classification(
                {**classification.decisions, BUNDLE_IDENTITY: DECISION_SEND}, classification.field_changes,
            )
        # No user decides an ordinary push: its dependents follow the
        # automatic plan's rules (a dependent this device changed travels
        # with its dependency; one the cloud changed is never replaced
        # unseen, the pair is reviewed).
        decisions = dict(classification.decisions)
        _apply_dependent_rules(guarded, remote, classification.decisions, decisions, {}, set(decisions),
                               classification.field_changes)
        classification = Classification(decisions, classification.field_changes)
        # (Round 10: any open review, read or not. Under the review rule the
        # push neither sends nor applies a reviewed unit, so a difference in
        # one is the review, reported to the user, never a quiet settle.)
        all_reviews = _open_review_units(observation_id)
        blocked = {
            unit for unit, decision in classification.decisions.items()
            if decision in {DECISION_SEND, DECISION_APPLY_REMOTE}
            and (state.WHOLE_ROW_REVIEW in all_reviews or _b2_review_units({unit}) & all_reviews)
        }
        if 'species_guess' in all_reviews and str(guarded.get('species_guess') or '').strip() \
                != str(remote.get('species_guess') or '').strip():
            # The guess is no unit (D0 §1.4): a reviewed one that differs is
            # the review too.
            blocked.add('species_guess')
        if blocked:
            unread = state.WHOLE_ROW_REVIEW in unread_reviews or bool(_b2_review_units(blocked) & unread_reviews)
            return SaveOutcome('review', 'unread_review' if unread else 'reviewed_unit',
                               review_units=blocked, classified_row=dict(remote))
        if classification.conflicts:
            _open_review(observation_id, classification.conflicts, ['push_blocked', 'unit_conflict'])
            return SaveOutcome('review', 'unit_conflict', review_units=classification.conflicts,
                               classified_row=dict(remote))
        outcome = send_save(client, guard, guarded, remote, classification, withhold_identity=withhold_identity,
                            baseline_obs=baseline_obs)
        if outcome.status == 'refused' and not withhold_identity:
            withhold_identity = True
            continue
        if outcome.status == 'pending' and outcome.detail == 'conflict' and not reclassified \
                and outcome.acknowledged_row:
            reclassified = True
            remote = dict(outcome.acknowledged_row)
            field_changes = _analyze_observation_field_changes(local, remote, baseline_obs or {})
            continue
        return outcome
    return outcome


# ── Explicit conflict resolution (one executor, audit §7.3) ──────────────

CHOICE_LOCAL = 'local'
CHOICE_CLOUD = 'cloud'
#: The choice key of the independent guess (no save input, D0 §1.4; until
#: C3 derives it): ``cloud`` takes the cloud's guess locally, ``local``
#: keeps the desktop's and its previous baseline.
GUESS_CHOICE = 'species_guess'


class ResolutionConflictError(CloudSyncError):
    """The cloud row changed after the resolution read it: nothing more was
    written, and the review stays open for the user to reopen."""

    def __init__(self, observation_id: int, row: dict | None = None):
        super().__init__(
            f'Observation {int(observation_id)}: the Sporely Cloud copy changed while this conflict '
            f'was being resolved. Nothing more was written; reopen the conflict to see the new values.'
        )
        self.observation_id = int(observation_id)
        self.row = dict(row or {})


_DEPENDENT_PAIRS = ((BUNDLE_GEOGRAPHY, BUNDLE_POINT), (BUNDLE_ASSESSMENT, BUNDLE_IDENTITY))


def dependency_replaces_dependent(dependency: str, local: dict, remote: dict) -> bool:
    """Whether sending the local ``dependency`` replaces its dependent on
    the server: a taxon replacement (D0 §4.4: the save then carries the
    assessment, the local one or a clear) or a horizontal move (D0 §5.1:
    the country and region are cleared unless sent)."""
    if dependency == BUNDLE_IDENTITY:
        operation = build_identity_operation(local)
        if _restates_cloud_concept(operation, remote):
            return False        # the save restates the cloud's own concept
        return not _same_taxon(_requested_identity_columns(operation), remote)
    if dependency == BUNDLE_POINT:
        return (_number(local.get('gps_latitude')), _number(local.get('gps_longitude'))) != (
            _number(remote.get('gps_latitude')), _number(remote.get('gps_longitude')))
    return False


def _replacing_fields(dependency: str, names) -> bool:
    """Whether a change of these fields replaces the dependency's dependent
    (D0 §4.4: any identity change; D0 §5.1: a horizontal move, never a
    provenance, altitude or accuracy change at the same point)."""
    names = {str(name) for name in names}
    if dependency == BUNDLE_POINT:
        return bool(names & {'gps_latitude', 'gps_longitude'})
    return any(field_unit(name) == dependency for name in names)


def hold_dependencies_of_local_dependents(field_changes: dict) -> set[str]:
    """Hold a cloud change of a dependency or its dependent while this
    device changed the other (D0 §4.4, §5.3).

    A pull that applied the cloud's taxon (or point) under an assessment (or
    country) this device changed for the old one would leave that dependent
    pending against the new dependency (the next push would send it alone,
    onto a taxon or point it was never meant for); one that applied the
    cloud's assessment (or country) under this device's new taxon (or point)
    would make the cloud's dependent look like this device's own. Those
    remote-only fields become conflicts instead: nothing applied, no
    baseline advanced, the pair reviewed together (the review dialog shows
    the dependency, ``_surface_automatically_held_units``). Mutates
    ``field_changes``; returns the fields moved."""
    local_fields = set(field_changes.get('local_only_fields') or ()) | set(
        field_changes.get('conflict_fields') or ())
    remote_only = list(field_changes.get('remote_only_fields') or ())
    moved: set[str] = set()
    kept: set[str] = set()

    def field_unit(name):           # the region follows the country (D0 §5)
        return BUNDLE_GEOGRAPHY if str(name) == 'region_id' else _field_unit(str(name))

    for dependent, dependency in _DEPENDENT_PAIRS:
        remote_dependency = [name for name in remote_only if field_unit(str(name)) == dependency]
        remote_dependent = [name for name in remote_only if field_unit(str(name)) == dependent]
        local_dependency = [name for name in local_fields if field_unit(str(name)) == dependency]
        held = bool(
            (any(field_unit(str(name)) == dependent for name in local_fields)
             and _replacing_fields(dependency, remote_dependency))
            or (remote_dependent and _replacing_fields(dependency, local_dependency))
        )
        if held:
            # The pair is held whole: no field of either unit is applied
            # apart from the other (an assessment's category and its
            # per-country values are one unit).
            moved |= set(remote_dependency) | set(remote_dependent)
        if _replacing_fields(dependency, local_dependency):
            # A dependent both sides changed alike beside this device's new
            # taxon or point keeps its baseline: it is still the evidence
            # that this device changed it with the dependency (the push then
            # carries it instead of clearing it as the old one's).
            kept |= {name for name in field_changes.get('shared_same_fields') or ()
                     if field_unit(str(name)) == dependent}
    # A unit is decided whole (D0 §1): a cloud field of a unit this device
    # changed in another field (a web species beside a desktop genus) is
    # never applied apart from it, which would assemble a value neither
    # side chose.
    local_units = {field_unit(str(name)) for name in local_fields} - {None}
    moved |= {name for name in remote_only if field_unit(str(name)) in local_units}
    if kept:
        field_changes['baseline_kept_fields'] = sorted(kept)
    if moved:
        field_changes['remote_only_fields'] = [name for name in remote_only if name not in moved]
        field_changes['conflict_fields'] = [*(field_changes.get('conflict_fields') or ()), *sorted(moved)]
    return moved


def _apply_dependent_rules(local: dict, remote: dict, classified: dict[str, str],
                           decisions: dict[str, str], choices: dict[str, str],
                           automatic, field_changes: dict | None = None,
                           shown=frozenset()) -> None:
    """A dependent (an assessment, a country) travels with the side of its
    dependency (the identity, the point), and nothing a side changed is ever
    dropped without a user's choice (D0 §4.4, §5.3).

    - A dependency sent from this device carries the dependent this device
      changed (also one both sides changed alike). A dependent the cloud
      changed is replaced by the server only on a user's choice; under the
      gate's automatic plan or the ordinary push (no user saw it) the pair
      stays in review.
    - A dependency taken from the cloud brings a dependent only the cloud
      changed; over a local dependent change it takes the cloud's only when
      a user chose the dependency, otherwise the pair stays in review, so
      the dependency's baseline never advances under a pending local
      dependent.
    - A dependent decided for a dependency the resolution leaves undecided
      is held in review; one both sides changed alike keeps its baseline.
    - A dependent the user chose on its own dialog row (``shown``) is the
      user's: it is never overridden or held (a cloud dependent chosen with
      this device's dependency is restated by the save). Any other explicit
      choice (a preset's) that contradicts its dependency's side keeps the
      pair in review.
    """
    changes = field_changes or {}

    def touched(keys) -> bool:
        # (the region follows the country, D0 §5)
        return any((BUNDLE_GEOGRAPHY if str(name) == 'region_id' else field_unit(str(name))) == dependent
                   for key in keys for name in changes.get(key) or ())

    for dependent, dependency in _DEPENDENT_PAIRS:
        dependency_decision = decisions.get(dependency)
        if classified.get(dependent) is None and decisions.get(dependent) is None and not (
                field_changes is not None and touched(('local_only_fields', 'conflict_fields',
                                                      'shared_same_fields', 'remote_only_fields'))):
            continue
        current = decisions.get(dependent)
        chosen = choices.get(dependent) is not None and dependent not in automatic
        on_row = chosen and dependent in shown
        by_user = dependency not in automatic
        if field_changes is not None:
            # The dependent's own fields, not the hold ``classify_units``
            # lays on it for its dependency.
            local_side = touched(('local_only_fields', 'conflict_fields', 'shared_same_fields'))
            cloud_side = touched(('remote_only_fields', 'conflict_fields'))
            only_shared = touched(('shared_same_fields',)) and not touched(
                ('local_only_fields', 'conflict_fields', 'remote_only_fields'))
        else:
            own = classified.get(dependent)
            local_side = own in {DECISION_SEND, DECISION_CONFLICT, DECISION_SHARED_SAME}
            cloud_side = own in {DECISION_APPLY_REMOTE, DECISION_CONFLICT}
            only_shared = own == DECISION_SHARED_SAME
        two_sided = local_side and cloud_side

        def hold() -> None:
            decisions[dependency] = DECISION_CONFLICT
            decisions[dependent] = DECISION_CONFLICT

        if dependency_decision == DECISION_SEND:
            replaces = dependency_replaces_dependent(dependency, local, remote)
            if on_row and current == DECISION_SEND and not local_side and replaces:
                # This device's side of an assessment or country it never
                # changed is the old taxon's or point's: the replacement
                # clears it (D0 §4.4, §5.1), as the dialog row shows.
                decisions[dependent] = DECISION_WITHHELD
                continue
            if current == DECISION_SEND or on_row:
                continue
            if chosen and current == DECISION_APPLY_REMOTE:
                # A preset's cloud dependent against this device's
                # dependency, which would replace it: never both unseen.
                if replaces:
                    hold()
                continue
            if local_side and not cloud_side:
                decisions[dependent] = DECISION_SEND
            elif two_sided and by_user:
                decisions[dependent] = DECISION_SEND
            elif cloud_side and replaces and not by_user:
                hold()
        elif dependency_decision == DECISION_APPLY_REMOTE:
            replaces = dependency_replaces_dependent(dependency, local, remote)
            if on_row or current == DECISION_APPLY_REMOTE:
                continue
            if current == DECISION_SEND:
                # A preset's local dependent against the cloud's dependency:
                # held, unless the dependency stays the same taxon or point
                # (then the dependent travels alone).
                if replaces:
                    hold()
                continue
            if cloud_side and not local_side and not chosen:
                # Only the cloud changed it: it comes with its dependency.
                decisions[dependent] = DECISION_APPLY_REMOTE
            elif local_side and not only_shared and (replaces or two_sided):
                if by_user and not chosen:
                    decisions[dependent] = DECISION_APPLY_REMOTE
                else:
                    hold()
        elif dependency_decision in {DECISION_CONFLICT, DECISION_WITHHELD}:
            if current in {DECISION_SEND, DECISION_APPLY_REMOTE}:
                # A dependent decided for a dependency the resolution leaves
                # undecided would land beside the other side's dependency.
                decisions[dependent] = DECISION_CONFLICT
            elif current == DECISION_SHARED_SAME:
                # Both sides agree on it, but it is still the evidence that
                # this device changed it with its dependency: its baseline
                # stays until the dependency is decided.
                decisions[dependent] = DECISION_WITHHELD


def resolution_classification(local: dict, remote: dict, baseline_obs: dict | None,
                              choices: dict[str, str], *,
                              automatic: set[str] | frozenset[str] = frozenset(),
                              shown: set[str] | frozenset[str] = frozenset(),
                              adoption: bool = False,
                              ) -> tuple[Classification, set[str]]:
    """The unit decisions of an explicit resolution, and the units it leaves
    under review.

    The three-way classification against the baseline (an unknown base reads
    against the cloud row itself: every difference is then the user's to
    choose) with the user's choices laid over it: ``local`` sends the unit,
    ``cloud`` applies the acknowledged cloud unit. A unit the resolution did
    not choose keeps its classified decision when that is a conflict (the
    review stays open for it) and is otherwise withheld: its baseline stays
    and ordinary sync handles it after the review. A choice no user saw
    (``automatic``: the gate's automatic plan) never decides a unit changed
    on both sides.
    """
    from utils.cloud_sync_impl.push_payloads import _analyze_observation_field_changes

    base = baseline_obs if baseline_obs else remote
    classified = classify_units(_analyze_observation_field_changes(local, remote, base))
    decisions: dict[str, str] = {}
    for unit, decision in classified.decisions.items():
        if not baseline_obs and decision in {DECISION_SEND, DECISION_APPLY_REMOTE}:
            # An unknown base proves no side's change (intent spec §3.1
            # rule 2): every difference is the user's to decide.
            decision = DECISION_CONFLICT
        choice = choices.get(unit)
        if decision == DECISION_CONFLICT and unit in automatic:
            choice = None
        if decision == DECISION_SHARED_SAME:
            decisions[unit] = decision
        elif choice == CHOICE_LOCAL:
            decisions[unit] = DECISION_SEND
        elif choice == CHOICE_CLOUD:
            decisions[unit] = DECISION_APPLY_REMOTE
        elif decision == DECISION_CONFLICT:
            decisions[unit] = DECISION_CONFLICT
        else:
            decisions[unit] = DECISION_WITHHELD
    _apply_dependent_rules(local, remote, classified.decisions, decisions, choices, automatic,
                           classified.field_changes, shown)
    if adoption:
        # An adoption review (a resolution's link to the keyed copy): the
        # judged copy is no common base, so a difference the resolution did
        # not choose is no one-sided change; it stays in review.
        for unit, decision in list(decisions.items()):
            if decision in {DECISION_SEND, DECISION_APPLY_REMOTE, DECISION_WITHHELD} \
                    and (choices.get(unit) is None or unit in automatic) \
                    and not any(dep == unit and decisions.get(dependency) in {DECISION_SEND, DECISION_APPLY_REMOTE}
                                and choices.get(dependency) is not None
                                for dep, dependency in _DEPENDENT_PAIRS):
                decisions[unit] = DECISION_CONFLICT
    review = {unit for unit, decision in decisions.items() if decision == DECISION_CONFLICT}
    guess_keys = ('conflict_fields', 'local_only_fields', 'remote_only_fields') if adoption else ('conflict_fields',)
    if 'species_guess' in {name for key in guess_keys for name in classified.field_changes.get(key) or ()} \
            and GUESS_CHOICE not in choices \
            and (choices.get(BUNDLE_IDENTITY) is None or BUNDLE_IDENTITY in automatic):
        # The guess is no save input (D0 §1.4) and no unit of its own: a guess
        # both sides changed keeps the identity review open until the user
        # decides the identity (C3 derives the guess).
        review.add(BUNDLE_IDENTITY)
    return Classification(decisions, classified.field_changes), review


def _resolution_state(observation_id: int, cloud_id: str, remote: dict,
                      start: SyncGuard | None) -> tuple[SyncGuard, dict, dict | None]:
    """The checks every write of a resolution starts with, and what it
    decides on: the guard, the local row (location precision guarded) and
    the stored baseline. Refused when the read has no ``row_version``, an
    earlier save is outstanding, the link changed, or the user edited the
    row since the resolution began (``start``)."""
    from utils.cloud_sync_impl.baseline import _load_cloud_observation_snapshot, _parse_cloud_observation_snapshot
    from utils.cloud_sync_impl.location_precision import _guard_local_location_precision
    from utils.cloud_sync_impl.sync_commit import read_guard

    if not isinstance(remote, dict) or remote.get('row_version') is None or remote.get('id') is None:
        raise CloudSyncError(
            f'Observation {observation_id}: the cloud row was not read with its row_version; '
            f'reopen the conflict'
        )
    if load_outstanding_save_attempt(observation_id) is not None:
        raise CloudSyncError(
            f'Observation {observation_id}: an earlier cloud save is still being settled; '
            f'sync once more, then reopen the conflict'
        )
    guard = read_guard(observation_id)
    local = _local_row(observation_id)
    if guard is None or local is None:
        raise CloudSyncError(f'Local observation {observation_id} not found')
    if (guard.cloud_id or '') != str(cloud_id):
        raise CloudSyncError(
            f'Observation {observation_id} is no longer linked to cloud {cloud_id}; reopen the conflict'
        )
    if start is not None and int(guard.edit_seq) != int(start.edit_seq):
        # The user edited the observation while the resolution ran: the
        # values reviewed are not the values held now. Nothing is decided.
        raise CloudSyncError(
            f'Observation {observation_id} was edited on this device while the conflict was being '
            f'resolved; reopen the conflict'
        )
    baseline_obs = _parse_cloud_observation_snapshot(
        _load_cloud_observation_snapshot(str(cloud_id))
    ).get('observation') or None
    return guard, _guard_local_location_precision(local, remote, baseline_obs), baseline_obs


def save_resolution(client, local_id: int, cloud_id: str, remote: dict, choices: dict[str, str], *,
                    review_after: set[str] = frozenset(), resolution: dict | None = None,
                    automatic: set[str] | frozenset[str] = frozenset(),
                    shown: set[str] | frozenset[str] = frozenset(),
                    start: SyncGuard | None = None) -> SaveOutcome:
    """The field step of every conflict resolution: one ``save_observation``.

    ``remote`` is the resolution's read of the cloud row (with
    ``row_version``; an explicit resolution never decides on an unknown base
    without a read). ``choices`` maps D0 units to ``local`` / ``cloud``.
    Every local choice travels in one save at that version; every cloud
    choice is applied locally from the acknowledged row, in the transaction
    that consumes the attempt and ends the review (or leaves ``review_after``
    and the unchosen conflicts open). With nothing to send, the read itself
    is acknowledged.

    The user chose: the explicit-clear identity rule and the unread-review
    block do not apply (the clear rule still binds an identity choice of the
    gate's automatic plan, ``automatic``). A ``conflict`` answer raises
    ``ResolutionConflictError`` (nothing more written, the review open); a
    refused identity is recorded and the rest is saved as in the push.
    """
    from utils.cloud_sync_impl.sync_commit import read_guard

    observation_id = int(local_id)
    guard, guarded, baseline_obs = _resolution_state(observation_id, cloud_id, remote, start)
    classification, conflicts = resolution_classification(guarded, remote, baseline_obs, choices,
                                                          automatic=automatic, shown=shown,
                                                          adoption=_adoption_review_is_open(observation_id))
    review = set(review_after) | conflicts
    if save_pause_until() is not None:
        return SaveOutcome('paused', 'save_budget_paused')
    # What a later settle needs to finish this resolution the same way
    # (D0 §3.6): the guess choice, the child work read before the media step
    # and the plan's media decisions for the baseline.
    resolution = dict(resolution or {})
    extra: dict = {}
    if choices.get(GUESS_CHOICE) in {CHOICE_LOCAL, CHOICE_CLOUD}:
        extra['guess_choice'] = choices[GUESS_CHOICE]
        # The guess the choice was made over: an edit of it during the save
        # is kept (and reviewed), never replaced by the cloud's.
        extra['captured_guess'] = guarded.get('species_guess')
    if start is not None:
        extra['child_pending'] = start.child_pending
        resolution.setdefault('child_pending', start.child_pending)
    extra['settle_children'] = bool(resolution.get('settle_children'))
    # A user's resolution (not the gate's purely automatic plan, which must
    # leave every reviewed unit and its review alone).
    extra['explicit_resolution'] = in_resolution_scope()
    if in_resolution_scope():
        # The reviews it showed: a later settle decides only these.
        extra['shown_reviews'] = shown_reviews(observation_id)
    if (resolution or {}).get('known_reviews') is not None:
        extra['known_reviews'] = sorted(resolution['known_reviews'])
    snapshot = resolution.get('snapshot') or {}
    persisted = {}
    if snapshot.get('accepted_asymmetry') is not None:
        persisted['accepted_asymmetry'] = _json_value(snapshot['accepted_asymmetry'])
    if snapshot.get('withhold_image_ids'):
        persisted['withhold_image_ids'] = sorted(str(i) for i in snapshot['withhold_image_ids'])
    if snapshot:
        extra['resolution_snapshot'] = persisted
    # Only a user's choice of this device's identity sets the explicit-clear
    # rule aside; a choice of the gate's automatic plan (no user saw it) is
    # bound by it like the ordinary push.
    explicit = BUNDLE_IDENTITY not in automatic
    withhold_identity = False
    for _round in range(2):
        outcome = send_save(client, guard, guarded, remote, classification,
                            withhold_identity=withhold_identity, baseline_obs=baseline_obs,
                            explicit=explicit, review_after=review, resolution=resolution,
                            attempt_extra=extra)
        if outcome.status == 'refused' and not withhold_identity:
            withhold_identity = True
            refreshed = read_guard(observation_id)
            if refreshed is None:
                return outcome
            if int(refreshed.edit_seq) != int(guard.edit_seq):
                # Edited while the refused save ran: the reduced save would
                # carry the values read before the edit. Nothing more is
                # decided; the review stays for the user to reopen.
                raise CloudSyncError(
                    f'Observation {observation_id} was edited on this device while the conflict was being '
                    f'resolved; reopen the conflict'
                )
            guard = refreshed
            continue
        if outcome.status == 'pending' and outcome.detail == 'conflict':
            raise ResolutionConflictError(observation_id, outcome.acknowledged_row)
        break
    if outcome.settled:
        # A review the resolution leaves (field units it held, undecided
        # media, a unit the acknowledgement kept): the save landed, but the
        # conflict is not settled. Nor is it after a user edit made while it
        # ran (that edit is pending for the next sync).
        outcome.review_units = set(outcome.review_units) | set(conflicts) | _open_review_units(observation_id)
        after = read_guard(observation_id)
        if after is not None and int(after.edit_seq) != int(guard.edit_seq):
            outcome.review_units.add('edited_during_resolution')
        answer = outcome.answer
        if answer is not None and answer.status not in {wire.UPDATED, wire.NO_CHANGE}:
            # A replay: the cloud row moved on after the acknowledged save,
            # so the sides are not known to agree.
            acknowledged = (answer.original or {}).get('acknowledged_row_version')
            current = (answer.row or {}).get('row_version')
            if acknowledged is not None and current is not None and int(current) > int(acknowledged):
                outcome.review_units.add('cloud_changed_since')
    return outcome


def _not_recorded(observation_id: int, recorded, *, report_review: bool = True,
                  remote: dict | None = None) -> SaveOutcome:
    """A save the attempt store refused. A push refused by the review rule is
    the review, reported as one (an open review never only waits in the
    log); a resolution's refused part stays pending in its open review."""
    if recorded.reason == 'review' and report_review:
        # The classified row lets the push still save a privacy narrowing.
        return SaveOutcome('review', 'reviewed_unit', review_units=_open_review_units(int(observation_id)),
                           classified_row=dict(remote) if remote is not None and 'row_version' in remote else None)
    return SaveOutcome('pending', f'not recorded ({recorded.reason})')


def _reviews_recorded_since(observation_id: int, since) -> set[str]:
    if not since:
        return set()
    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT unit FROM observation_sync_reviews WHERE observation_id = ? AND recorded_at > ?",
            (int(observation_id), str(since)),
        ).fetchall()
    finally:
        conn.close()
    return {state._review_unit_name(row[0]) for row in rows}


def _adoption_review_is_open(observation_id: int) -> bool:
    conn = get_connection()
    try:
        return bool(state.adoption_review_open(conn.cursor(), int(observation_id)))
    finally:
        conn.close()


def _open_review_units(observation_id: int, *, except_reason: str | None = None) -> set[str]:
    conn = get_connection()
    try:
        if except_reason is None:
            return set(state.review_units(conn.cursor(), int(observation_id)))
        rows = conn.execute(
            "SELECT unit, reasons FROM observation_sync_reviews WHERE observation_id = ?", (int(observation_id),),
        ).fetchall()
    finally:
        conn.close()
    units = set()
    for unit, reasons in rows:
        try:
            listed = json.loads(reasons or '[]')
        except (TypeError, ValueError):
            listed = []
        if except_reason not in (listed if isinstance(listed, list) else []):
            units.add(state._review_unit_name(unit))
    return units


# ── Visibility narrowing under review (D0 §8) ────────────────────────────

SCOPE_VISIBILITY_ONLY = 'visibility_only'
NARROWING_STOPPED = 'privacy_narrowing_stopped'
NARROWING_SAVED = 'privacy_narrowing_saved'
_VISIBILITY_UNIT = 'visibility'
_VISIBILITY_RANK = {'private': 0, 'friends': 1, 'public': 2}


def _cloud_visibility(value) -> str | None:
    text = str(value or '').strip().lower()
    return text if text in _VISIBILITY_RANK else None


def _narrowing_intent_marker(observation_id: int) -> str:
    """The user's visibility edit the narrowing carries (its intent id):
    a stopped narrowing is never restarted for the same edit."""
    conn = get_connection()
    try:
        row = conn.execute(
            "SELECT intent_id FROM observation_sync_intents WHERE observation_id = ? AND unit = ?",
            (int(observation_id), state.unit_for_column('sharing_scope') or _VISIBILITY_UNIT),
        ).fetchone()
        conn.commit()
    finally:
        conn.close()
    return f'intent:{row[0]}' if row else 'intent:none'


def _narrowing_done_for(observation_id: int, marker: str) -> bool:
    """Whether this visibility edit already ended its narrowing: saved, or
    stopped (D0 §8). Either is terminal for the edit."""
    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT reasons FROM observation_sync_reviews WHERE observation_id = ? AND unit = ?",
            (int(observation_id), _visibility_review_unit()),
        ).fetchall()
        conn.commit()
    finally:
        conn.close()
    for (reasons,) in rows:
        try:
            values = json.loads(reasons) if reasons else []
        except (TypeError, ValueError):
            values = []
        if marker in values and ({NARROWING_STOPPED, NARROWING_SAVED} & set(values)):
            return True
    return False


def _visibility_review_unit() -> str:
    return state.unit_for_column('sharing_scope') or _VISIBILITY_UNIT


def _narrowing_stop(attempt: dict, audience: str | None) -> tuple[set[str], list[str]]:
    """The review a stopped narrowing leaves: the visibility unit, with the
    edit it carried and the audience found."""
    return {_visibility_review_unit()}, [
        NARROWING_STOPPED, str(attempt.get('narrowing_marker') or 'intent:none'),
        f'cloud_audience:{audience or "unknown"}',
    ]


def _acknowledge_visibility_only(current_guard: SyncGuard, attempt: dict) -> bool:
    """A narrowing's answer (live, replayed or settled): only the visibility
    unit was saved. No baseline is written (the rest of the row is under
    review, and a baseline from this row would read the cloud's other edits
    as seen); the attempt is consumed, the edit is marked done (never
    narrowed again, even if the web widens the audience later), and the row
    stays pending."""
    guard = SyncGuard(
        int(current_guard.observation_id), int(current_guard.edit_seq), current_guard.cloud_id,
        int(current_guard.link_generation), current_guard.child_pending, attempt.get('baseline_revision'),
    )
    result = commit_sync_result(
        guard, hold=True, acknowledge_attempt=str(attempt['mutation_id']),
        review={_visibility_review_unit()},
        review_reasons=[NARROWING_SAVED, str(attempt.get('narrowing_marker') or 'intent:none')],
    )
    return bool(result.committed)


@dataclass
class NarrowingOutcome:
    status: str                      # 'saved', 'stopped', 'pending', 'failed'
    detail: str = ''
    audience: str | None = None      # the cloud audience last observed


def _narrowing_target(local: dict, remote: dict) -> tuple[str | None, str | None]:
    """``(target, observed)``: the local audience when it is strictly
    narrower than the cloud audience read, else ``(None, observed)``."""
    from utils.cloud_sync_impl.push_payloads import _observation_push_payload

    target = _cloud_visibility(_observation_push_payload(local, local=True).get('visibility'))
    observed = _cloud_visibility(remote.get('visibility'))
    if target is None or observed is None or _VISIBILITY_RANK[target] >= _VISIBILITY_RANK[observed]:
        return None, observed
    return target, observed


def _send_visibility_only(client, guard: SyncGuard, local: dict, remote: dict, target: str,
                          marker: str) -> SaveOutcome:
    """Record and send ``save_observation(p_changes => {visibility})`` at the
    read version, once (D0 §8). Its answer is acknowledged for the
    visibility unit alone (``_acknowledge_visibility_only``); a conflict or
    a quota refusal stops it for ``marker``'s edit."""
    request = wire.SaveRequest(
        cloud_id=wire.wire_id(remote['id']), expected_row_version=int(remote['row_version']),
        mutation_id=wire.new_mutation_id(), changes={'visibility': target},
    )
    classification = Classification({_VISIBILITY_UNIT: DECISION_SEND}, {})
    attempt = new_attempt(guard, request, classification, local, remote, {_VISIBILITY_UNIT})
    attempt['scope'] = SCOPE_VISIBILITY_ONLY
    attempt['narrowing_marker'] = marker
    recorded = record_save_attempt(guard, attempt)
    if not recorded:
        return SaveOutcome('pending', f'not recorded ({recorded.reason})')
    answer = _dispatch(client, int(guard.observation_id), attempt)
    return handle_answer(client, int(guard.observation_id), attempt, answer, local=local)


def save_visibility_narrowing(client, guard: SyncGuard, local: dict, remote: dict) -> NarrowingOutcome | None:
    """A strictly narrower local visibility, saved alone while the rest of
    the row waits for review (D0 §8, audit §7.1.6): ``save_observation(
    p_changes => {visibility})`` at the classified version, sent once.

    Used in every review state of the push (a field or bundle conflict, an
    unread review, a row without a baseline, the identity contradiction);
    no other unit is decided or baselined. The caller has already let an
    outstanding attempt of the row go first; a persisted save-budget pause
    holds the narrowing too.

    ``None`` when there is nothing to narrow (the cloud is already at or
    below the local audience) or no recorded visibility edit authorizes it.
    ``conflict`` (the cloud changed since the read) and a quota refusal stop
    the narrowing: the review shows the audience found and the same edit
    never restarts it automatically.
    """
    observation_id = int(guard.observation_id)
    target, observed = _narrowing_target(local, remote)
    if target is None:
        return None
    if remote.get('row_version') is None or remote.get('id') is None:
        return NarrowingOutcome('failed', 'no_row_version', observed)
    marker = _narrowing_intent_marker(observation_id)
    if marker == 'intent:none':
        # No recorded edit of the visibility: a value difference alone never
        # authorizes a narrowing (D0 §8).
        return None
    if _narrowing_done_for(observation_id, marker):
        return NarrowingOutcome('stopped', 'ended_earlier', observed)
    if save_pause_until() is not None:
        return NarrowingOutcome('pending', 'save_budget_paused', observed)
    outcome = _send_visibility_only(client, guard, local, remote, target, marker)
    if outcome.detail == 'conflict':
        found = _cloud_visibility((outcome.acknowledged_row or {}).get('visibility'))
        return NarrowingOutcome('stopped', 'conflict', found)
    if outcome.status == 'failed' and outcome.detail == wire.PRIVACY_QUOTA:
        return NarrowingOutcome('stopped', 'privacy_quota', observed)
    if outcome.status == 'acknowledged':
        return NarrowingOutcome('saved', outcome.detail, target)
    if outcome.status == 'failed':
        return NarrowingOutcome('failed', outcome.detail, observed)
    return NarrowingOutcome('pending', outcome.detail, observed)


@dataclass
class ResolutionNarrowing:
    """The narrowing step of a resolution (``narrow_resolution_visibility``)."""

    remote: dict                     # the cloud row the rest of the resolution is saved against
    outcome: SaveOutcome | None = None   # None: the resolution narrows nothing

    @property
    def landed(self) -> bool:
        return self.outcome is None or self.outcome.settled


def narrow_resolution_visibility(client, local_id: int, cloud_id: str, remote: dict, choices: dict[str, str], *,
                                 automatic: set[str] | frozenset[str] = frozenset(),
                                 start: SyncGuard | None = None) -> ResolutionNarrowing:
    """The first write of a resolution that narrows the audience (owner
    decision 2026-12-17, the contract's "Resolution order" paragraph).

    When the resolution's choices send a visibility strictly narrower than
    the cloud audience read, that visibility is saved alone, versioned at
    the resolution's read, before any media operation: a photo, its
    metadata, a measurement or the public spore mosaic is never written
    while the cloud row still has the wider audience. Only a landed
    narrowing (``updated``/``no_change``, acknowledged for the visibility
    unit alone) lets the resolution go on; the rest of its fields are then
    saved against the row it returned. Any other answer stops the
    resolution before its media step: ``conflict`` (the caller raises
    ``ResolutionConflictError``), a quota refusal, a 429 (the attempt waits
    or the owner's saves pause) or an unknown outcome (settled by a later
    sync). The user chose this visibility, so no recorded edit is required
    and an earlier stopped narrowing does not hold it back.

    A widening, or a visibility the resolution does not send, keeps the
    order media → save.
    """
    observation_id = int(local_id)
    if _narrowing_target(_local_row(observation_id) or {}, remote or {})[0] is None:
        # Nothing narrower is pending: the resolution keeps its order.
        return ResolutionNarrowing(dict(remote or {}))
    guard, guarded, baseline_obs = _resolution_state(observation_id, cloud_id, remote, start)
    classification, _review = resolution_classification(guarded, remote, baseline_obs, choices,
                                                         automatic=automatic)
    target, _observed = _narrowing_target(guarded, remote)
    decision = classification.decisions.get(_VISIBILITY_UNIT)
    if target is None or decision == DECISION_APPLY_REMOTE:
        # Nothing narrower is pending, or the user chose the cloud's audience.
        return ResolutionNarrowing(dict(remote))
    marker = _narrowing_intent_marker(observation_id)
    if decision != DECISION_SEND:
        # The local audience is narrower, but this resolution does not
        # decide it (left in review, or not chosen): its media would go out
        # under the wider cloud audience. Held until the visibility is
        # decided or the push's narrowing lands.
        return ResolutionNarrowing(dict(remote), SaveOutcome('pending', 'visibility_undecided'))
    if _VISIBILITY_UNIT in automatic and (marker == 'intent:none' or _narrowing_done_for(observation_id, marker)):
        # No user saw this choice (the gate's automatic plan): the automatic
        # narrowing rules hold (D0 §8: a recorded edit, never restarted
        # after it stopped or landed), and its media waits too.
        return ResolutionNarrowing(dict(remote), SaveOutcome('pending', 'narrowing_not_automatic'))
    if save_pause_until() is not None:
        return ResolutionNarrowing(dict(remote), SaveOutcome('paused', 'save_budget_paused'))
    outcome = _send_visibility_only(client, guard, guarded, remote, target, marker)
    if not (outcome.settled and outcome.acknowledged_row):
        return ResolutionNarrowing(dict(remote), outcome)
    current = (outcome.answer.row if outcome.answer is not None else None) or {}
    acknowledged = dict(outcome.acknowledged_row)
    if current and current.get('row_version') is not None \
            and current.get('row_version') != acknowledged.get('row_version'):
        # A replay (the first answer was lost): the cloud moved after the
        # narrowing, possibly widening it again. The narrowing is consumed,
        # but no media may follow on that evidence; the user reopens.
        return ResolutionNarrowing(dict(remote), SaveOutcome('pending', 'conflict', outcome.answer,
                                                             acknowledged_row=dict(current)))
    return ResolutionNarrowing(acknowledged, outcome)


def child_writes_held_for_privacy(observation_id: int) -> bool:
    """Whether the repair passes of a push (measurement and spore-summary
    reconciliation) must leave this observation's children alone: a review
    holding them (the review rule), or :func:`privacy_hold`. (S4: the
    remaining legacy callers; the child writer checks ``privacy_hold`` in
    its own authorization transaction.)"""
    observation_id = int(observation_id)
    if children_locked(observation_id):
        # A review holding the children (an adoption, a media conflict, the
        # whole row): no automatic path writes any of them (the review rule).
        return True
    conn = get_connection()
    try:
        held = privacy_hold(conn.cursor(), observation_id)
        conn.commit()
    finally:
        conn.close()
    return bool(held)


def privacy_hold(cursor, observation_id: int, *, authority: str = 'automatic') -> str | None:
    """Why a child write of this observation must wait for a narrower
    disclosure to reach the cloud (owner decision 2026-12-17, V8), read on
    the caller's transaction; ``None`` when nothing holds it: an outstanding
    save, a local audience, Public GPS or spore-data visibility narrower
    than the stored baseline's (a narrowing not yet acknowledged), or,
    without a baseline, an open review.

    S4 bridge: a user's resolution sends only the audience narrowing first
    (``_narrow_resolution_first``), so for ``authority='resolution'`` only
    the audience holds; S5 narrows all three first in every resolution."""
    observation_id = int(observation_id)
    if state.load_save_attempt(cursor, observation_id) is not None:
        return 'an outstanding save'
    cursor.execute('SELECT * FROM observations WHERE id = ?', (observation_id,))
    row = cursor.fetchone()
    if row is None:
        return None
    local = dict(zip([d[0] for d in cursor.description], row))
    cloud_id = str(local.get('cloud_id') or '').strip()
    baseline_obs = None
    if cloud_id:
        try:
            baseline_obs = (json.loads(state.load_baseline(cursor, cloud_id) or '{}') or {}).get('observation')
        except (TypeError, ValueError, AttributeError):
            baseline_obs = None
    if not baseline_obs:
        reviewed = cursor.execute(
            'SELECT 1 FROM observation_sync_reviews WHERE observation_id = ? LIMIT 1', (observation_id,),
        ).fetchone() is not None
        return 'a review of an observation without a baseline' if reviewed else None
    target, _observed = _narrowing_target(local, baseline_obs)
    if target is not None:
        return 'an unacknowledged privacy narrowing'
    if authority == 'resolution':
        return None
    narrower = _narrower_disclosure_fields(local, baseline_obs, cursor=cursor, observation_id=observation_id)
    return f'an unacknowledged narrowing of {", ".join(narrower)}' if narrower else None


_SPORE_DATA_RANK = {'private': 0, 'friends': 1, 'public': 2}


def _narrower_disclosure_fields(local: dict, baseline_obs: dict, *, cursor=None,
                                observation_id: int | None = None) -> list[str]:
    """Public GPS or spore-data visibility locally strictly narrower than the
    acknowledged cloud value (V8: each is a narrowing as the audience is). A
    baseline that does not record the spore-data visibility reads it as the
    cloud's default (public) when the user recorded an edit of it."""
    from utils.cloud_sync_impl.push_payloads import _observation_push_payload

    mine = _observation_push_payload(local, local=True)
    cloud = _observation_push_payload(baseline_obs, local=False)
    fields = []
    if cloud.get('location_public') is True and mine.get('location_public') is False:
        fields.append('Public GPS')
    known = bool(str(baseline_obs.get('spore_data_visibility') or '').strip())
    if not known and cursor is not None and observation_id is not None:
        known = cursor.execute(
            "SELECT 1 FROM observation_sync_intents WHERE observation_id = ? AND unit = 'spore_data_visibility'",
            (int(observation_id),),
        ).fetchone() is not None
    if known and _SPORE_DATA_RANK.get(mine.get('spore_data_visibility'), 2) < \
            _SPORE_DATA_RANK.get(cloud.get('spore_data_visibility'), 2):
        fields.append('spore-data visibility')
    return fields


def needs_identity_phase(local: dict) -> bool:
    """Whether a created observation's identity needs phase 2 (D0 §10): a
    concept or a provider tuple, which only the identity operation writes."""
    from utils.cloud_sync_impl.observation_identity import needs_identity_phase_two

    return needs_identity_phase_two(local)


def save_created_identity(client, guard: SyncGuard, local: dict, created_row: dict) -> SaveOutcome | None:
    """Phase 2 of a create (D0 §10 point 4): the frozen request the create
    marker handed over with the link (the row's attempt), delivered against
    the INSERT's own row (version 1) with its frozen mutation id. ``None``
    when the create has no phase 2."""
    observation_id = int(guard.observation_id)
    attempt = load_outstanding_save_attempt(observation_id)
    if attempt is None or not attempt.get('create_phase_two'):
        return None
    if save_pause_until() is not None:
        return SaveOutcome('pending', 'save_budget_paused')
    outcome = resolve_outstanding(client, observation_id, attempt)
    if outcome.status == 'refused':
        # The rest of the identity: its name where the cloud holds no
        # concept (D0 §4.3); the refused concept stays local and pending.
        classification = Classification({BUNDLE_IDENTITY: DECISION_SEND, BUNDLE_ASSESSMENT: DECISION_SEND}, {})
        outcome = send_save(client, guard, local, created_row, classification, withhold_identity=True)
    return outcome


def drop_unsent_phase_two(observation_id: int, attempt: dict, remote: dict | None) -> bool:
    """D0 §10 point 4: a create's phase 2 runs automatically only against
    version 1. One never handed to the transport, found with the cloud row
    at another version (someone else wrote it first), is dropped unsent: the
    row is then classified like any other, and review decides. ``True`` when
    dropped."""
    if not attempt.get('create_phase_two') or attempt.get('state') != STATE_WAITING \
            or int(attempt.get('deliveries') or 0) != 0 or remote is None:
        return False
    version = remote.get('row_version')
    if version is not None and int(version) == 1:
        return False
    review = None
    if _phase_two_units_empty(remote):
        # The units as phase 1 left them, but above version 1: someone
        # changed them and changed them back (D0 §10 point 3). Never an
        # automatic identity write: review decides.
        review = {BUNDLE_IDENTITY}
    return discard_save_attempt(int(observation_id), str(attempt['mutation_id']), only_if_unsent=True,
                                review=review, review_reasons=['phase_two_row_moved'] if review else None,
                                review_unread=bool(review))


_PHASE_TWO_ROW_COLUMNS = (
    'genus', 'species', 'common_name', 'species_guess', 'selected_sporely_taxon_id',
    'taxon_identity_state', 'taxon_identity_source_system', 'taxon_identity_namespace',
    'taxon_identity_external_id', 'taxon_identity_raw_external_id',
    'red_list_category', 'red_list_categories_json',
)


def _phase_two_units_empty(row: dict) -> bool:
    return all(_text_or_none(row.get(column)) is None if not isinstance(row.get(column), dict)
               else not row.get(column) for column in _PHASE_TWO_ROW_COLUMNS)


def _row_holds_phase_two(attempt: dict, row: dict) -> bool:
    """Whether ``row`` holds what the create's phase 2 writes (D0 §10 point
    3): the identity as sent or under the release fallback, the sent
    assessment and the derived guess."""
    request = attempt.get('request') or {}
    identity = dict(request.get('identity') or {})
    variants = [_requested_identity_columns(identity)]
    if identity.get('action') == 'set_sporely' and identity.get('fallback') == 'external_unresolved':
        variants.append(dict(variants[0], selected_sporely_taxon_id=None, taxon_identity_state='external_unresolved'))
    changes = request.get('changes') or {}
    for column in _ASSESSMENT_FIELDS:
        expected = changes.get(column)
        if _json_value(expected) != _json_value(row.get(column)) and not (
            _text_or_none(expected) is None and _text_or_none(row.get(column)) is None
            and not isinstance(expected, dict) and not isinstance(row.get(column), dict)
        ):
            return False
    for unit in variants:
        genus, species = _text_or_none(unit.get('genus')), _text_or_none(unit.get('species'))
        guess = f'{genus} {species}' if genus and species else None
        if _same_identity(unit, row) and _text_or_none(row.get('species_guess')) == guess:
            return True
    return False


_CREATED_ROWS_ATTR = '_d3_created_rows'


def remember_created_row(client, cloud_id, row: dict) -> None:
    """The INSERT's returned row (the create's acknowledgement, D0 §10)."""
    rows = getattr(client, _CREATED_ROWS_ATTR, None)
    if not isinstance(rows, dict):
        rows = {}
        try:
            setattr(client, _CREATED_ROWS_ATTR, rows)
        except Exception:
            return
    rows[str(cloud_id)] = dict(row or {})


def take_created_row(client, cloud_id) -> dict | None:
    rows = getattr(client, _CREATED_ROWS_ATTR, None)
    if not isinstance(rows, dict):
        return None
    row = rows.pop(str(cloud_id), None)
    return dict(row) if isinstance(row, dict) and row else None
