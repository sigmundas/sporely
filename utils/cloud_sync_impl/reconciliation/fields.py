"""The observation field registry (sync-integrity package C1).

One declaration per observation field says what the field is to sync:
its cloud and local column, who owns it, how its value is normalised,
compared, applied locally and presented for review, which bundle it belongs
to, and whether the conflict-plan executor may write it. Every observation
field list the sync uses derives from this table (plan §8 deletion item 7):

- ``SNAPSHOT_OBSERVATION_FIELDS`` / ``CLASSIFIED_OBSERVATION_FIELDS``: the
  baseline's per-field keys and the three-way per-field pass (formerly a
  hand-kept list in ``values``);
- ``PUSH_PAYLOAD_COLUMNS``: the observation push serializer's columns
  (formerly a hand-kept list in ``push_payloads``);
- ``CONFLICT_DIALOG_FIELDS`` and ``CONFLICT_FIELD_LABELS``: the per-field
  conflict rows (formerly hand-kept in ``conflict_detail``);
- ``PULL_MODEL_FIELDS`` / ``PULL_DIRECT_FIELDS``: the pull's field apply
  (``_remote_observation_update_kwargs`` and ``_remote_observation_extra_values``);
- ``LOCATION_BUNDLE_KEYS``: the conflict plan's location-bundle keys.

It also exports the three column sets of the ``save_observation`` contract
(D0 §1, sporely-web ``private.observation_column_dispositions()``):
``VERSIONED_COLUMNS``, ``SCALAR_INPUT_COLUMNS`` and ``BUNDLE_INPUT_COLUMNS``,
plus the full ``COLUMN_DISPOSITIONS``. ``registry_export()`` is the contract
artifact printed in ``docs/supabase-sync-contract.md``.

Two vocabularies are kept apart on purpose:

- ``ownership``, ``push``, ``apply`` and ``executor_writable`` describe what the
  desktop does **today** (behaviour preserved by C1);
- ``disposition`` and ``unit`` are the D0 target the server already enforces
  in ``save_observation``. Where today's desktop differs (for example
  ``country_code`` and the name columns are still PATCHed as values), the
  registry records both; D3 moves the desktop to the target.

Pure: no SQLite, settings, cloud client, I/O or Qt (enforced by
``tests/test_cloud_sync_reconciliation_purity.py``). It imports nothing from
the project, so every owner can build on it.
"""

from __future__ import annotations

from dataclasses import dataclass

# ── Ownership (what the field is to desktop sync today) ─────────────────────

#: Edited on either side; sent as a value and applied from the cloud.
SYNCED = 'synced'
#: Held and compared, never sent as a value (``region_id``).
PRESERVE_ONLY = 'preserve_only'
#: Computed from other data (``derived_from``); never an independent edit.
DERIVED = 'derived'
#: A cloud bundle member the desktop does not store (altitude, accuracy).
CLOUD_ONLY_BUNDLE = 'cloud_only_bundle'
#: Written only by the server (keys, timestamps, the identity columns the
#: desktop reaches only through the virtual ``taxon_identity`` field).
SERVER_OWNED = 'server_owned'
#: Cloud columns other writers own; desktop sync never reads or writes them.
OUTSIDE_SYNC = 'outside_sync'
#: A local column with no cloud counterpart (see ``LOCAL_ONLY_COLUMNS``).
LOCAL_ONLY = 'local_only'

OWNERSHIPS = frozenset({
    SYNCED, PRESERVE_ONLY, DERIVED, CLOUD_ONLY_BUNDLE, SERVER_OWNED, OUTSIDE_SYNC, LOCAL_ONLY,
})

# ── Push (how today's desktop writes it to the cloud) ───────────────────────

#: Serialized from the same-named local column and PATCHed as a value.
PUSH_VALUE = 'value'
#: Serialized from another local column (``visibility`` from ``sharing_scope``).
PUSH_MAPPED = 'mapped'
#: Serialized for comparison only; removed from every PATCH and POST, and
#: sent only as the NULL a coordinate move implies (``region_id``).
PUSH_PRESERVE = 'preserve'
#: Written only through an operation of ``save_observation`` (D3): the
#: identity (``p_identity``) or the location (``p_location``).
PUSH_RPC = 'rpc'
#: Written by the desktop's own record paths, outside field sync: the owner
#: on every write, ``sync_key`` on create, the cover keys after a lead-image
#: upload. Never compared or decided as a field.
PUSH_RECORD = 'record'
#: Never written by the desktop.
PUSH_NONE = 'none'

# ── Application (how the pull writes a cloud value locally) ─────────────────

#: Through ``ObservationDB.update_observation`` keyword arguments.
APPLY_MODEL = 'model'
#: By a direct column UPDATE (columns the model writer does not take).
APPLY_DIRECT = 'direct'
#: Through ``_apply_remote_identity_to_local`` (the virtual identity field).
APPLY_IDENTITY = 'identity'

# ── Classification (how the three-way pass sees it) ─────────────────────────

#: Compared field by field (the baseline's per-field keys).
CLASSIFY_FIELD = 'field'
#: Compared only through its bundle rule (``_apply_location_bundle_rules``).
CLASSIFY_BUNDLE = 'bundle'
#: Its own rule (``_classify_identity_sync_change``).
CLASSIFY_VIRTUAL = 'virtual'

# ── D0 §1 dispositions (the server contract) ────────────────────────────────

DISPOSITION_SCALAR = 'scalar'
DISPOSITION_IDENTITY = 'identity'
DISPOSITION_DERIVED = 'derived'
DISPOSITION_POINT = 'point'
DISPOSITION_GEOGRAPHY = 'geography'
DISPOSITION_SERVER = 'server'
DISPOSITION_OUTSIDE = 'outside'

DISPOSITIONS = frozenset({
    DISPOSITION_SCALAR, DISPOSITION_IDENTITY, DISPOSITION_DERIVED, DISPOSITION_POINT,
    DISPOSITION_GEOGRAPHY, DISPOSITION_SERVER, DISPOSITION_OUTSIDE,
})

#: Bundles: D0 units that group more than one field. A bundle member is
#: decided, sent and acknowledged with the rest of its bundle.
BUNDLE_IDENTITY = 'identity'
BUNDLE_POINT = 'point'
BUNDLE_GEOGRAPHY = 'geography'
BUNDLE_AI_SELECTION = 'ai_selection'
BUNDLE_ASSESSMENT = 'assessment'

#: Bundles the desktop decides as one: the classifier, the conflict plan's
#: validation, the save and its acknowledgement (D3; the location bundle
#: before it).
DESKTOP_ENFORCED_BUNDLES = frozenset({BUNDLE_POINT, BUNDLE_IDENTITY, BUNDLE_AI_SELECTION, BUNDLE_ASSESSMENT})

#: The virtual identity field's name (``reconciliation.identity.TAXON_IDENTITY_SYNC_FIELD``;
#: a test keeps the two equal, this module imports nothing from the project).
TAXON_IDENTITY_FIELD = 'taxon_identity'


@dataclass(frozen=True)
class ObservationField:
    """One observation field.

    ``name`` is the registry and baseline key: the cloud column, or the
    virtual field's name. ``value`` names the normalisation (``push_payloads.
    _normalize_observation_field_value``) and ``compare`` the comparison
    (``values._observation_field_values_match``). ``pull_rule`` names the
    conversion the pull applies (``utils.cloud_sync._PULL_VALUE_RULES``).
    """

    name: str
    cloud_column: str | None
    local_column: str | None
    ownership: str
    disposition: str | None
    unit: str | None
    value: str = 'text'
    compare: str = 'exact'
    classify: str | None = None
    push: str = PUSH_NONE
    apply: str | None = None
    pull_rule: str | None = None
    bundle: str | None = None
    dialog_order: int | None = None
    label: str | None = None
    executor_writable: bool = False
    derived_from: tuple[str, ...] = ()
    note: str = ''


def _scalar(name: str, *, value: str = 'text', compare: str = 'exact', apply: str = APPLY_MODEL,
            pull_rule: str = 'raw', dialog_order: int | None = None, label: str | None = None,
            unit: str | None = None, bundle: str | None = None, local_column: str | None = None,
            push: str = PUSH_VALUE, note: str = '') -> ObservationField:
    """An ordinary synced scalar: classified per field, pushed, pulled, decidable."""
    return ObservationField(
        name=name, cloud_column=name, local_column=local_column or name,
        ownership=SYNCED, disposition=DISPOSITION_SCALAR, unit=unit or name,
        value=value, compare=compare, classify=CLASSIFY_FIELD, push=push,
        apply=apply, pull_rule=pull_rule, bundle=bundle,
        dialog_order=dialog_order, label=label, executor_writable=True, note=note,
    )


def _server(name: str, *, local_column: str | None = None, push: str = PUSH_NONE,
            note: str = '') -> ObservationField:
    return ObservationField(
        name=name, cloud_column=name, local_column=local_column,
        ownership=SERVER_OWNED, disposition=DISPOSITION_SERVER, unit=None, push=push, note=note,
    )


def _outside(name: str, *, note: str) -> ObservationField:
    return ObservationField(
        name=name, cloud_column=name, local_column=None,
        ownership=OUTSIDE_SYNC, disposition=DISPOSITION_OUTSIDE, unit=None, note=note,
    )


def _identity_column(name: str) -> ObservationField:
    return ObservationField(
        name=name, cloud_column=name, local_column=None,
        ownership=SERVER_OWNED, disposition=DISPOSITION_IDENTITY, unit=BUNDLE_IDENTITY,
        push=PUSH_RPC, apply=APPLY_IDENTITY, bundle=BUNDLE_IDENTITY,
        note=f'reached only through the virtual {TAXON_IDENTITY_FIELD!r} field',
    )


def _point(name: str, *, ownership: str, local_column: str | None, classify: str,
           value: str, compare: str, apply: str | None, pull_rule: str | None,
           dialog_order: int | None = None, label: str | None = None,
           push: str = PUSH_RPC, executor_writable: bool = False, note: str = '') -> ObservationField:
    return ObservationField(
        name=name, cloud_column=name, local_column=local_column,
        ownership=ownership, disposition=DISPOSITION_POINT, unit=BUNDLE_POINT,
        value=value, compare=compare, classify=classify, push=push, apply=apply,
        pull_rule=pull_rule, bundle=BUNDLE_POINT, dialog_order=dialog_order, label=label,
        executor_writable=executor_writable, note=note,
    )


#: The registry. The per-field (``CLASSIFY_FIELD``) entries come first, in the
#: order of the former hand-kept snapshot list: derived lists keep that
#: order, so classifier output and payloads are unchanged.
OBSERVATION_FIELDS: tuple[ObservationField, ...] = (
    ObservationField(
        name='id', cloud_column='id', local_column='cloud_id',
        ownership=SERVER_OWNED, disposition=DISPOSITION_SERVER, unit=None,
        note='the baseline row id; identity, never content',
    ),
    _scalar('date', value='date', dialog_order=0, label='Date'),
    ObservationField(
        name='genus', cloud_column='genus', local_column='genus',
        ownership=SYNCED, disposition=DISPOSITION_IDENTITY, unit=BUNDLE_IDENTITY,
        classify=CLASSIFY_FIELD, push=PUSH_VALUE, apply=APPLY_MODEL, pull_rule='taxon',
        bundle=BUNDLE_IDENTITY, dialog_order=1, label='Genus', executor_writable=True,
        note='PATCHed as a value until D3 sends the identity operation',
    ),
    ObservationField(
        name='species', cloud_column='species', local_column='species',
        ownership=SYNCED, disposition=DISPOSITION_IDENTITY, unit=BUNDLE_IDENTITY,
        classify=CLASSIFY_FIELD, push=PUSH_VALUE, apply=APPLY_MODEL, pull_rule='taxon',
        bundle=BUNDLE_IDENTITY, dialog_order=2, label='Species', executor_writable=True,
        note='PATCHed as a value until D3 sends the identity operation',
    ),
    ObservationField(
        name='common_name', cloud_column='common_name', local_column='common_name',
        ownership=SYNCED, disposition=DISPOSITION_IDENTITY, unit=BUNDLE_IDENTITY,
        classify=CLASSIFY_FIELD, push=PUSH_VALUE, apply=APPLY_MODEL, pull_rule='raw',
        bundle=BUNDLE_IDENTITY, dialog_order=3, label='Common name', executor_writable=True,
        note='PATCHed as a value until D3 sends the identity operation',
    ),
    ObservationField(
        name='species_guess', cloud_column='species_guess', local_column='species_guess',
        ownership=DERIVED, disposition=DISPOSITION_DERIVED, unit=BUNDLE_IDENTITY,
        classify=CLASSIFY_FIELD, push=PUSH_VALUE, apply=APPLY_MODEL, pull_rule='taxon',
        bundle=BUNDLE_IDENTITY, dialog_order=4, label='Species guess',
        executor_writable=True, derived_from=('genus', 'species'),
        note='derived compatibility text (audit §5); still classified, pushed and '
             'decidable until C3 (deletion item 10)',
    ),
    _scalar('uncertain', value='bool', pull_rule='bool_or_false'),
    _scalar('unspontaneous', value='bool', pull_rule='bool_or_false'),
    _scalar('determination_method', value='int', pull_rule='int'),
    _scalar('location', dialog_order=5, label='Location'),
    _point('gps_latitude', ownership=SYNCED, local_column='gps_latitude',
           classify=CLASSIFY_FIELD, value='float', compare='gps', apply=APPLY_MODEL,
           pull_rule='float', dialog_order=6, label='Latitude', push=PUSH_VALUE,
           executor_writable=True,
           note='sent with the point as one set_point operation of save_observation'),
    _point('gps_longitude', ownership=SYNCED, local_column='gps_longitude',
           classify=CLASSIFY_FIELD, value='float', compare='gps', apply=APPLY_MODEL,
           pull_rule='float', dialog_order=7, label='Longitude', push=PUSH_VALUE,
           executor_writable=True,
           note='sent with the point as one set_point operation of save_observation'),
    _scalar('location_public', value='bool', pull_rule='bool_or_none',
            dialog_order=13, label='Public GPS'),
    _scalar('is_draft', value='draft', pull_rule='draft', dialog_order=14, label='Draft state',
            note='a two-sided change resolves to Draft automatically'),
    _scalar('location_precision', value='location_precision', pull_rule='location_precision',
            dialog_order=15, label='Location precision'),
    _scalar('ai_selected_service', unit=BUNDLE_AI_SELECTION, bundle=BUNDLE_AI_SELECTION),
    _scalar('ai_selected_taxon_id', unit=BUNDLE_AI_SELECTION, bundle=BUNDLE_AI_SELECTION),
    _scalar('ai_selected_scientific_name', unit=BUNDLE_AI_SELECTION, bundle=BUNDLE_AI_SELECTION),
    _scalar('ai_selected_probability', value='float', compare='float', pull_rule='float',
            unit=BUNDLE_AI_SELECTION, bundle=BUNDLE_AI_SELECTION),
    _scalar('ai_selected_at', value='timestamp', compare='timestamp',
            unit=BUNDLE_AI_SELECTION, bundle=BUNDLE_AI_SELECTION),
    _scalar('red_list_category', apply=APPLY_DIRECT,
            unit=BUNDLE_ASSESSMENT, bundle=BUNDLE_ASSESSMENT),
    _scalar('red_list_categories_json', value='json', apply=APPLY_DIRECT, pull_rule='json_text',
            unit=BUNDLE_ASSESSMENT, bundle=BUNDLE_ASSESSMENT),
    _scalar('habitat', dialog_order=8, label='Habitat'),
    _scalar('habitat_nin2_path'),
    _scalar('habitat_substrate_path'),
    _scalar('habitat_host_genus'),
    _scalar('habitat_host_species'),
    _scalar('habitat_host_common_name'),
    _scalar('habitat_nin2_note'),
    _scalar('habitat_substrate_note'),
    _scalar('habitat_grows_on_note'),
    _scalar('notes', dialog_order=9, label='Notes'),
    _scalar('open_comment', dialog_order=10, label='Public comment'),
    _scalar('interesting_comment', value='bool', pull_rule='bool_or_false'),
    _scalar('publish_target', value='publish_target', pull_rule='publish_target',
            dialog_order=11, label='Publishing target'),
    _scalar('artsdata_id', value='int', pull_rule='int'),
    _scalar('artportalen_id', value='int', pull_rule='int'),
    _scalar('inaturalist_id', value='int', apply=APPLY_DIRECT, pull_rule='int'),
    _scalar('mushroomobserver_id', value='int', apply=APPLY_DIRECT, pull_rule='int'),
    ObservationField(
        name='spore_statistics', cloud_column='spore_statistics', local_column='spore_statistics',
        ownership=DERIVED, disposition=DISPOSITION_SCALAR, unit='spore_statistics',
        value='json', classify=CLASSIFY_FIELD, push=PUSH_VALUE, apply=APPLY_DIRECT,
        pull_rule='json_text', dialog_order=16, label='Spore statistics',
        executor_writable=True, derived_from=('spore_measurements',),
        note='recomputed from the measurements (D0 §1.3); a plan item still '
             'writes the chosen side until C2',
    ),
    _scalar('auto_threshold', value='float', compare='float', apply=APPLY_DIRECT, pull_rule='float'),
    _scalar('source_type', apply=APPLY_DIRECT),
    _scalar('citation', apply=APPLY_DIRECT),
    _scalar('data_provider', apply=APPLY_DIRECT),
    _scalar('author', apply=APPLY_DIRECT),
    _scalar('visibility', value='visibility', local_column='sharing_scope', push=PUSH_MAPPED,
            pull_rule='sharing_scope', dialog_order=12, label='Visibility',
            note='local sharing_scope; pulled with a fallback from location_public'),
    _scalar('spore_data_visibility', value='spore_data_visibility', pull_rule='spore_data_visibility'),
    ObservationField(
        name='country_code', cloud_column='country_code', local_column='country_code',
        ownership=SYNCED, disposition=DISPOSITION_GEOGRAPHY, unit=BUNDLE_GEOGRAPHY,
        value='country_code', classify=CLASSIFY_FIELD, push=PUSH_VALUE, apply=APPLY_MODEL,
        pull_rule='country_code', bundle=BUNDLE_GEOGRAPHY, executor_writable=True,
        note='PATCHed with the geography shaping rules until D3 sends it with the point',
    ),
    ObservationField(
        name='region_id', cloud_column='region_id', local_column='region_id',
        ownership=PRESERVE_ONLY, disposition=DISPOSITION_GEOGRAPHY, unit=BUNDLE_GEOGRAPHY,
        value='region_id', classify=CLASSIFY_FIELD, push=PUSH_PRESERVE, apply=APPLY_MODEL,
        pull_rule='region_id', bundle=BUNDLE_GEOGRAPHY,
        note='never sent as a value; cleared to NULL beside a coordinate move',
    ),
    # ── Location bundle members outside the per-field pass ──────────────
    _point('location_source', ownership=SYNCED, local_column='location_source',
           classify=CLASSIFY_BUNDLE, value='provenance', compare='exact',
           apply=APPLY_MODEL, pull_rule='provenance',
           note='never a local change by itself; written only beside coordinates '
                'the desktop changed'),
    _point('location_status', ownership=SYNCED, local_column='location_status',
           classify=CLASSIFY_BUNDLE, value='provenance', compare='exact',
           apply=APPLY_MODEL, pull_rule='provenance',
           note='never a local change by itself; written only beside coordinates '
                'the desktop changed'),
    _point('gps_altitude', ownership=CLOUD_ONLY_BUNDLE, local_column=None,
           classify=CLASSIFY_BUNDLE, value='float', compare='gps', apply=None, pull_rule=None,
           note='baselined; a desktop-attributed point sends it as NULL'),
    _point('gps_accuracy', ownership=CLOUD_ONLY_BUNDLE, local_column=None,
           classify=CLASSIFY_BUNDLE, value='float', compare='gps', apply=None, pull_rule=None,
           note='baselined; a desktop-attributed point sends it as NULL'),
    # ── The identity ────────────────────────────────────────────────────
    ObservationField(
        name=TAXON_IDENTITY_FIELD, cloud_column=None, local_column=None,
        ownership=SYNCED, disposition=None, unit=BUNDLE_IDENTITY,
        value='identity', classify=CLASSIFY_VIRTUAL, push=PUSH_RPC, apply=APPLY_IDENTITY,
        bundle=BUNDLE_IDENTITY, label='Taxon identity', executor_writable=True,
        note='virtual: the identity tuple, with the release-refusal rules',
    ),
    _identity_column('selected_sporely_taxon_id'),
    _identity_column('taxon_identity_state'),
    _identity_column('taxon_identity_source_system'),
    _identity_column('taxon_identity_namespace'),
    _identity_column('taxon_identity_external_id'),
    _identity_column('taxon_identity_raw_external_id'),
    # ── Server-owned, not versioned ─────────────────────────────────────
    _server('user_id', push=PUSH_RECORD, note='the owner, sent on every write'),
    _server('created_at'),
    _server('updated_at'),
    _server('media_version'),
    _server('image_key', push=PUSH_RECORD, note='cover key, set after a lead-image upload'),
    _server('thumb_key', push=PUSH_RECORD, note='cover key, set after a lead-image upload'),
    _server('sync_key', push=PUSH_RECORD,
            note='record identity, sent on create; the local sync_key is the same key'),
    _server('desktop_id', note='legacy integer identity; never sent by sync'),
    _server('resolved_sporely_taxon_id'),
    _server('row_version', note='D1 (sporely-web 20261214120000), not deployed'),
    # ── Outside desktop sync ────────────────────────────────────────────
    _outside('captured_at', note='web capture time; read by initial import only'),
    _outside('private_comment', note='web and desktop each keep their own'),
    _outside('ai_state_json', note='web AI working state'),
    _outside('synced_at', note='legacy cloud column; no writer in desktop sync'),
)

#: Local SQLite ``observations`` columns with no cloud field, and why.
LOCAL_ONLY_COLUMNS: dict[str, str] = {
    'id': 'local primary key',
    'cloud_id': "link to the cloud row (the registry field 'id')",
    'sync_key': 'record identity, sent only on create',
    'created_at': 'local timestamp',
    'updated_at': 'local timestamp',
    'folder_path': 'local media folder',
    'inaturalist_taxon_id': 'local iNaturalist lookup',
    'mosaic_signature': 'local spore mosaic state',
    'sporely_taxon_id': f"local identity; synced through {TAXON_IDENTITY_FIELD!r}",
    'taxon_identity_state': f"local identity; synced through {TAXON_IDENTITY_FIELD!r}",
    'taxon_identity_proof': f"local identity; synced through {TAXON_IDENTITY_FIELD!r}",
    'taxon_identity_source_system': f"local identity; synced through {TAXON_IDENTITY_FIELD!r}",
    'taxon_identity_namespace': f"local identity; synced through {TAXON_IDENTITY_FIELD!r}",
    'taxon_identity_external_id': f"local identity; synced through {TAXON_IDENTITY_FIELD!r}",
    'taxon_identity_raw_external_id': f"local identity; synced through {TAXON_IDENTITY_FIELD!r}",
    'taxon_identity_provenance': f"local identity; synced through {TAXON_IDENTITY_FIELD!r}",
    'scientific_name_snapshot': 'local taxonomy snapshot',
    'taxon_rank_snapshot': 'local taxonomy snapshot',
    'portable_cloud_identity_pending': 'local import bookkeeping',
    'private_comment': 'desktop private comment; never synced',
    'ai_state_json': 'desktop AI working state; never synced',
    'sync_status': 'sync bookkeeping',
    'synced_at': 'sync bookkeeping',
    'sync_error_code': 'sync bookkeeping',
    'sync_error_message': 'sync bookkeeping',
    'sync_blocked_reason': 'sync bookkeeping',
    'sync_blocked_at': 'sync bookkeeping',
    'legacy_recovery_pending': 'sync bookkeeping (deletion item 5, B3)',
    'sync_edit_seq': 'sync bookkeeping: the local revision (B2)',
    'sync_link_generation': 'sync bookkeeping: the link generation (B2)',
    'sync_held': 'sync bookkeeping: read again before clean (B2)',
    'sync_child_pending': 'sync bookkeeping: pending child work (B2)',
}

FIELDS_BY_NAME: dict[str, ObservationField] = {field.name: field for field in OBSERVATION_FIELDS}


def observation_field(name: str) -> ObservationField:
    """The registry entry for a field name, accepting the local ``sharing_scope``."""
    return FIELDS_BY_NAME['visibility' if name == 'sharing_scope' else name]


def _names(predicate) -> tuple[str, ...]:
    return tuple(field.name for field in OBSERVATION_FIELDS if predicate(field))


# ── Lists the sync uses (deletion item 7) ───────────────────────────────────

#: Fields the three-way pass compares one by one.
CLASSIFIED_OBSERVATION_FIELDS: tuple[str, ...] = _names(lambda f: f.classify == CLASSIFY_FIELD)

#: The baseline's per-field keys: the cloud row id, then the classified fields.
#: The pull's SELECT reads them (location bundle members and the identity are
#: added by their own owners).
SNAPSHOT_OBSERVATION_FIELDS: tuple[str, ...] = ('id', *CLASSIFIED_OBSERVATION_FIELDS)

#: The observation push serializer's columns (read from same-named local
#: columns). ``visibility`` is added from ``sharing_scope``; ``region_id`` is
#: serialized for comparison and stripped from every write.
PUSH_PAYLOAD_COLUMNS: tuple[str, ...] = _names(lambda f: f.push in {PUSH_VALUE, PUSH_PRESERVE})

#: Columns held and compared but never sent as a value.
PRESERVE_ONLY_FIELDS: frozenset[str] = frozenset(_names(lambda f: f.ownership == PRESERVE_ONLY))

#: The per-field conflict dialog rows, in presentation order.
CONFLICT_DIALOG_FIELDS: tuple[str, ...] = tuple(
    field.name
    for field in sorted(
        (f for f in OBSERVATION_FIELDS if f.dialog_order is not None),
        key=lambda f: f.dialog_order,
    )
)

#: Row labels for the conflict review (fields without one use a title-cased name).
CONFLICT_FIELD_LABELS: dict[str, str] = {
    field.name: field.label for field in OBSERVATION_FIELDS if field.label
}

#: The location bundle's baseline keys: decided, and kept, as one unit.
LOCATION_BUNDLE_KEYS: frozenset[str] = frozenset(_names(lambda f: f.bundle == BUNDLE_POINT))

#: Fields the pull applies through ``ObservationDB.update_observation`` and by a
#: direct column UPDATE.
PULL_MODEL_FIELDS: tuple[ObservationField, ...] = tuple(
    field for field in OBSERVATION_FIELDS if field.apply == APPLY_MODEL
)
PULL_DIRECT_FIELDS: tuple[ObservationField, ...] = tuple(
    field for field in OBSERVATION_FIELDS if field.apply == APPLY_DIRECT
)

#: Field names a conflict-plan ``field`` item may decide.
EXECUTOR_WRITABLE_FIELDS: frozenset[str] = frozenset(_names(lambda f: f.executor_writable))


def executor_may_write(field_name: str) -> bool:
    """Whether a conflict-plan ``field`` item for ``field_name`` may be executed."""
    field = FIELDS_BY_NAME.get('visibility' if field_name == 'sharing_scope' else field_name)
    return field is not None and field.executor_writable


# ── The save_observation column sets (D0 §1) ────────────────────────────────

#: Every physical cloud column and its D0 disposition and unit, as
#: ``private.observation_column_dispositions()`` holds them.
COLUMN_DISPOSITIONS: dict[str, tuple[str, str | None]] = {
    field.cloud_column: (field.disposition, field.unit)
    for field in OBSERVATION_FIELDS
    if field.cloud_column is not None
}

#: Columns whose change moves ``row_version``.
VERSIONED_COLUMNS: frozenset[str] = frozenset(
    column for column, (disposition, _unit) in COLUMN_DISPOSITIONS.items()
    if disposition not in {DISPOSITION_SERVER, DISPOSITION_OUTSIDE}
)

#: Columns ``p_changes`` may set.
SCALAR_INPUT_COLUMNS: frozenset[str] = frozenset(
    column for column, (disposition, _unit) in COLUMN_DISPOSITIONS.items()
    if disposition == DISPOSITION_SCALAR
)

#: Columns only the identity and location operations set.
BUNDLE_INPUT_COLUMNS: frozenset[str] = frozenset(
    column for column, (disposition, _unit) in COLUMN_DISPOSITIONS.items()
    if disposition in {DISPOSITION_IDENTITY, DISPOSITION_POINT, DISPOSITION_GEOGRAPHY}
)


def registry_export() -> dict:
    """The contract artifact: the three column sets and every column's disposition.

    Printed in ``docs/supabase-sync-contract.md`` ("Observation field registry")
    and kept equal to it by ``tests/test_observation_field_registry.py``.
    """
    return {
        'versioned': sorted(VERSIONED_COLUMNS),
        'scalar_inputs': sorted(SCALAR_INPUT_COLUMNS),
        'bundle_inputs': sorted(BUNDLE_INPUT_COLUMNS),
        'dispositions': {
            column: [disposition, unit]
            for column, (disposition, unit) in sorted(COLUMN_DISPOSITIONS.items())
        },
    }
