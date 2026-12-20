"""Bidirectional sync between local SQLite and Sporely cloud (Supabase).

Desktop → Cloud  push observations and selected images not yet synced
Cloud → Desktop  pull cloud observations (from any client) and their edits

Identity: a local row links to its cloud row by ``cloud_id``; a lost link is
recovered by the record's ``sync_key``. Integer local ids are never cloud
identities (see "Per-record sync keys" in ``docs/supabase-sync-contract.md``).
"""
from __future__ import annotations

import base64
import dataclasses
import functools
import logging
import math
import os
import hashlib
import io
import contextlib
import json
import mimetypes
import re
import random
import sqlite3
import shutil
import tempfile
import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable
from urllib.parse import quote, urlparse, urlsplit

import requests
from PIL import Image, ImageOps, features
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
import time

from app_identity import app_data_dir, runtime_profile_scope, using_isolated_profile
from database.schema import (
    APP_SETTINGS_LOCK,
    get_app_settings,
    get_connection,
    get_images_dir,
    save_app_settings,
    update_app_settings,
)
from database.models import (
    CLOUD_IMAGE_STATE_DELETED,
    CLOUD_IMAGE_STATE_DELETE_PENDING,
    CLOUD_IMAGE_STATE_METADATA_ONLY,
    CLOUD_IMAGE_STATE_NONE,
    CLOUD_IMAGE_STATE_UPLOADED,
    ObservationDB,
    ImageDB,
    SettingsDB,
    MeasurementDB,
    CalibrationDB,
    update_observation_sync_state,
    _upsert_image_tombstone,
    get_image_tombstones_by_deleted_cloud_id,
    get_image_tombstones_by_local_image_id,
    list_pending_image_tombstones,
    mark_image_tombstone_synced,
    reconcile_legacy_publish_exclusion_tombstones,
    derive_image_cloud_state,
)
from database.reverse_location_lookup import normalize_country_code
from utils.artsdatabanken_link import concept_link_from_name_id
from utils.heic_converter import guess_local_image_mime_type
from utils.cloud_media_policy import (
    IMAGE_TOO_LARGE_FOR_PLAN_MESSAGE,
    WEBP_REQUIRED_FOR_CLOUD_MEDIA_UPLOAD_MESSAGE,
    build_cloud_upload_policy,
    build_full_image_webp_quality_attempts,
    normalize_cloud_plan_profile,
    scale_dimensions_to_max_pixels,
)
from utils.original_sync_policy import (
    FULL_RESOLUTION_ORIGINAL_UPLOAD_MAX_BYTES,
    is_full_resolution_original_sync_enabled,
    is_full_resolution_original_upload_too_large,
    resolve_full_original_upload_source,
    should_download_full_original,
)
from utils.publish_targets import normalize_publish_target
from utils.taxon_text import resolve_observation_taxon_fields
from utils.taxon_identity import (
    IDENTITY_COLUMNS as _TAXON_IDENTITY_COLUMNS,
    STATE_NONE,
    TaxonIdentity,
)
from utils.r2_storage import (
    CloudflareMediaWorkerClient,
    R2_DIRECT_ACCESS_UNAVAILABLE_MESSAGE,
    media_worker_base_url,
    media_variant_key,
    normalize_media_key,
)
from utils.thumbnail_generator import generate_all_sizes
from utils.spore_summary_sync import (
    STATUS_SKIP_NO_CLOUD_ID as SUMMARY_STATUS_SKIP_NO_CLOUD_ID,
    STATUS_SKIP_TABLE_MISSING as SUMMARY_STATUS_SKIP_TABLE_MISSING,
    STATUS_SYNCED as SUMMARY_STATUS_SYNCED,
    _is_missing_table_error as _is_summary_table_missing_error,
    sync_observation_spore_summaries,
)

from utils.cloud_sync_impl.sync_writer import (  # noqa: F401  (facade re-export)
    LEGACY_PATHS,
    WriteNoAnswerError,
    WriteTicket,
    WriteTicketError,
    _ISSUED,
    _PATH_RULES,
    _body_digest,
    _resource,
    _target,
    _verify,
    _create_ticket,
    child_op_ticket,
    file_digest,
    legacy_ticket,
    payload_digest,
    send_once,
)
from utils.cloud_sync_impl.errors import (  # noqa: F401  (facade re-export)
    AccountMismatchError,
    LinkInstallRefusedError,
    CloudImageBytesNotDesiredError,
    CloudReauthRequiredError,
    CloudSessionAccountMismatchError,
    CloudSyncError,
    CloudTemporarilyUnavailableError,
    IMAGE_TOO_LARGE_FOR_PLAN_USER_MESSAGE,
    ChildAdoptionConflictError,
    ChildParentNotLinkedError,
    _is_reviewable_child_adoption_conflict,
    CloudUploadRefusedError,
    CloudWriteRejectedError,
    raise_if_upload_refused,
    ImageIdentityConflictError,
    ObservationAdoptionConflictError,
    ObservationIdentityConflictError,
    PRIVACY_SLOT_LIMIT_USER_MESSAGE,
    PartialConflictPlanError,
    PullOnlyModeError,
    _CLOUD_AUTH_ERROR_HINTS,
    _CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE,
    _IMAGE_TOO_LARGE_FOR_PLAN_HINTS,
    _IMAGE_TOO_LARGE_FOR_PLAN_REASONS,
    _IMAGE_TOO_LARGE_FOR_PLAN_REASON_LINE_RE,
    _MEASUREMENT_CONFLICT_RE,
    _PRIVACY_SLOT_LIMIT_HINTS,
    _PULL_CONFLICT_RE,
    _PUSH_CONFLICT_RE,
    _REVIEW_CONFLICT_RE,
    _SUPABASE_TRANSIENT_ERROR_HINTS,
    _SUPABASE_TRANSIENT_STATUS_CODES,
    _collect_sync_error_details,
    _extract_label_value,
    _image_too_large_reason_message,
    _image_too_large_summary_message,
    _infer_image_too_large_reason_from_text,
    _normalize_image_too_large_reason,
    _parse_dimension_pair,
    _parse_human_size,
    _parse_int_text,
    format_cloud_sync_error_details,
    format_image_too_large_for_plan_reason,
    infer_image_too_large_for_plan_reason,
    is_cloud_auth_error,
    is_cloud_temporary_unavailable_error,
    is_image_too_large_for_plan_error,
    is_privacy_slot_limit_error,
    is_webp_support_required_for_cloud_media_upload_error,
    privacy_slot_limit_user_message,
    sanitize_image_too_large_for_plan_error_message,
    summarize_image_too_large_for_plan_error,
)
import utils.cloud_sync_impl.reconciliation.compare as _compare
from utils.cloud_sync_impl.reconciliation.compare import (  # noqa: F401  (facade re-export)
    COORDINATE_ABS_TOL,
    FieldDiff,
    KINDS,
    MEASUREMENT,
    MEASUREMENT_FIELDS,
    MEASUREMENT_FLOAT_ABS_TOL,
    MEASUREMENT_FLOAT_REL_TOL,
    MEASUREMENT_MEDIA_FIELDS,
    MEASUREMENT_PRESENTATION_FIELDS,
    OBSERVATION,
    PHOTO,
    PHOTO_FIELDS,
    PHOTO_PRESENTATION_FIELDS,
    PHOTO_REVIEW_FIELDS,
    PhotoContext,
    _COORDINATE_FIELDS,
    _MEAS_FLOAT_FIELDS,
    _OBS_FLOAT_ABS_TOL,
    _OBS_FLOAT_REL_TOL,
    _PHOTO_FLAG_FIELDS,
    _PHOTO_FLOAT_FIELDS,
    _blank_to_none,
    _coordinate,
    _float8,
    _instant,
    _is_number,
    _photo_values_same,
    diff,
    differing,
    rows_same,
    unchanged,
    same,
    same_coordinate,
    same_measurement,
    same_observation,
    same_photo,
    same_point,
)
from utils.cloud_sync_impl.common import (  # noqa: F401  (facade re-export)
    _CLOUD_SYNC_IN_BATCH_SIZE,
    _format_size,
    _join_select_columns,
    _normalize_cloud_media_key,
    _normalize_slug,
    _safe_int,
)
from utils.cloud_sync_impl.progress import (  # noqa: F401  (facade re-export)
    CloudSyncProfiler,
    ProgressCallback,
    _CLOUD_SYNC_DEBUG_ENV,
    _CLOUD_SYNC_PROFILE_CONTEXT,
    _CLOUD_SYNC_PROFILE_ENV,
    _CLOUD_SYNC_PROGRESS_TRACE_CONTEXT,
    _CLOUD_SYNC_SLOW_STEP_SECONDS,
    _CLOUD_SYNC_SUMMARY_CONTEXT,
    _SYNC_PROGRESS_PHASES,
    _SYNC_PROGRESS_PHASE_RANGES,
    _SYNC_PROGRESS_TOTAL_UNITS,
    _SYNC_SUMMARY_KEYS,
    _SYNC_SUMMARY_OBSERVATION_REFRESH_KEYS,
    _advance_progress,
    _cloud_sync_current_profiler,
    _cloud_sync_current_summary,
    _cloud_sync_debug_enabled,
    _cloud_sync_perf_counter,
    _cloud_sync_phase_scope,
    _cloud_sync_profile_enabled,
    _cloud_sync_profile_print,
    _cloud_sync_profile_scope,
    _cloud_sync_progress_trace,
    _cloud_sync_summary_scope,
    _current_progress_phase,
    _emit_progress,
    _extend_progress_total,
    _increment_sync_summary,
    _new_sync_summary,
    _progress_done,
    _progress_total,
    _set_progress_phase,
    _sync_progress_percent,
    _sync_summary_value,
    _trace_progress_gap,
    format_sync_summary,
    _append_identity_bits,
    partition_download_from_cloud_issues,
    summarize_blocked_write_attempts,
    summarize_sync_change_activity,
    summarize_sync_issues,
    sync_result_requires_observation_refresh,
)
from utils.cloud_sync_impl.pull_only import (  # noqa: F401  (facade re-export)
    PullOnlyCloudClient,
    _PULL_ONLY_ALLOWED_READ_METHODS,
    _PULL_ONLY_ALLOWED_RPC_NAMES,
    _PULL_ONLY_BLOCKED_CLIENT_METHODS,
)
from utils.cloud_sync_impl.transport import (  # noqa: F401  (facade re-export)
    CloudSyncTransportMixin,
    _CLOUD_SYNC_MAX_ROWS_PER_PAGE,
)
from utils.cloud_sync_impl.sync_commit import (
    _hand_over_create,
    _RESOLUTION_SCOPE,
    outside_resolution_scope,
    shown_reviews,
    _Scope,
    review_stamps,
    _reviews_at,
    _is_fresh,
    _narrowing_review_units,
    _shown_for,
    fresh_review_units,
    _note_own_reviews,
    attempt_shown_reviews,
    _attempt_fresh_units,
    _attempt_sends_reviewed,
    sends_reviewed_unit,
    _sends_reviewed_unit,
    automatic_review_units,
    in_resolution_scope,
    resolution_scope,
    UNSET,
    _SYNC_BINDING_GENERATION,
    CommitResult,
    SyncGuard,
    _Unset,
    _current_baseline_revision,
    _guard_values,
    _read_state_row,
    commit_sync_result,
    discard_save_attempt,
    record_save_attempt,
    update_save_attempt,
    guard_from_row,
    install_link,
    read_guard,
    within_sync_binding,
)
from database import observation_sync_state
from database.observation_sync_state import (  # noqa: F401  (facade re-export)
    select_observation_ids,
)
from utils.cloud_sync_impl.sync_state import (  # noqa: F401  (facade re-export)
    CLOUD_IMAGE_STORAGE_EXCLUDED_SETTING_PREFIX,
    _CLOUD_IMAGE_STORAGE_INTENT_LEDGER_PREFIX,
    _SETTING_CLOUD_IMAGE_FILE_SIG_PREFIX,
    _SETTING_CLOUD_IMAGE_PROMOTION_PENDING_PREFIX,
    _SETTING_CLOUD_LOCAL_MEDIA_SIG_PREFIX,
    _clear_cloud_image_file_signature,
    _clear_local_cloud_media_signature,
    _clear_pending_image_promotion_key,
    _cloud_image_file_signature_key,
    _cloud_image_promotion_pending_key,
    _cloud_image_storage_excluded_ids_key,
    _cloud_image_storage_intent_ledger_key,
    _cloud_local_media_signature_key,
    _cloud_metadata_only_image_ids,
    _cloud_metadata_only_image_ids_key,
    _explicit_image_restore_source,
    _explicit_image_restore_source_key,
    _load_cloud_image_file_signature,
    _load_local_cloud_media_signature,
    _load_pending_image_promotion_key,
    _set_cloud_image_metadata_only_state,
    _store_cloud_image_file_signature,
    _store_local_cloud_media_signature,
    _store_pending_image_promotion_key,
    _with_observation_cursor,
    mark_observation_child_pending,
    mark_observation_dirty,
    mark_observation_media_dirty,
    remember_explicit_image_restore_source,
)
from utils.cloud_sync_impl.image_policy import (  # noqa: F401  (facade re-export)
    _STORAGE_INTENT_LOCK,
    _add_cloud_image_storage_excluded_image_id,
    _carry_cloud_image_storage_intent_locked,
    _cloud_explicit_media_upload_selection,
    _cloud_image_storage_excluded_image_ids,
    _cloud_image_storage_initialized,
    _cloud_image_storage_intent_initialized_ids,
    _ensure_cloud_image_storage_intent_initialized,
    _initialize_cloud_image_storage_desired_state_for_observation,
    _is_generated_cloud_image,
    _local_image_is_metadata_only_anchor_source,
    _is_local_metadata_only_microscope_anchor,
    _is_metadata_only_microscope_cloud_image,
    _mark_cloud_image_storage_intent_initialized,
    _remove_cloud_image_storage_excluded_image_id,
    _set_cloud_image_storage_excluded_image_ids,
    _set_cloud_image_storage_intent_initialized_ids,
    carry_cloud_image_storage_intent,
    cloud_image_bytes_desired,
    cloud_image_storage_intent_initialized,
    measurement_qualifies_for_public_spore_anchor,
    microscope_image_requires_owner_sync_anchor,
    microscope_image_requires_public_spore_anchor,
    set_image_cloud_selected,
    should_pull_cloud_image_to_desktop,
)
from utils.cloud_sync_impl.capabilities import (  # noqa: F401  (facade re-export)
    METADATA_PURPOSE_OWNER_SYNC,
    METADATA_PURPOSE_PUBLIC_MICROSCOPY,
    _owner_sync_parents_supported,
    _remote_metadata_purpose,
)
from utils.cloud_sync_impl.remote_reads import (  # noqa: F401  (facade re-export)
    _group_remote_measurements_by_observation,
    _pull_remote_images_for_sync,
    _pull_remote_measurements_for_images,
)
from utils.cloud_sync_impl.tombstones import (  # noqa: F401  (facade re-export)
    _local_tombstoned_cloud_image_ids,
    _local_tombstoned_local_image_ids,
    _push_pending_image_tombstones,
    _record_remote_image_tombstones,
    _tombstoned_cloud_image_warning,
)
from utils.cloud_sync_impl.logs import (  # noqa: F401  (facade re-export)
    logger,
)
from utils.cloud_sync_impl.reconciliation.values import (  # noqa: F401  (facade re-export)
    _keep_remote_null_for_blank_text,
    _normalize_sync_key_value,
    _OBSERVATION_FLOAT_FIELDS,
    _OBSERVATION_INT_FIELDS,
    _OBSERVATION_TIMESTAMP_FIELDS,
    _SNAPSHOT_IMG_FIELDS,
    _SNAPSHOT_IMG_PASSIVE_FIELDS,
    _SNAPSHOT_MEAS_FIELDS,
    _normalize_image_captured_at_for_cloud,
    _normalize_observation_bool_value,
    _normalize_observation_float_value,
    _normalize_observation_int_value,
    _normalize_observation_json_value,
    _normalize_sharing_scope,
    _normalize_snapshot_value,
    _parse_sync_timestamp,
    _sharing_scope_to_cloud_visibility,
)
from utils.cloud_sync_impl.reconciliation.fields import (  # noqa: F401  (facade re-export)
    APPLY_DIRECT,
    APPLY_IDENTITY,
    APPLY_MODEL,
    BUNDLE_AI_SELECTION,
    BUNDLE_ASSESSMENT,
    BUNDLE_GEOGRAPHY,
    BUNDLE_IDENTITY,
    BUNDLE_INPUT_COLUMNS,
    BUNDLE_POINT,
    CLASSIFIED_OBSERVATION_FIELDS,
    CLASSIFY_BUNDLE,
    CLASSIFY_FIELD,
    CLASSIFY_VIRTUAL,
    CLOUD_ONLY_BUNDLE,
    COLUMN_DISPOSITIONS,
    CONFLICT_DIALOG_FIELDS,
    CONFLICT_FIELD_LABELS,
    DERIVED,
    DESKTOP_ENFORCED_BUNDLES,
    DISPOSITION_DERIVED,
    DISPOSITION_GEOGRAPHY,
    DISPOSITION_IDENTITY,
    DISPOSITION_OUTSIDE,
    DISPOSITION_POINT,
    DISPOSITION_SCALAR,
    DISPOSITION_SERVER,
    DISPOSITIONS,
    executor_may_write,
    EXECUTOR_WRITABLE_FIELDS,
    FIELDS_BY_NAME,
    _identity_column,
    LOCAL_ONLY,
    LOCAL_ONLY_COLUMNS,
    LOCATION_BUNDLE_KEYS,
    _names,
    observation_field,
    OBSERVATION_FIELDS,
    ObservationField,
    _outside,
    OUTSIDE_SYNC,
    OWNERSHIPS,
    _point,
    PRESERVE_ONLY,
    PRESERVE_ONLY_FIELDS,
    PULL_DIRECT_FIELDS,
    PULL_MODEL_FIELDS,
    PUSH_MAPPED,
    PUSH_NONE,
    PUSH_PAYLOAD_COLUMNS,
    PUSH_PRESERVE,
    PUSH_RECORD,
    PUSH_RPC,
    PUSH_VALUE,
    registry_export,
    _scalar,
    SCALAR_INPUT_COLUMNS,
    _server,
    SERVER_OWNED,
    SNAPSHOT_OBSERVATION_FIELDS,
    SYNCED,
    TAXON_IDENTITY_FIELD,
    VERSIONED_COLUMNS,
)
from utils.cloud_sync_impl.reconciliation.location_precision import (  # noqa: F401  (facade re-export)
    _LOCATION_PRECISION_RANK,
    _location_precision_rank,
)
from utils.cloud_sync_impl.reconciliation.location_provenance import (  # noqa: F401  (facade re-export)
    CLEARED_LOCATION_PAIR,
    IMAGE_EXIF_LOCATION_PAIR,
    INGEST_METHOD_FIELD,
    LOCATION_CLOUD_ONLY_BUNDLE_FIELDS,
    LOCATION_COORDINATE_FIELDS,
    LOCATION_PROVENANCE_FIELDS,
    LOCATION_PROVENANCE_READ_FIELDS,
    LOCATION_SOURCE_FIELD,
    LOCATION_SOURCES,
    LOCATION_STATUS_FIELD,
    LOCATION_STATUSES,
    MANUAL_LOCATION_PAIR,
    _ABSENT_SOURCES,
    _ACQUIRED_SOURCES,
    _coordinate,
    attribute_coordinate_edit,
    cloud_only_bundle_changed,
    coordinate_values_match,
    coordinates_match,
    location_pair_is_writable,
    provenance_pair,
    provenance_text,
    row_carries_provenance,
)
from utils.cloud_sync_impl.reconciliation.identity import (  # noqa: F401  (facade re-export)
    TAXON_IDENTITY_SYNC_FIELD,
    _IDENTITY_BASELINE_UNKNOWN,
    _OBSERVATION_IDENTITY_SELECT_COLUMNS,
    _RemoteIdentityClaim,
    _baseline_identity_key,
    _classify_identity_sync_change,
    _identification_contradicts_remote,
    _identification_key,
    _identity_sync_key,
    _key_component,
    _local_identity_is_claim,
    _local_identity_resolves_remote_tuple,
    _local_identity_sync_key,
    _refused_identity_settled,
    _remote_identity_changed_since,
    _remote_identity_claim,
    _remote_name_snapshot,
    _remote_row_without_identity,
    _withhold_identity_from_push,
)
from utils.cloud_sync_impl.reconciliation.images import (  # noqa: F401  (facade re-export)
    _analyze_image_changes,
    _image_compare_key,
    _image_identity_keys,
    _image_metadata_payload,
)
from utils.cloud_sync_impl.reconciliation.measurements import (  # noqa: F401  (facade re-export)
    _analyze_measurement_changes,
    _baseline_measurement_compare_payload,
    _local_measurement_snapshot_payload,
    _measurement_compare_fields,
    _measurement_compare_key,
    _measurement_compare_payload,
    _measurement_payloads_match,
    _measurement_push_diff_fields,
    _measurement_sync_payload,
    _normalize_measurement_float_value,
    _normalize_measurement_identity_value,
    _normalize_measurement_int_value,
    _normalize_measurement_timestamp_value,
    _normalize_measurement_type_value,
    _remote_measurement_snapshot_payload,
)
from utils.cloud_sync_impl.sample_source import (  # noqa: F401  (facade re-export)
    _CLOUD_SAMPLE_SOURCE_VALUES,
    _LEGACY_SAMPLE_SOURCE_ON_SAMPLE_TYPE,
    _apply_image_sample_fields_to_push_payload,
    _cloud_to_desktop_sample_source,
    _desktop_to_cloud_sample_source,
    _split_legacy_sample_type_into_source,
)
from utils.cloud_sync_impl.image_payloads import (  # noqa: F401  (facade re-export)
    _apply_pushed_sample_fields,
    _deleted_remote_image_identity_keys,
    _is_metadata_only_anchor_row,
    _preserve_unedited_remote_image_values,
    _remote_image_payload,
)
from utils.cloud_sync_impl.reconciliation.calibrations import (  # noqa: F401  (facade re-export)
    _CALIBRATION_CONFLICT_IGNORED_FIELDS,
    _CALIBRATION_FLOAT_ABS_TOL,
    _CALIBRATION_FLOAT_FIELDS,
    _CALIBRATION_FLOAT_REL_TOL,
    _CALIBRATION_SYNC_COLS,
    _calibration_diff_fields,
    _calibration_display_name,
    _calibration_field_changes,
    _calibration_field_values_match,
    _calibration_insert_kwargs,
    _calibration_local_wins_patch_payload,
    _calibration_payloads_match,
    _calibration_sync_payload,
    _calibration_sync_warning,
    _normalize_calibration_bool,
    _normalize_calibration_date,
    _normalize_calibration_float,
    _normalize_calibration_int,
    _normalize_calibration_measurements_json,
    _normalize_calibration_text,
    _normalize_calibration_uuid,
    _serialize_calibration_measurements_json,
)
from utils.cloud_sync_impl.reconciliation.report import (  # noqa: F401  (facade re-export)
    ObservationPushConflictReport,
    _format_observation_metadata_field_label,
    _format_push_conflict_review_reasons,
)
from utils.cloud_sync_impl.reconciliation.asymmetry import (  # noqa: F401  (facade re-export)
    _ASYMMETRY_MATERIAL_IMAGE_FIELDS,
    _ASYMMETRY_MATERIAL_MEASUREMENT_FIELDS,
    _accepted_asymmetry_key,
    _asymmetry_fingerprint_local_image,
    _counterpart_ids,
    _asymmetry_fingerprint_local_measurement,
    _asymmetry_fingerprint_remote_image,
    _asymmetry_fingerprint_remote_measurement,
    _filter_accepted_one_sided_images,
    _filter_accepted_one_sided_measurements,
    _identities_referenced_by_plan,
    _merge_accepted_asymmetry,
    _reconcile_accepted_asymmetry,
)
from utils.cloud_sync_impl.push_payloads import (  # noqa: F401  (facade re-export)
    EXPLICIT_GUESS_SNAPSHOT_KEY,
    _analyze_observation_field_changes,
    _apply_location_bundle_rules,
    _baseline_observation_compare_payload,
    _normalize_observation_field_value,
    _observation_compare_payload,
    _observation_push_payload,
)
from utils.cloud_sync_impl.local_files import (  # noqa: F401  (facade re-export)
    _is_readable_local_file,
    _resolve_existing_local_image_asset_path,
)
from utils.cloud_sync_impl.baseline import (  # noqa: F401  (facade re-export)
    _record_sync_key,
    image_snapshot_element,
    measurement_snapshot_element,
    _local_measurements_by_cloud_id,
    held_child_rows,
    with_held_children,
    _linked_observation_id_strict,
    _CLOUD_OBSERVATION_SNAPSHOT_SCHEMA_VERSION,
    _clear_cloud_observation_snapshot,
    _cloud_observation_snapshot,
    _load_cloud_observation_snapshot,
    _local_observation_id_by_cloud_id,
    _normalized_snapshot_text,
    _normalize_accepted_asymmetry_entry,
    _normalize_accepted_asymmetry_for_snapshot,
    _parse_cloud_observation_snapshot,
    _JUDGED_CHILD_PARENT_COLUMNS,
    _JUDGED_CHILD_ROWS_ATTR,
    _store_cloud_observation_snapshot,
    _store_remote_snapshot,
    _with_judged_child_rows,
    _with_previous_child_baseline,
    _with_previous_observation_fields,
    _GUESS_NAME_FIELDS,
    _guess_meaning,
    forget_judged_child_rows,
    remember_judged_child_row,
)
from utils.cloud_sync_impl.installed_taxonomy import (  # noqa: F401  (facade re-export)
    _installed_release_resolves_tuple,
)
from utils.cloud_sync_impl.identity_refusals import (  # noqa: F401  (facade re-export)
    IDENTITY_RELEASE_REFUSAL_SETTING_PREFIX,
    _identity_release_refusal_setting_key,
    _load_identity_release_refusal,
    _refused_local_identity_key,
    clear_identity_release_refusal,
    identity_refused_by_cloud_release,
    record_identity_release_refusal,
)
from utils.cloud_sync_impl.identity_state import (  # noqa: F401  (facade re-export)
    IDENTITY_APPLY_APPLIED,
    IDENTITY_APPLY_CONFLICT,
    IDENTITY_APPLY_UNCHANGED,
    IDENTITY_APPLY_UPGRADE_PENDING,
    _apply_remote_identity_to_local,
    _installed_taxon_concept,
    _keeping_unverified_cloud_tuple,
    _local_identity_columns_for_remote_claim,
    _verified_cloud_selection,
)
from utils.cloud_sync_impl.location_precision import (  # noqa: F401  (facade re-export)
    _LOCATION_PRECISION_REPAIR_DONE_KEY,
    _confirmed_location_precision,
    _confirmed_location_precision_key,
    _guard_local_location_precision,
    _precision_under_review,
    _precision_local_id,
    _snapshot_baseline_for_cloud_id,
    consume_confirmed_location_precision,
    record_confirmed_location_precision,
    repair_legacy_location_precision,
)
from utils.cloud_sync_impl.media_signature import (  # noqa: F401  (facade re-export)
    _LEGACY_MEASUREMENT_SIGNATURE_IDENTITY_KEY,
    _measurement_signature_content,
    _measurement_signature_entry,
    _CLOUD_LOCAL_MEDIA_RENDER_VERSION,
    _LOCAL_MEDIA_SIGNATURE_OPTIONAL_IMAGE_KEYS,
    _local_cloud_image_media_signature,
    _local_cloud_media_signature,
    _local_media_signatures_match,
    _normalized_local_media_signature_payload,
    _parsed_local_media_signature,
    _path_stat_signature,
    _refresh_local_cloud_media_signature,
    _store_local_media_signature_if_equivalent,
)
from utils.cloud_sync_impl.preflight import (  # noqa: F401  (facade re-export)
    _analyze_observation_push_conflicts,
    _image_calibration_uuid,
    _is_spore_measurement_source_image,
    _load_local_measurement_lookup,
    _local_has_real_changes_since_snapshot,
    _local_image_snapshot_payload,
    _locally_tombstoned_snapshot_image_identity_keys,
    _no_baseline_image_differences,
    _observation_push_diff_fields,
)
from utils.cloud_sync_impl.calibrations import (  # noqa: F401  (facade re-export)
    _load_local_calibration_by_uuid,
    _load_local_calibration_rows,
    _local_calibration_id_for_image,
    _local_calibration_lookup,
    _reconcile_local_image_calibration_links,
    list_calibration_conflicts,
    pull_calibrations,
    push_calibrations,
    repair_calibrations_local_wins,
)
from utils.cloud_sync_impl.observation_save_push import (  # noqa: F401,E402  (facade re-export)
    _hold_widening,
    _mosaic_inputs_unsent,
    drop_unsent_phase_two,
    _PHASE_TWO_ROW_COLUMNS,
    _phase_two_units_empty,
    _row_holds_phase_two,
    ATTEMPT_DEADLINE,
    CHOICE_CLOUD,
    CHOICE_LOCAL,
    Classification,
    GUESS_CHOICE,
    DECISION_APPLY_REMOTE,
    DECISION_CONFLICT,
    DECISION_SEND,
    DECISION_SHARED_SAME,
    DECISION_UNCHANGED,
    DECISION_WITHHELD,
    MAX_DELIVERIES,
    NARROWING_STOPPED,
    NarrowingOutcome,
    ResolutionConflictError,
    ResolutionNarrowing,
    SCOPE_VISIBILITY_ONLY,
    STATE_RECORDED,
    STATE_RECOVERY,
    STATE_WAITING,
    SaveOutcome,
    SavePaused,
    _AI_FIELDS,
    _ASSESSMENT_FIELDS,
    _AttemptStopped,
    _CREATED_ROWS_ATTR,
    _FACADE_HOOKS,
    _NAME_FIELDS,
    _POINT_FIELDS,
    _VISIBILITY_UNIT,
    _acknowledge_visibility_only,
    _acknowledge_without_image,
    _all_units,
    _acknowledged_row,
    _ambiguous,
    _b2_review_units,
    _b2_units,
    _carried_units_unchanged,
    _cloud_holds_concept,
    _dispatch,
    _handle_error,
    _handle_refused,
    _identity_columns_of,
    _json_value,
    _local_row,
    _moved_units,
    _narrowing_intent_marker,
    _narrowing_done_for,
    _narrowing_stop,
    _resolution_state,
    _send_visibility_only,
    _now,
    _number,
    _open_review,
    _parse_time,
    _projection,
    _record_identity_outcome,
    _remote_provider_tuple,
    _requested_identity_columns,
    _local_guess_edited,
    _restates_cloud_concept,
    _same_identity,
    _same_taxon,
    _server_clears_region,
    _set_save_pause,
    _sleep_between_deliveries,
    _visibility_review_unit,
    _text_or_none,
    acknowledge,
    build_identity_operation,
    build_location_operation,
    build_save_request,
    classify_units,
    dependency_replaces_dependent,
    hold_dependencies_of_local_dependents,
    _DEPENDENT_PAIRS,
    _apply_dependent_rules,
    _replacing_fields,
    _field_unit,
    decisions_of,
    _bucket_decision,
    _not_recorded,
    _open_review_units,
    _reviews_recorded_since,
    _adoption_review_is_open,
    field_unit,
    handle_answer,
    identity_clear_allowed,
    install_facade_hooks,
    load_outstanding_save_attempt,
    narrow_resolution_visibility,
    needs_identity_phase,
    new_attempt,
    remember_created_row,
    resolve_outstanding,
    save_created_identity,
    resolution_classification,
    save_linked_observation,
    save_pause_until,
    save_resolution,
    save_visibility_narrowing,
    send_save,
    settle,
    state_review_unset,
    take_created_row,
    tuple_enrichment_due,
    unit_fields,
    unit_local_columns,
)
from utils.cloud_sync_impl.observation_save import (  # noqa: F401,E402  (facade re-export)
    ABANDONED,
    ABORT_CODES,
    ACCOUNT_DELETING,
    ACCOUNT_SUSPENDED,
    ANSWER_STATUSES,
    CONFLICT,
    CloudSyncObservationSaveMixin,
    INVALID_IDENTITY,
    INVALID_INPUT,
    MUTATION_ID_REUSED,
    NOT_OWNER,
    NO_CHANGE,
    PRIVACY_QUOTA,
    RATE_LIMITED,
    RECEIPT,
    REFUSED,
    RELEASE_RPC,
    REPLAY,
    SAVE_BUDGET,
    SAVE_RPC,
    SAVE_SUPPRESSED,
    SETTLE_RPC,
    SaveAnswer,
    SaveRequest,
    SaveRpcMissingError,
    SaveTransportError,
    TAXON_RATE,
    UPDATED,
    UPGRADE_REQUIRED,
    WRITER_REFUSALS,
    is_missing_rpc,
    new_mutation_id,
    rejection_code,
    rejection_hint,
    wire_id,
)
from utils.cloud_sync_impl.image_identity import (  # noqa: F401  (facade re-export)
    _reconcile_local_image_cloud_id,
    CloudSyncPushIdentityMixin,
)
from utils.cloud_sync_impl.fault_injection import (  # noqa: F401  (facade re-export)
    SYNC_FAULT_ENV_VAR,
    SYNC_FAULT_EXIT_CODE,
    SYNC_FAULT_POINTS,
    _FaultingUploadBody,
    _terminate,
    fault_upload_body,
    sync_fault_armed,
    sync_fault_point,
)
from utils.cloud_sync_impl.observation_identity import (  # noqa: F401  (facade re-export)
    LEGACY_RECOVERY_MARKER_COLUMN,
    SYNC_KEY_UNIQUE_INDEXES,
    _CREATE_COMPARE_EXCLUDED_FIELDS,
    _ADOPTED_BASES_ATTR,
    _clear_legacy_recovery_marker,
    _identity_unit_matches,
    _timestamp,
    create_location_pair,
    interrupted_identity_step,
    interrupted_phase_one,
    needs_identity_phase_two,
    _PHASE_TWO_FIELDS,
    _PHASE_TWO_IDENTITY_COLUMNS,
    remember_adopted_base,
    remote_row_never_updated,
    take_adopted_base,
    _read_observations,
    adopt_observation_by_sync_key,
    is_sync_key_unique_violation,
    local_sync_key,
    observation_create_content_matches,
    recover_legacy_observation,
)
from utils.cloud_sync_impl.observation_create import (  # noqa: F401,E402  (facade re-export)
    _SQLSTATE_CLASSES,
    MARKER_VERSION,
    IDENTITY_UNIT_COLUMNS,
    ASSESSMENT_COLUMNS,
    PHASE_TWO_COLUMNS,
    _COMPARE_SKIPPED,
    CREATE_UNCERTAIN_CODE,
    ADOPT,
    ADOPT_PHASE_TWO,
    SETTLE_PHASE_TWO,
    CREATE_REVIEW,
    CreateTransportError,
    CreateUncertainError,
    _unknown_completion,
    post_observation_once,
    freeze_create_marker,
    wire_json,
    _conn_call,
    persist_create_marker,
    load_create_marker,
    mark_create_keyed_copy,
    delete_create_marker,
    delete_stale_create_marker,
    delete_own_create_marker,
    mark_create_uncertain,
    clear_create_uncertain,
    _clear_uncertain,
    _unblock_uncertain,
    create_uncertain_observation_ids,
    recreate_uncertain_creates,
    marker_is_current,
    _normalized,
    differing_columns,
    phase_one_image,
    _derived_guess,
    phase_two_images,
    phase_two_units_state,
    classify_found_row,
    phase_two_attempt,
)
from utils.cloud_sync_impl.pull_identity import (  # noqa: F401  (facade re-export)
    _LOCAL_TABLES,
    KEY_FREE,
    KEY_IDENTITY_CONFLICT,
    KEY_LINKED,
    KEY_PENDING_ADOPTION,
    classify_remote_sync_key,
    local_sync_key_holder,
    pull_key_skip_message,
    remote_sync_key,
)
from utils.sync_client_identity import (
    UPLOAD_BLOCK_CLOUD_NOT_READY,
    UPLOAD_BLOCK_SETTING,
    UPLOAD_BLOCK_UPGRADE_REQUIRED,
    UPLOAD_REFUSAL_HINTS,
    set_client_version,
    sync_identity_headers,
    upload_block_message,
)
from utils.cloud_sync_impl.anchors import (  # noqa: F401  (facade re-export)
    _cancel_microscope_anchor_tombstones,
    _commit_anchor_link,
    _ensure_metadata_anchors_for_public_spore_observation,
    _ensure_metadata_only_microscope_image_for_public_spores,
    _ensure_metadata_only_microscope_images_for_observation,
    _METADATA_ONLY_IMG_FIELDS,
    _metadata_only_microscope_image_payload,
    _observation_has_owner_sync_candidates,
    _remote_image_row_matches_anchor_payload,
    _reserve_anchor_promotion_key,
    _retire_unneeded_owner_sync_parent,
    _rollback_anchor_promotion,
)
from utils.cloud_sync_impl.exif import (  # noqa: F401  (facade re-export)
    _backfill_missing_exif_on_cloud_images,
    _exif_datetime_from_text,
    _exif_file_signature,
    _inject_obs_exif_into_field_image,
    _load_exif_backfill_state,
    _CLOUD_HELD_CAPTURED_AT,
    _captured_at_is_pull_injected,
    _load_obs_exif_fallback,
    _local_wall_clock_text,
    _pull_injected_captured_at_key,
    _record_pull_injected_captured_at,
    _save_exif_backfill_state,
    _SETTING_CLOUD_EXIF_BACKFILL_STATE,
)
from utils.cloud_sync_impl.mosaic_signature import (  # noqa: F401  (facade re-export)
    _canonical_signature_value,
    _clear_local_mosaic_signature,
    _current_local_mosaic_signature,
    _file_stat_fingerprint,
    _load_local_mosaic_signature,
    _load_spore_mosaic_eligible_rows,
    _local_mosaic_signature_is_current,
    _local_spore_mosaic_signature,
    _resolve_local_image_path,
    _store_local_mosaic_signature,
)
from utils.cloud_sync_impl.image_files import (  # noqa: F401  (facade re-export)
    _build_worker_storage_path,
    _detected_image_extension,
    _file_content_signature,
    _new_image_storage_suffix,
    _rename_to_detected_image_extension,
)
from utils.cloud_sync_impl.status_messages import (  # noqa: F401  (facade re-export)
    _format_cloud_sync_observation_status,
    _observation_sync_species_label,
)
from utils.cloud_sync_impl.pending_images import (  # noqa: F401  (facade re-export)
    _CLOUD_PENDING_IMAGE_REPAIR_AT_SETTING,
    _CLOUD_PENDING_IMAGE_REPAIR_INTERVAL_HOURS,
    _cloud_pending_image_repair_scan_due,
    _CLOUD_PENDING_IMAGE_REPAIR_VERSION,
    _CLOUD_PENDING_IMAGE_REPAIR_VERSION_SETTING,
    _cloud_publish_path_key,
    _mark_cloud_observations_dirty_for_pending_local_images,
    _measurement_counts_for_observation_images,
    _pending_cloud_pushable_image_ids,
    _record_cloud_pending_image_repair_scan_complete,
    explain_pending_cloud_image_decision,
    PENDING_REASON_ALREADY_SYNCED,
    PENDING_REASON_CACHE_ROW,
    PENDING_REASON_DUPLICATE,
    PENDING_REASON_EXCLUDED,
    PENDING_REASON_GENERATED,
    PENDING_REASON_INTENT_UNINITIALIZED,
    PENDING_REASON_MICROSCOPE_NO_MEASUREMENTS,
    PENDING_REASON_MISSING_FILE,
    PENDING_REASON_NOT_DESIRED_BY_USER,
    PENDING_REASON_PENDING_UPLOAD,
    PENDING_REASON_WRONG_TYPE,
    PendingImageDecision,
)
from utils.cloud_sync_impl.original_recovery import (  # noqa: F401  (facade re-export)
    _find_remote_original_for_local_image,
    _load_remote_original_recovery_image_rows,
    _local_image_existing_original_path,
    _normalize_original_recovery_cache_extension,
    _original_recovery_cache_path,
    _original_recovery_cache_root,
    _original_recovery_sidecar_path,
    _remote_image_matches_local_image,
    _sanitize_original_recovery_cache_component,
    _write_original_recovery_sidecar,
    recover_full_original_for_image,
)
from utils.cloud_sync_impl.image_pull import (  # noqa: F401  (facade re-export)
    _local_photo_change_pending,
    _keep_pulled_capture_time_precision,
    _photos_with_unsettled_writes,
    _adopt_remote_ingest_method,
    _apply_remote_image_metadata_only_to_local,
    _apply_remote_images_to_local,
    _carry_forward_local_mosaic_signature,
    _cloud_image_captured_at_to_local,
    _cloud_missing_image_warning,
    _cloud_pulled_image_order_key,
    _ensure_local_metadata_only_microscope_anchor,
    _import_remote_images,
    _is_missing_cloud_image_error,
    _load_local_image_lookup,
    _normalize_cloud_pulled_image_order,
    _profile_generate_all_sizes,
    _promote_temp_imported_image_if_needed,
    _remote_ai_crop_box,
    _remote_ai_crop_is_custom,
    _remote_ai_crop_source_size,
    _remote_image_bytes_match_local,
    _remote_images_missing_locally,
    _sync_existing_remote_image_to_local,
    _update_image_columns_without_touching_observation,
    cloud_media_materialization_state_for_observation,
)
from utils.cloud_sync_impl.child_identity import (  # noqa: F401  (facade re-export)
    CHILD_CREATE_PENDING_SETTING_PREFIX,
    _CREATE_KINDS,
    _CREATE_JOBS,
    _safe_local_id,
    _local_observation_binding,
    _authorize_create,
    CHILD_TABLES,
    ChildTable,
    LEGACY_LINK_FLAG,
    _ADOPTED_CHILD_ROWS_ATTR,
    _child_create_pending_key,
    _clear_legacy_marker_now,
    _has_settings_table,
    _spec,
    adopt_child_by_sync_key,
    link_reviewed_key_pairs,
    clear_child_create_pending,
    clear_legacy_marker,
    committed_parent_cloud_id,
    create_child_row,
    is_legacy_link,
    judge_child_row,
    mark_child_create_pending,
    read_child_rows,
    recover_legacy_child,
    redirty_interrupted_child_creates,
    remember_adopted_child,
    require_committed_parent,
    take_adopted_child,
)
from utils.cloud_sync_impl.observation_delete import (  # noqa: F401  (facade re-export)
    PENDING_OBSERVATION_DELETE_PREFIX,
    _COMPLETED_ATTR,
    _locally_linked,
    clear_observation_delete_pending,
    mark_observation_delete_pending,
    pending_observation_delete_ids,
    pending_observation_deletes,
    retry_pending_observation_deletes,
)
from utils.cloud_sync_impl.image_push import (  # noqa: F401  (facade re-export)
    _outstanding_child_units,
    _LOCAL_METADATA_CHOSEN,
    local_metadata_chosen,
    local_metadata_chosen_ids,
    _IMAGE_CREATE_COMPARE_EXCLUDED_KEYS,
    _image_create_content_matches,
    _upload_outcome_uncertain,
    _local_image_source_bytes_unchanged,
    _remote_image_compare_payload,
    _lookup_unlisted_remote_image_storage_path,
    _prepared_item_remote_payload,
    _push_images_for_observation,
    _push_linked_photos_without_new_bytes,
    _select_remote_image_identity_candidate,
    _stored_local_media_signature_image_stats,
    CLOUD_SYNC_SKIP_PREPARE_IMAGE_IDS_KEY,
    should_push_local_image_to_cloud,
)
from utils.cloud_sync_impl.sync_commit import (  # noqa: F401  (facade re-export)
    AUTOMATIC,
    CONVERGE,
    DELETE_INTENT,
    RESOLUTION,
    _COLLECTIVE_LOCKS,
    _unit_kind,
    abandon_child_op,
    acknowledge_child_op,
    commit_child_apply,
    hold_child_op_uncertain,
    mark_child_op_sending,
    _create_row_still_live,
    record_child_review,
    review_lock,
    children_review_lock,
    child_unit_locked,
)
from utils.cloud_sync_impl.jobs import (  # noqa: F401  (facade re-export)
    RUNNABLE_JOBS,
    SUMMARY_SYNCED,
    _MEASUREMENT_INPUTS,
    _MOSAIC_DONE,
    _MOSAIC_EMPTY,
    _PHOTO_INPUTS,
    _acknowledge_job,
    _delivered_mosaic_exists,
    _job_binding,
    _job_rows,
    _run_mosaic,
    _run_summary,
    _start_job,
    input_digest,
    jobs_held,
    record_jobs_owed,
    run_jobs,
)
from utils.cloud_sync_impl.disclosure import (  # noqa: F401  (facade re-export)
    DISCLOSURE_FIELDS,
    widening_fields,
    widening_hold,
    NARROWING_SAVED,
    _audience_narrowing_landed,
    _SPORE_DATA_RANK,
    _VISIBILITY_RANK,
    _cloud_visibility,
    _narrower_disclosure_fields,
    _narrowing_target,
    privacy_hold,
)
from utils.cloud_sync_impl.photo_decision import (  # noqa: F401  (facade re-export)
    APPLY,
    NONE,
    REVIEW,
    SEND,
    _ORDER,
    PhotoDecision,
    _order_decision,
    _projections,
    classify_photo,
)
from utils.cloud_sync_impl.measurement_decision import (  # noqa: F401  (facade re-export)
    MEASUREMENT_APPLY,
    MEASUREMENT_NONE,
    MEASUREMENT_REVIEW,
    MEASUREMENT_SEND,
    MeasurementDecision,
    classify_measurement,
    measurement_projection,
)
from utils.cloud_sync_impl.reconcile_child import (  # noqa: F401  (facade re-export)
    MEASUREMENT_JOBS,
    _baseline_children,
    _measurement_observation,
    baseline_measurements,
    baseline_of_kind,
    baselines_of_kind,
    measurement_baseline_of,
    push_linked_measurement,
    restore_photo_row,
    settle_create,
    _RESOLUTION_PHOTOS,
    _sent_unchanged,
    _send,
    resolution_photos,
    PHOTO_CONTENT_FIELDS,
    PHOTO_FILL_ONLY_FIELDS,
    PHOTO_STRUCTURAL_FIELDS,
    _PHOTO_ATTACH_FIELDS,
    _STRUCTURE,
    _hook_authority,
    _pin_unmoved,
    _acknowledge,
    _acknowledged_baseline,
    _review_and_hold,
    _same_text,
    _versioned,
    _content_unchanged,
    _deliver,
    _link_generation,
    _linked_observation_id,
    _obs_cloud_id,
    _photo_apply,
    _precondition,
    _read_row,
    _returned_row,
    _row_path,
    _same_raw,
    _sent_landed,
    _table,
    baseline_photos,
    photo_baseline_of,
    push_linked_photo,
    reconcile_cloud_photos,
    send_child_patch,
    settle_child_ops,
    settle_outstanding,
)
from utils.cloud_sync_impl.sync_writer import (  # noqa: F401  (facade re-export)
    ChildOp,
    ChildOpHeld,
    ChildOpOutstanding,
    _CHILD_OP_RULES,
)
from utils.cloud_sync_impl.child_writer import (  # noqa: F401  (facade re-export)
    _binding_now,
    _local_row_still_bound,
    authorize_child,
)
from utils.cloud_sync_impl.measurements import (  # noqa: F401  (facade re-export)
    _build_remote_measurement_identity_cache,
    _CLOUD_MEASUREMENT_RECONCILE_VERSION,
    _CLOUD_MEASUREMENT_RECONCILE_VERSION_SETTING,
    _cloud_measurement_remote_verification_due,
    _measurement_push_lookup_keys,
    _push_measurements_for_observation,
    _SPORE_MEASUREMENT_SELECT_COLUMNS,
    fetch_remote_measurement_identity_cache,
)
from utils.cloud_sync_impl.spore_mosaic import (  # noqa: F401  (facade re-export)
    _classify_mosaic_build_skips,
    _push_spore_mosaic_for_observation,
    _remote_mosaic_row_exists,
    backfill_public_spore_mosaics,
    diagnose_public_spore_mosaic_gates,
    MOSAIC_STATUS_FAIL_BUILD,
    MOSAIC_STATUS_FAIL_MOSAIC_LOOKUP,
    MOSAIC_STATUS_FAIL_MOSAIC_UPSERT,
    MOSAIC_STATUS_FAIL_NO_MOSAIC_ID,
    MOSAIC_STATUS_FAIL_TILE_CLEANUP,
    MOSAIC_STATUS_FAIL_TILE_INSERT,
    MOSAIC_STATUS_FAIL_UPLOAD,
    MOSAIC_STATUS_GENERATED,
    MOSAIC_STATUS_SKIP_INVALID_GEOMETRY,
    MOSAIC_STATUS_SKIP_MISSING_CALIBRATION,
    MOSAIC_STATUS_SKIP_MISSING_SOURCE_IMAGES,
    MOSAIC_STATUS_SKIP_NO_ELIGIBLE_MEASUREMENTS,
    MOSAIC_STATUS_SKIP_NO_OBSERVATION,
    MOSAIC_STATUS_SKIP_NO_PUBLIC_SPORE_DATA,
    MOSAIC_STATUS_SKIP_NO_USABLE_SOURCES,
    MOSAIC_STATUS_SKIP_RENDER_FAILURE,
    MOSAIC_STATUS_SKIP_UNCHANGED,
)
from utils.cloud_sync_impl.measurement_reconcile import (  # noqa: F401  (facade re-export)
    _reconcile_missing_spore_measurements,
)
from utils.cloud_sync_impl.conflict_plan import (  # noqa: F401  (facade re-export)
    _CLOUD_TO_LOCAL_ROW_OPS,
    _op_already_completed,
    _as_reviewed_local_rows,
    _find_by_cloud_id_then_key,
    _sync_key_pairing_conflict,
    _build_plan_from_automatic_decisions,
    _LOCATION_BUNDLE_SNAPSHOT_KEYS,
    _bundle_coordinate_field_ops,
    _conflict_plan_local_observation_fingerprint,
    _conflict_plan_remote_observation_fingerprint,
    _conflict_plan_local_image_fingerprint,
    _conflict_plan_remote_image_fingerprint,
    _conflict_plan_local_measurement_fingerprint,
    _conflict_plan_remote_measurement_fingerprint,
    build_conflict_plan_baseline,
    _plan_drift_message,
    _find_local_image_fingerprint,
    _find_remote_image_fingerprint,
    _find_local_measurement_fingerprint,
    _find_remote_measurement_fingerprint,
    _CONFLICT_PLAN_BASELINE_SCHEMA_VERSION,
    _CONFLICT_PLAN_BASELINE_REQUIRED_KEYS,
    _validate_plan_baseline_shape,
    _validate_plan_field_items,
    _verify_plan_baseline,
    _validate_plan_identity_state,
    _build_plan_operations,
    _malformed_retry_state,
    _reconcile_verification_pending_op,
    _validate_prior_op_expected_after,
    _require_full_material_expected,
    _EXPECTED_AFTER_MEASUREMENT_MATERIAL_FIELDS,
    _material_image_expected_state,
    _material_measurement_expected_state,
    _intended_after_image_from_local,
    _intended_after_image_from_remote,
    _intended_after_measurement_from_local,
    _intended_after_measurement_from_remote,
    _material_image_current_state,
    _material_measurement_current_state,
    _normalize_observation_field_for_baseline,
    _verify_completed_ops_and_rebase,
    _stable_op_key,
    _plan_dispatch_keys,
    _plan_item_matches_completed_op,
    _build_accepted_asymmetry_from_plan,
    _iso_timestamp_now,
    _mosaic_render_state_unverified,
)
from utils.cloud_sync_impl.conflict_detail import (  # noqa: F401  (facade re-export)
    _apply_location_bundle_to_conflict_rows,
    _image_label,
    _image_kind_noun,
    _pluralize_image_count,
    _IMAGE_METADATA_FIELD_GROUPS,
    _image_metadata_group_for_field,
    _format_image_metadata_field_label,
    _summarize_image_changes,
    _observation_display_name,
    _MEASUREMENT_PRESENTATION_FIELDS,
    _surface_automatically_held_units,
    _adoption_link_under_review,
    _add_secondary_field_rows,
    _review_read_states,
    _review_states_and_ids,
    _unit_under,
    _add_adoption_location_rows,
    _DEPENDENCY_OF,
    get_conflict_detail,
)


# Sporely-py's source_app_version for public.observation_spore_summaries
# rows (Stage D). Set once at app startup via
# ``set_cloud_sync_source_app_version(main.APP_VERSION)`` — kept as a
# module-level slot rather than a direct ``from main import APP_VERSION``
# because ``main`` drags in PySide6 at import time. Consumers should not
# read this directly; call ``_current_source_app_version()``.
_CLOUD_SYNC_SOURCE_APP_VERSION: str | None = None


def set_cloud_sync_source_app_version(version: str | None) -> None:
    """Record the running app version for the summary sync layer.

    Safe to call multiple times; only the last non-empty value sticks.
    """
    global _CLOUD_SYNC_SOURCE_APP_VERSION
    text = str(version or "").strip()
    _CLOUD_SYNC_SOURCE_APP_VERSION = text or None
    # The same version names this build in x-sporely-client-version.
    set_client_version(text or None)


def _current_source_app_version() -> str | None:
    return _CLOUD_SYNC_SOURCE_APP_VERSION


# Stage M (reference measurement-content v2): the owner feed page size and the
# capability declaration. Imported lazily: the capability module reads the
# reference readers, which must not load at cloud-sync import time.
_REFERENCE_FEED_PAGE_SIZE = 500


def _clear_session_scoped_caches() -> None:
    """Drop account-scoped display caches on sign-in, sign-out or switch."""
    try:
        from database.curated_reference_forks import clear_contributor_label_cache

        clear_contributor_label_cache()
    except Exception:  # never block a credential change
        pass


def _reference_client_capabilities() -> dict:
    from utils.reference_client_capabilities import reference_client_capabilities

    return reference_client_capabilities()


def _reference_accept_snapshot_versions() -> list[int]:
    from utils.reference_client_capabilities import declared_snapshot_versions

    return list(declared_snapshot_versions())


_CLOUD_DEBUG_TIMING = str(os.environ.get('SPORELY_DEBUG_RAW_TIMING') or '').strip().lower() in {'1', 'true', 'yes', 'on'}


def _cloud_timing_log(stage: str, start: float | None, *, detail: str = '') -> None:
    if not _CLOUD_DEBUG_TIMING or start is None:
        return
    elapsed_ms = max(0.0, (_cloud_sync_perf_counter() - start) * 1000.0)
    if detail:
        print(f"[raw-timing] cloud delete {stage}: {elapsed_ms:.1f} ms | {detail}")
    else:
        print(f"[raw-timing] cloud delete {stage}: {elapsed_ms:.1f} ms")

SUPABASE_URL = 'https://zkpjklzfwzefhjluvhfw.supabase.co'
SUPABASE_KEY = 'sb_publishable_nZrERVFN3WR4Aqn2yggc7Q_siAG1TCV'
_UNSET = object()
_SUPABASE_AUTH_TIMEOUT = 30
_SUPABASE_REST_TIMEOUT = 60
_SUPABASE_PROFILE_UPLOAD_TIMEOUT = 60
_SUPABASE_REQUEST_MAX_ATTEMPTS = 4
_SUPABASE_REQUEST_BACKOFF_BASE_SECONDS = 0.5
_SUPABASE_REQUEST_BACKOFF_MAX_SECONDS = 8.0
_CLOUD_LAST_CHILD_SAFETY_PULL_AT_SETTING = 'cloud_last_child_safety_pull_at'
_CLOUD_CHILD_SAFETY_PULL_INTERVAL_HOURS = 24
_CLOUD_MEASUREMENT_RECONCILE_AT_SETTING = 'cloud_measurement_reconcile_at'
_CLOUD_CHILD_CHANGE_CURSOR_SETTING = 'cloud_child_change_cursor'
# Version must be bumped whenever the image cursor semantics change.
# v1 (implicit, no 'v' key): used max(created_at, deleted_at) – no updated_at.
# v2: uses updated_at as the single authoritative timestamp.
_CHILD_CHANGE_CURSOR_VERSION = 2
_PULL_NON_BLOCKING_LOCAL_ONLY_FIELDS = frozenset({
    'ai_selected_service',
    'ai_selected_taxon_id',
    'ai_selected_scientific_name',
    'ai_selected_probability',
    'ai_selected_at',
})
_CLOUD_KEYRING_SERVICE = 'Sporely.Cloud'
_CLOUD_LEGACY_KEYRING_SERVICE = 'MycoLog.Cloud'
_profile_suffix = runtime_profile_scope()
_CLOUD_KEYRING_ACCOUNT = f'password:{_profile_suffix}' if _profile_suffix else 'password'

# Never push: private_comment, ai_state_json, folder_path, cloud_id, sync_status, synced_at
# Stage 3B.2/3B.3: local-only taxonomy-v2 fields — not pushed to Supabase
# until a separate cloud-schema migration is authored. Regression test
# `tests/test_stage_3b_3_cloud_isolation.py` asserts these stay out.
#
# Taxonomy-v2 closeout Stage 2 adds the identity-provenance columns to the
# same set. The cloud learns a desktop identity only through the guarded
# ``set_observation_selected_taxon_v2`` RPC, and that RPC accepts a proven
# Sporely ID only — so pushing provenance columns as ordinary observation
# fields would create a second, ungated identity channel.
_STAGE_3B_LOCAL_ONLY_OBS_FIELDS = frozenset(
    {"sporely_taxon_id", "scientific_name_snapshot", "taxon_rank_snapshot"}
    | set(_TAXON_IDENTITY_COLUMNS)
)
assert not (set(PUSH_PAYLOAD_COLUMNS) & _STAGE_3B_LOCAL_ONLY_OBS_FIELDS), (
    "Stage 3B taxonomy fields must never appear in PUSH_PAYLOAD_COLUMNS. "
    "Cloud schema change is a separate migration."
)


def _cloud_visibility_to_sharing_scope(value: str | None, fallback: str = 'private') -> str:
    """Map Phase 7 cloud visibility back to the local desktop sharing scope."""
    return _normalize_sharing_scope(value, fallback=fallback)


#: Restrictiveness order for the visibility enum, least to most exposed.
#: A "narrower" change moves to a strictly LOWER rank (more restrictive,
#: e.g. public -> private); a "wider" change moves to a strictly HIGHER
#: rank. Used only by the blocked-observation privacy exception below —
#: never a general merge/precedence rule for the field.
_VISIBILITY_RESTRICTIVENESS_RANK = {'private': 0, 'friends': 1, 'public': 2}


def _is_strictly_narrower_visibility(new_value: str, current_value: str) -> bool:
    new_rank = _VISIBILITY_RESTRICTIVENESS_RANK.get(new_value)
    current_rank = _VISIBILITY_RESTRICTIVENESS_RANK.get(current_value)
    if new_rank is None or current_rank is None:
        return False
    return new_rank < current_rank


_OBSERVATION_BOOL_FIELDS = {
    'location_public',
    'uncertain',
    'unspontaneous',
    'interesting_comment',
    'is_draft',
}


def _encode_postgrest_filter_value(value: str | None) -> str:
    """Encode filter values for PostgREST query strings.

    Timestamps may contain '+' in timezone offsets, which must be percent-encoded
    inside a URL query or they can be parsed incorrectly.
    """
    return quote(str(value or '').strip(), safe='')


def _stable_storage_key_digest(*parts: object) -> str:
    """32-hex digest of stable, non-time identities for deterministic keys."""
    material = '/'.join(str(part or '').strip() for part in parts)
    return hashlib.sha256(material.encode('utf-8')).hexdigest()[:32]


def _stable_storage_key_extension(source_path: str | Path) -> str:
    suffix = Path(str(source_path or '').strip()).suffix.lower()
    if re.fullmatch(r'\.[a-z0-9]{1,10}', suffix or ''):
        return suffix
    return '.jpg'


def _sanitize_original_storage_filename(source_path: str | Path) -> str:
    path = Path(str(source_path or '').strip())
    raw_name = path.name or 'original'
    stem = re.sub(r'[^A-Za-z0-9._-]+', '_', path.stem).strip('._') or 'original'
    suffix = path.suffix.lower()
    if not re.fullmatch(r'\.[A-Za-z0-9]{1,10}', suffix or ''):
        suffix = ''
    sanitized = f'{stem}{suffix}'
    if sanitized:
        return sanitized
    cleaned_name = re.sub(r'[^A-Za-z0-9._-]+', '_', raw_name).strip('._')
    return cleaned_name or 'original'


_CALIBRATION_SELECT_COLUMNS = _join_select_columns(
    'id',
    'created_at',
    'image_storage_path',
    *_CALIBRATION_SYNC_COLS,
)


def _remap_known_local_calibration_path(path: Path) -> Path:
    if path.exists():
        return path
    try:
        from app_identity import app_data_dir, legacy_app_data_dir

        legacy_root = legacy_app_data_dir().resolve()
        current_root = app_data_dir().resolve()
        rel = path.resolve(strict=False).relative_to(legacy_root)
    except Exception:
        return path
    return current_root / rel


def _calibration_reference_allowed_roots() -> list[Path]:
    """Folder a calibration reference image may be read from for upload.

    The calibration dialog saves every calibration image under the managed
    images folder (``get_calibrations_dir()``), which comes from the
    machine-local profile settings. Anything else named by pulled or imported
    metadata is not read (F04c). The originals folder is deliberately not a
    source: calibration images are never stored there, and its setting lives
    in the database, which a copied or restored database can carry.
    """
    try:
        return [Path(get_images_dir()).expanduser()]
    except Exception:
        return []


def _lexical_path_key(path: Path | str) -> str:
    """Absolute, normalized, case-normalized path text without filesystem I/O."""
    return os.path.normcase(os.path.normpath(os.path.abspath(os.fspath(path))))


def _lexically_within(candidate: Path | str, root: Path | str) -> bool:
    try:
        cand_key = _lexical_path_key(candidate)
        root_key = _lexical_path_key(root)
        return os.path.commonpath([cand_key, root_key]) == root_key
    except (ValueError, TypeError, OSError):
        # Different drives, mixed absolute/relative, or an unusable path.
        return False


def _calibration_reference_path_in_library(candidate: Path, roots: list[Path]) -> bool:
    """True when ``candidate`` lies inside one of ``roots``.

    The lexical check runs first, so a path outside the library (another
    drive, a UNC share, ``..`` traversal) is refused without touching the
    filesystem. Only then are symlinks resolved and containment checked
    again against the resolved roots.
    """
    if not any(_lexically_within(candidate, root) for root in roots):
        return False
    try:
        resolved = candidate.resolve(strict=False)
    except Exception:
        return False
    for root in roots:
        try:
            resolved_root = root.resolve(strict=False)
        except Exception:
            continue
        if _lexically_within(resolved, resolved_root):
            return True
    return False


def _legacy_calibration_candidate(raw_path: Path) -> Path | None:
    """Map a legacy MycoLog app-data path to the current app-data folder, lexically."""
    try:
        from app_identity import legacy_app_data_dir

        legacy_root = legacy_app_data_dir()
        if not _lexically_within(raw_path, legacy_root):
            return None
        rel = os.path.relpath(_lexical_path_key(raw_path), _lexical_path_key(legacy_root))
        return Path(app_data_dir()) / rel
    except Exception:
        return None


def _resolve_local_calibration_asset_path(path_value: str | None) -> Path | None:
    """Resolve a calibration image path for upload, confined to the library.

    The path comes from calibration metadata, which a cloud pull or a bundle
    import can supply, so only files inside the managed images folder are
    accepted (F04c); anything else counts as missing and is never probed.
    """
    text = str(path_value or '').strip()
    if not text:
        return None
    try:
        raw_path = Path(text).expanduser()
    except Exception:
        return None

    candidates: list[Path] = []
    if raw_path.is_absolute():
        candidates.append(raw_path)
        legacy_candidate = _legacy_calibration_candidate(raw_path)
        if legacy_candidate is not None:
            candidates.append(legacy_candidate)
    else:
        images_dir = get_images_dir()
        if raw_path.parts and raw_path.parts[0] == images_dir.name:
            candidates.append(images_dir.parent / raw_path)
        candidates.append(images_dir / raw_path)
        candidates.append(raw_path)

    roots = _calibration_reference_allowed_roots()
    if not roots:
        return None
    seen: set[str] = set()
    for candidate in candidates:
        key = str(candidate)
        if key in seen:
            continue
        seen.add(key)
        if not _calibration_reference_path_in_library(candidate, roots):
            continue
        if _is_readable_local_file(candidate):
            return candidate
    return None


def _resolve_existing_local_calibration_asset_path(path_value: str | None) -> Path | None:
    text = str(path_value or '').strip()
    if not text:
        return None
    try:
        raw_path = Path(text).expanduser()
    except Exception:
        return None

    candidates: list[Path] = []
    if raw_path.is_absolute():
        candidates.append(raw_path)
        remapped = _remap_known_local_calibration_path(raw_path)
        if remapped != raw_path:
            candidates.append(remapped)
    else:
        images_dir = get_images_dir()
        if raw_path.parts and raw_path.parts[0] == images_dir.name:
            candidates.append(images_dir.parent / raw_path)
        candidates.append(images_dir / raw_path)
        candidates.append(raw_path)

    seen: set[str] = set()
    for candidate in candidates:
        key = str(candidate)
        if key in seen:
            continue
        seen.add(key)
        try:
            if candidate.exists() and candidate.is_file():
                return candidate
        except Exception:
            continue
    return None


def _select_representative_calibration_image_path(calibration: dict | None) -> Path | None:
    record = dict(calibration or {})
    local_image = _resolve_local_calibration_asset_path(record.get('image_filepath'))
    if local_image is not None:
        return local_image

    measurements_json = record.get('measurements_json')
    if isinstance(measurements_json, (dict, list, tuple)):
        loaded = measurements_json
    elif measurements_json:
        try:
            loaded = json.loads(str(measurements_json))
        except Exception:
            loaded = None
    else:
        loaded = None

    if not isinstance(loaded, dict):
        return None

    for entry in loaded.get('images', []):
        if not isinstance(entry, dict):
            continue
        path = _resolve_local_calibration_asset_path(entry.get('path'))
        if path is not None:
            return path
    return None


def _calibration_reference_save_format() -> tuple[str, str, dict, str]:
    if features.check('webp'):
        return 'WEBP', 'image/webp', {'quality': 82, 'method': 4}, '.webp'
    return 'JPEG', 'image/jpeg', {'quality': 88, 'optimize': True}, '.jpg'


def _calibration_reference_image_bytes(path: Path) -> tuple[bytes, str, str]:
    with Image.open(path) as image:
        image = ImageOps.exif_transpose(image)
        if image.mode in {'RGBA', 'LA'} or 'transparency' in image.info:
            rgba = image.convert('RGBA')
            background = Image.new('RGB', rgba.size, (255, 255, 255))
            background.paste(rgba, mask=rgba.getchannel('A'))
            image = background
        elif image.mode != 'RGB':
            image = image.convert('RGB')
        image.thumbnail((_CALIBRATION_REFERENCE_MAX_EDGE, _CALIBRATION_REFERENCE_MAX_EDGE), Image.Resampling.LANCZOS)

        format_name, mime_type, save_options, extension = _calibration_reference_save_format()
        buffer = io.BytesIO()
        image.save(buffer, format=format_name, **save_options)
        return buffer.getvalue(), mime_type, extension


def _calibration_reference_storage_key(user_id: str, calibration_uuid: str, extension: str) -> str:
    key = f"{str(user_id).strip()}/{str(calibration_uuid).strip()}/reference{extension}"
    return _normalize_cloud_media_key(key)


def _sanitize_calibration_cache_component(value: str | None, fallback: str) -> str:
    text = str(value or "").strip()
    if not text:
        return fallback
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", Path(text).name).strip("._")
    return cleaned or fallback


def _normalize_calibration_cache_extension(value: str | None, fallback: str = ".jpg") -> str:
    text = str(value or "").strip().lower()
    if not text:
        return fallback
    if not text.startswith("."):
        text = f".{text}"
    cleaned = re.sub(r"[^a-z0-9.]+", "", text)
    if not cleaned:
        return fallback
    if not cleaned.startswith("."):
        cleaned = f".{cleaned.lstrip('.')}"
    return cleaned if cleaned != "." else fallback


def _calibration_recovery_cache_root() -> Path:
    return app_data_dir() / "cloud_cache" / "calibrations"


def _calibration_recovery_cache_path(
    calibration_uuid: str | None,
    cloud_key: str | None = None,
    desired_extension: str | None = None,
) -> Path:
    uuid_value = _normalize_calibration_uuid(calibration_uuid)
    folder_name = uuid_value or _sanitize_calibration_cache_component(calibration_uuid, "unknown_calibration")
    normalized_key = _normalize_cloud_media_key(cloud_key)
    inferred_extension = Path(normalized_key).suffix if normalized_key else ""
    extension = _normalize_calibration_cache_extension(desired_extension or inferred_extension, ".jpg")
    return _calibration_recovery_cache_root() / folder_name / f"reference{extension}"


def _calibration_reference_recovery_state(calibration: dict | None) -> dict[str, object]:
    record = dict(calibration or {})
    image_filepath = str(record.get("image_filepath") or "").strip() or None
    image_storage_path = _normalize_cloud_media_key(record.get("image_storage_path")) or None
    calibration_uuid = _normalize_calibration_uuid(record.get("calibration_uuid"))
    local_original_path = _resolve_existing_local_calibration_asset_path(image_filepath)
    local_original_exists = local_original_path is not None
    return {
        "calibration_uuid": calibration_uuid,
        "image_filepath": image_filepath,
        "image_storage_path": image_storage_path,
        "local_original_exists": local_original_exists,
        "local_original_missing": bool(image_filepath and not local_original_exists),
        "local_original_path": local_original_path,
        "recovery_available": bool(calibration_uuid and image_storage_path and not local_original_exists),
    }


def download_calibration_reference_to_cache(
    client: "SporelyCloudClient",
    calibration: dict | None,
) -> dict[str, object]:
    """Download a cloud calibration reference image into the local cache.

    This helper is intentionally soft-failing and does not mutate the input
    calibration row or any database records.
    """
    state = _calibration_reference_recovery_state(calibration)
    result = dict(state)
    result.update(
        {
            "status": "skipped",
            "warning": None,
            "cache_path": None,
            "downloaded": False,
        }
    )

    calibration_uuid = state.get("calibration_uuid")
    image_storage_path = state.get("image_storage_path")
    if not calibration_uuid:
        result["status"] = "skipped_invalid_calibration_uuid"
        result["warning"] = "calibration ?: skipped recovery because calibration_uuid is missing or invalid"
        return result

    if state.get("local_original_exists"):
        result["status"] = "skipped_local_original_exists"
        return result

    if not image_storage_path:
        result["status"] = "unavailable_missing_storage_path"
        result["warning"] = (
            f"calibration {calibration_uuid}: skipped recovery because image_storage_path is missing"
        )
        return result

    cache_root = _calibration_recovery_cache_root() / str(calibration_uuid)
    cache_root.mkdir(parents=True, exist_ok=True)
    initial_extension = _normalize_calibration_cache_extension(Path(str(image_storage_path)).suffix or ".jpg")
    temp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=cache_root,
            prefix="reference_",
            suffix=initial_extension,
            delete=False,
        ) as tmp:
            temp_path = Path(tmp.name)

        downloaded_path = Path(client.download_image_file(str(image_storage_path), temp_path))
        if not downloaded_path.exists():
            raise RuntimeError("downloaded calibration reference image was not written")

        detected_extension = _detected_image_extension(downloaded_path)
        final_path = _calibration_recovery_cache_path(
            calibration_uuid,
            str(image_storage_path),
            detected_extension,
        )
        if downloaded_path != final_path:
            downloaded_path.replace(final_path)
            downloaded_path = final_path

        result["status"] = "downloaded_to_cache"
        result["downloaded"] = True
        result["cache_path"] = downloaded_path
        return result
    except Exception as exc:
        detail = str(exc or "").strip() or exc.__class__.__name__
        result["status"] = "download_failed"
        result["warning"] = f"calibration {calibration_uuid}: skipped recovery download ({detail})"
        return result
    finally:
        if temp_path and temp_path.exists():
            try:
                temp_path.unlink()
            except Exception:
                pass


def _new_original_upload_summary(enabled: bool) -> dict[str, int | bool]:
    return {
        "enabled": bool(enabled),
        "uploaded": 0,
        "skipped_disabled": 0,
        "skipped_ineligible": 0,
        "skipped_too_large": 0,
        "failed_uploads": 0,
    }


def _format_original_count(count: int, label: str) -> str:
    total = max(0, int(count))
    return f"{total} {label}"


def format_original_upload_summary(original_summary: dict | None) -> str | None:
    summary = dict(original_summary or {})
    if not bool(summary.get("enabled")):
        return None

    uploaded = max(0, int(summary.get("uploaded") or 0))
    skipped_disabled = max(0, int(summary.get("skipped_disabled") or 0))
    skipped_ineligible = max(0, int(summary.get("skipped_ineligible") or 0))
    skipped_too_large = max(0, int(summary.get("skipped_too_large") or 0))
    failed_uploads = max(0, int(summary.get("failed_uploads") or 0))

    skipped_total = skipped_disabled + skipped_ineligible + skipped_too_large
    if not any((uploaded, skipped_total, failed_uploads)):
        return None

    parts: list[str] = []
    if uploaded:
        parts.append(_format_original_count(uploaded, "uploaded"))
    if skipped_total:
        parts.append(_format_original_count(skipped_total, "skipped"))
    if failed_uploads:
        parts.append(_format_original_count(failed_uploads, "failed"))
    return f"Original uploads: {', '.join(parts)}."


def format_original_recovery_summary(recovery_result: dict | None) -> str | None:
    result = dict(recovery_result or {})
    status = str(result.get("status") or "").strip()
    if not status or status == "skipped_disabled":
        return None
    if status == "downloaded_to_cache":
        return "Original recovery: 1 downloaded."
    if status == "download_failed":
        return "Original recovery: 1 failed."
    if status.startswith("skipped_"):
        return "Original recovery: 1 skipped."
    return None


_IMG_PUSH_COLS = [
    'sort_order', 'image_type', 'micro_category', 'objective_name',
    'calibration_uuid',
    'captured_at',
    'scale_microns_per_pixel', 'resample_scale_factor',
    'mount_medium', 'stain',
    # `sample_type` is now specimen condition only (Not_set / Fresh / Dried).
    # `sample_source` records where the material came from (Spore_print,
    # Hymenium, Stipe, Pileus, Context, Other). Legacy sample_type='Spore_print'
    # rows are backfilled into sample_source at push time — see
    # `_normalize_image_push_sample_fields`.
    'sample_type', 'sample_source',
    'contrast', 'measure_color',
    'crop_mode', 'notes',
    'gps_source', 'storage_path',
    'ai_crop_x1', 'ai_crop_y1', 'ai_crop_x2', 'ai_crop_y2',
    'ai_crop_source_w', 'ai_crop_source_h', 'ai_crop_is_custom',
]
_IMG_UPLOAD_META_COLS = [
    'upload_mode',
    'source_width',
    'source_height',
    'stored_width',
    'stored_height',
    'stored_bytes',
]

_MEAS_PUSH_COLS = [
    'length_um', 'width_um', 'measurement_type',
    'gallery_rotation',
    'p1_x', 'p1_y', 'p2_x', 'p2_y',
    'p3_x', 'p3_y', 'p4_x', 'p4_y',
    'measured_at',
]

_SETTING_CLOUD_MEDIA_SIGNATURE = "sporely_cloud_media_signature_v1"
_SETTING_LINKED_CLOUD_USER_ID = "linked_cloud_user_id"
_CLEAN_CLOUD_IMAGE_CONVERTER_VERSION = "1"
_REMOTE_SYNC_TIMESTAMP_GRACE_SECONDS = 5.0
_CLOUD_THUMB_MAX_EDGE = 400
_CALIBRATION_REFERENCE_MAX_EDGE = 2048

# Fields whose change forces re-encoding of the uploaded WebP. AI crop is
# stored as descriptive metadata alongside the image — _prepare_cloud_image_upload_file
# does NOT apply it to the uploaded bytes — so a change to any AI crop field
# only patches the cloud row and must NOT force prepare_images_cb / WebP prep.
# Everything in this set must actually change the encoded bytes.
_LOCAL_MEDIA_PREP_RENDER_AFFECTING_IMAGE_FIELDS = frozenset()

# Descriptive image-row fields we may sync via a metadata-only patch (no WebP
# encoded, no bytes uploaded). Used both to classify sync changes and to
# document what the "metadata-only image sync" decision covers.
_IMAGE_METADATA_ONLY_FIELDS = frozenset({
    'captured_at',
    'ai_crop_x1',
    'ai_crop_y1',
    'ai_crop_x2',
    'ai_crop_y2',
    'ai_crop_source_w',
    'ai_crop_source_h',
    'ai_crop_is_custom',
    'crop_mode',
    'notes',
    'calibration_uuid',
    'sort_order',
    'image_type',
    'micro_category',
    'objective_name',
    'scale_microns_per_pixel',
    'mount_medium',
    'stain',
    'sample_type',
    'sample_source',
    'contrast',
    'measure_color',
    'gps_source',
})

_LOCAL_MEDIA_PREP_RENDER_AFFECTING_TOP_LEVEL_FIELDS = frozenset({
    'render_version',
    'cloud_image_size_mode',
})


PreparedImagesCallback = Callable[[dict, ProgressCallback | None], tuple[list[dict], object | None, list[str]]]


ACCOUNT_MISMATCH_MESSAGE = (
    "This local database belongs to another Sporely Cloud account. "
    "Sign in with that account, or switch to the Sporely profile for this account. "
    "Use 'Reset Cloud Sync' in Settings only if you want to upload this data "
    "to the signed-in account as new observations."
)
FREE_TIER_PRIVACY_SLOT_LIMIT = 20
_IMAGE_TOO_LARGE_FOR_PLAN_FIRST_LINE_RE = re.compile(
    r"(?i)^\s*(?:Image(?:\s+is)?\s+too\s+large(?:\s+for\s+your\s+plan)?(?:\.\s*Make it smaller or upgrade to Pro\.)?|Image\s+too\s+large\s+for\s+plan)\s*$"
)


def cloud_observation_uses_privacy_slot(observation: dict | None) -> bool:
    """Mirror of the server privacy-slot trigger (sporely-web
    20260626110000): a non-draft observation that is not public, or whose
    location precision is fuzzed/region/hidden. Missing values coalesce to
    not-draft, 'public' and 'exact' as on the server."""
    record = dict(observation or {})
    if _normalize_observation_bool_value(record.get('is_draft'), default=False):
        return False
    sharing_scope = _normalize_sharing_scope(
        record.get('visibility') or record.get('sharing_scope'),
        fallback='public',
    )
    location_precision = ObservationDB._normalize_location_precision(record.get('location_precision'))
    return sharing_scope != 'public' or location_precision in {'fuzzed', 'region', 'hidden'}


def count_cloud_privacy_slots(remote_observations: list[dict] | None) -> int:
    return sum(1 for row in list(remote_observations or []) if cloud_observation_uses_privacy_slot(row))


def _parse_postgrest_content_range_total(content_range: str | None) -> int | None:
    text = str(content_range or '').strip()
    if not text or '/' not in text:
        return None
    total_text = text.rsplit('/', 1)[-1].strip()
    if total_text == '*':
        return None
    try:
        return int(total_text)
    except (TypeError, ValueError):
        return None


def fetch_cloud_usage_summary(client) -> dict:
    profile = normalize_cloud_plan_profile({})
    profile_loaded = False
    privacy_count_loaded = False
    privacy_loaded = False
    privacy_slots_used: int | None = None
    profile_error = ''
    privacy_error = ''
    if client is not None:
        try:
            profile = normalize_cloud_plan_profile(client.fetch_cloud_plan_profile())
            profile_loaded = True
        except Exception as exc:
            profile = normalize_cloud_plan_profile({})
            profile_error = format_cloud_sync_error_details(exc)
            if profile_error:
                logger.warning(
                    "Cloud plan profile lookup failed for user_id=%s: %s",
                    getattr(client, 'user_id', ''),
                    profile_error,
                )
        try:
            count_method = getattr(client, 'count_remote_privacy_slots', None)
            if callable(count_method):
                privacy_slots_used = int(count_method())
                privacy_count_loaded = True
        except Exception as exc:
            privacy_slots_used = None
            privacy_error = format_cloud_sync_error_details(exc)
            if privacy_error:
                logger.warning(
                    "Cloud privacy slot count failed for user_id=%s: %s",
                    getattr(client, 'user_id', ''),
                    privacy_error,
                )
    has_pro_access = bool(profile.get('has_pro_access') or str(profile.get('cloud_plan') or '').strip().lower() == 'pro')
    privacy_slots_limit = None if has_pro_access else FREE_TIER_PRIVACY_SLOT_LIMIT
    privacy_loaded = bool(profile_loaded and privacy_count_loaded)
    if not privacy_loaded:
        privacy_slots_used = None
    privacy_slots_available = None if privacy_slots_limit is None or not privacy_loaded else max(
        0,
        int(privacy_slots_limit) - int(privacy_slots_used),
    )
    error_messages = []
    if profile_error:
        error_messages.append(f"Profile lookup: {profile_error}")
    if privacy_error:
        error_messages.append(f"Private slot count: {privacy_error}")
    summary = dict(profile)
    summary.update({
        'privacy_slots_used': privacy_slots_used,
        'privacySlotsUsed': privacy_slots_used,
        'privacy_slot_count': privacy_slots_used,
        'privacySlotCount': privacy_slots_used,
        'privacy_slots_limit': privacy_slots_limit,
        'privacySlotsLimit': privacy_slots_limit,
        'privacy_slots_available': privacy_slots_available,
        'privacySlotsAvailable': privacy_slots_available,
        'cloud_profile_loaded': profile_loaded,
        'cloudProfileLoaded': profile_loaded,
        'cloud_privacy_usage_loaded': privacy_loaded,
        'cloudPrivacyUsageLoaded': privacy_loaded,
        'cloud_usage_loaded': bool(profile_loaded and privacy_loaded),
        'cloudUsageLoaded': bool(profile_loaded and privacy_loaded),
        'cloud_profile_error': profile_error or None,
        'cloudProfileError': profile_error or None,
        'cloud_privacy_usage_error': privacy_error or None,
        'cloudPrivacyUsageError': privacy_error or None,
        'cloud_usage_error': "\n".join(error_messages),
        'cloudUsageError': "\n".join(error_messages),
        'cloud_usage_error_messages': error_messages,
        'cloudUsageErrorMessages': error_messages,
    })
    return summary


# Hints that identify a *terminal* refresh-token invalidation coming from
# Supabase's refresh endpoint.  Anything matching this list means the
# session cannot be resumed and the user must sign in again.  A plain
# 401 or an expired-JWT hint is NOT enough — those are recoverable by
# refreshing.
_CLOUD_REAUTH_REQUIRED_HINTS = (
    'invalid_grant',
    'invalid refresh token',
    'refresh token not found',
    'refresh_token_not_found',
    'refresh_token_already_used',
)


def is_cloud_reauth_required_error(error) -> bool:
    """Strict classification: is this error terminal for the current session?

    Returns True only when we can prove the stored refresh token itself
    is dead — e.g. the refresh endpoint returned ``invalid_grant`` — so
    the UI can prompt the user to sign in again.  A wrapper such as
    ``CloudTemporarilyUnavailableError`` chained from a generic ``"auth
    refresh failed"`` string is NOT sufficient: that shape can result
    from a rotation race or a transient Supabase blip, and treating it
    as terminal would wipe a still-valid refresh token on next restart.
    """
    if isinstance(error, CloudReauthRequiredError):
        return True
    seen: set[int] = set()
    value = error
    while value is not None:
        if isinstance(value, CloudReauthRequiredError):
            return True
        try:
            marker = id(value)
        except Exception:
            marker = None
        if marker is not None:
            if marker in seen:
                break
            seen.add(marker)
        value = getattr(value, '__cause__', None) or getattr(value, '__context__', None)
    code, texts = _collect_sync_error_details(error)
    haystack = ' '.join(dict.fromkeys(texts)).lower()
    return any(hint in haystack for hint in _CLOUD_REAUTH_REQUIRED_HINTS)


def _sleep_supabase_backoff(attempt: int) -> None:
    delay = min(
        _SUPABASE_REQUEST_BACKOFF_MAX_SECONDS,
        _SUPABASE_REQUEST_BACKOFF_BASE_SECONDS * (2 ** max(0, int(attempt))),
    )
    if delay <= 0:
        return
    time.sleep(random.uniform(0.0, delay))


def _sleep_supabase_retry(response: requests.Response, attempt: int) -> None:
    """Honor bounded Retry-After seconds, otherwise use jittered backoff."""
    try:
        retry_after = float(response.headers.get('Retry-After', ''))
    except (AttributeError, TypeError, ValueError):
        retry_after = 0.0
    if retry_after > 0:
        time.sleep(min(60.0, retry_after))
        return
    _sleep_supabase_backoff(attempt)


def _request_exception_is_transient(error: Exception) -> bool:
    if isinstance(error, (requests.Timeout, requests.ConnectionError)):
        return True
    _, texts = _collect_sync_error_details(error)
    haystack = ' '.join(dict.fromkeys(texts)).lower()
    return any(hint in haystack for hint in _SUPABASE_TRANSIENT_ERROR_HINTS)


def _response_indicates_transient_supabase_error(response: requests.Response) -> bool:
    try:
        status_code = int(getattr(response, 'status_code', 0) or 0)
    except Exception:
        status_code = 0
    if status_code in _SUPABASE_TRANSIENT_STATUS_CODES:
        return True
    try:
        text = str(getattr(response, 'text', '') or '').strip().lower()
    except Exception:
        text = ''
    if not text:
        return False
    return any(hint in text for hint in _SUPABASE_TRANSIENT_ERROR_HINTS)


def _response_indicates_auth_error(response: requests.Response) -> bool:
    try:
        status_code = int(getattr(response, 'status_code', 0) or 0)
    except Exception:
        status_code = 0
    if status_code == 401:
        return True
    # 403 is intentionally excluded: PostgREST/Supabase return 403 for
    # RLS denials, which are authorization failures and must not trigger
    # a token refresh or session wipe.
    try:
        return is_cloud_auth_error(getattr(response, 'text', ''))
    except Exception:
        return False


def _write_answer_proves_nothing(response) -> bool:
    """An unsuccessful write answer that proves nothing about the statement:
    a rate limit, or a gateway or server failure without a SQLSTATE (a
    database refusal carries one and is definite)."""
    status = int(getattr(response, 'status_code', 0) or 0)
    if status == 429:
        return True
    if status < 500:
        return False
    try:
        body = response.json()
    except Exception:
        body = None
    code = str((body or {}).get('code') or '') if isinstance(body, dict) else ''
    return not re.fullmatch(r'[0-9A-Z]{5}', code)


def _require_read_request(method: str, url: str) -> None:
    """The retried transport carries reads only: GET/HEAD, or a POST to a
    read RPC. Every write goes through ``sync_writer.send_once``."""
    verb = str(method or '').upper()
    if verb in {'GET', 'HEAD'}:
        return
    prefix = f'{SUPABASE_URL}/rest/v1/rpc/'
    path = urlsplit(str(url)).path
    if verb == 'POST' and str(url).startswith(prefix) and '?' not in str(url) \
            and str(url)[len(prefix):] in _UPLOAD_REFUSAL_READ_RPCS:
        return
    raise WriteTicketError(f'{verb} {path}: a write is sent through sync_writer.send_once, never retried')


def _request_with_transient_retry(
    request_callable,
    method: str,
    url: str,
    *,
    refresh_on_auth_error: bool = False,
    refresh_callback: Callable[[], bool] | None = None,
    **kwargs,
):
    last_response: requests.Response | None = None
    refreshed = False
    for attempt in range(_SUPABASE_REQUEST_MAX_ATTEMPTS):
        try:
            response = request_callable(method, url, **kwargs)
        except Exception as exc:
            if isinstance(exc, requests.RequestException) and _request_exception_is_transient(exc):
                if attempt < _SUPABASE_REQUEST_MAX_ATTEMPTS - 1:
                    _sleep_supabase_backoff(attempt)
                    continue
                raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from exc
            raise

        last_response = response
        if getattr(response, 'ok', False):
            return response

        if refresh_on_auth_error and not refreshed and _response_indicates_auth_error(response):
            refreshed = True
            try:
                refreshed_ok = bool(refresh_callback()) if callable(refresh_callback) else False
            except CloudTemporarilyUnavailableError:
                raise
            except CloudReauthRequiredError:
                # Propagate untouched — this is the only way callers can
                # tell that the refresh token itself is dead.
                raise
            except Exception as exc:
                raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from exc
            if refreshed_ok:
                continue
            raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from CloudSyncError(
                f'{method} {url} status={getattr(response, "status_code", "")}: refresh unavailable'
            )

        if _response_indicates_transient_supabase_error(response):
            if attempt < _SUPABASE_REQUEST_MAX_ATTEMPTS - 1:
                _sleep_supabase_retry(response, attempt)
                continue
            raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from CloudSyncError(
                f'{method} {url} status={getattr(response, "status_code", "")}: {getattr(response, "text", "")}'
            )
        return response

    if last_response is not None:
        return last_response
    raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE)


def _normalize_cloud_user_id(value: str | None) -> str:
    return str(value or '').strip()


def _decode_jwt_subject(access_token: str | None) -> str:
    token = str(access_token or '').strip()
    parts = token.split('.')
    if len(parts) < 2:
        return ''
    payload = parts[1]
    padding = '=' * (-len(payload) % 4)
    try:
        data = json.loads(base64.urlsafe_b64decode((payload + padding).encode('ascii')).decode('utf-8'))
    except Exception:
        return ''
    return _normalize_cloud_user_id(data.get('sub') if isinstance(data, dict) else None)


def _decode_jwt_expiry(access_token: str | None) -> int | None:
    """Return the ``exp`` claim (unix seconds) of *access_token* or None.

    None signals the token is either missing or not decodable — callers
    should treat that as "unknown expiry" rather than "expired".
    """
    token = str(access_token or '').strip()
    parts = token.split('.')
    if len(parts) < 2:
        return None
    payload = parts[1]
    padding = '=' * (-len(payload) % 4)
    try:
        data = json.loads(base64.urlsafe_b64decode((payload + padding).encode('ascii')).decode('utf-8'))
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    exp = data.get('exp')
    try:
        return int(exp) if exp is not None else None
    except Exception:
        return None


# Number of seconds before ``exp`` at which we treat a JWT as "about to
# expire" and refresh proactively.  Supabase access tokens are typically
# 60 minutes, so 5 minutes gives comfortable headroom without spamming
# the refresh endpoint on healthy sessions.
_CLOUD_JWT_EXPIRY_LEEWAY_SECONDS = 5 * 60


def _jwt_expires_soon(
    access_token: str | None,
    *,
    leeway_seconds: int = _CLOUD_JWT_EXPIRY_LEEWAY_SECONDS,
    now: float | None = None,
) -> bool:
    """True when *access_token* has expired or is within *leeway_seconds*.

    An undecodable token returns False here — callers rely on a normal
    401 to detect death for tokens whose expiry we can't inspect.
    """
    exp = _decode_jwt_expiry(access_token)
    if exp is None:
        return False
    current = float(now) if now is not None else time.time()
    return exp <= current + max(0, int(leeway_seconds))


def _read_current_cloud_session_settings() -> tuple[str | None, str | None, str | None]:
    """Snapshot the current on-disk session tokens.

    Returns a triple ``(access_token, user_id, refresh_token)`` where
    each element is either a non-empty string or None.  Reading through
    a single helper keeps every call site symmetric with respect to
    ``get_app_settings()`` monkeypatches in tests.
    """
    settings = get_app_settings()
    access_raw = str(settings.get('cloud_access_token') or '').strip()
    user_raw = _normalize_cloud_user_id(settings.get('cloud_user_id'))
    refresh_raw = str(settings.get('cloud_refresh_token') or '').strip()
    return (
        access_raw or None,
        user_raw or None,
        refresh_raw or None,
    )


# Serializes refresh attempts across every :class:`SporelyCloudClient`
# instance in this process.  Supabase refresh tokens are single-use with
# reuse detection, so two workers racing to refresh with the same token
# is a common cause of spurious "invalid_grant" errors.  Holding this
# lock while re-reading settings, choosing the newest refresh token,
# calling the refresh endpoint, and persisting the result turns that
# race into a wait — the second thread arrives after the first has
# already saved rotated tokens and simply adopts them.
_CLOUD_REFRESH_LOCK = threading.RLock()

# Every write of the stored session (sign-in, a saved refresh, sign-out)
# bumps this generation under a short lock that is never held across a
# network call. A refresh records the generation before its request and
# persists the refreshed tokens only if no other session write happened
# meanwhile, so a sign-out or a sign-in to another account during the
# request is never undone by the old session's refresh response.
_CLOUD_SESSION_WRITE_LOCK = threading.RLock()
_cloud_session_generation = 0


def _current_cloud_session_generation() -> int:
    with _CLOUD_SESSION_WRITE_LOCK:
        return _cloud_session_generation


def _write_cloud_session_settings(updates: dict) -> None:
    """Write session settings and start a new session generation."""
    global _cloud_session_generation
    with _CLOUD_SESSION_WRITE_LOCK:
        _cloud_session_generation += 1
        update_app_settings(updates)


def _persist_loaded_session(client, generation: int):
    """Save a session refreshed from stored settings read in ``generation``.

    When another session write happened while the refresh request was in
    flight, nothing is saved: a newer valid session of the same account (a
    concurrent loader's) is adopted, and after a sign-out or a sign-in to
    another account the result is None.
    """
    with _CLOUD_SESSION_WRITE_LOCK:
        if _current_cloud_session_generation() == generation:
            client.save_credentials()
            return client
        access, user_id, refresh = _read_current_cloud_session_settings()
        if (
            access
            and _settings_session_is_compatible(client.user_id, user_id, access)
            and not _jwt_expires_soon(access)
        ):
            client._adopt_session_from_values(access, user_id, refresh)
            return client
        return None


def _settings_session_is_compatible(
    client_user_id: str | None,
    settings_user_id: str | None,
    settings_access_token: str | None,
) -> bool:
    """Return True when on-disk session tokens are safe to adopt.

    The rules mirror the Stage-4 spec:

    * A client with no identity yet (``client_user_id`` empty/None) can
      adopt anything — this is the fresh-startup / just-signed-in shape.
    * If both the client and settings carry an explicit ``user_id``,
      they must match.
    * If settings does not carry a ``user_id`` but does carry an
      access token, we accept adoption iff the token's ``sub`` claim
      decodes to the client's user id.
    * If settings carries neither a matching ``user_id`` nor a
      decodable access-token subject, and the client already has an
      identity, we refuse — we cannot prove ownership.
    * If settings is entirely empty (no user id and no access token),
      there is nothing to adopt and nothing to conflict with; the
      caller may proceed with its own tokens.
    """
    client_id = _normalize_cloud_user_id(client_user_id) or None
    if not client_id:
        return True
    settings_id = _normalize_cloud_user_id(settings_user_id) or None
    if settings_id:
        return settings_id == client_id
    # No settings user id.  If settings holds no access token either,
    # there is no on-disk session to conflict with — treat as
    # compatible so the caller can proceed with its own refresh token.
    token_text = str(settings_access_token or '').strip()
    if not token_text:
        return True
    subject = _decode_jwt_subject(token_text)
    if not subject:
        # Access token present but its subject is undecodable — refuse
        # to adopt because we cannot verify ownership.
        return False
    return subject == client_id


def _load_linked_cloud_user_id() -> str:
    return _normalize_cloud_user_id(get_app_settings().get(_SETTING_LINKED_CLOUD_USER_ID))


def _save_linked_cloud_user_id(user_id: str) -> None:
    normalized = _normalize_cloud_user_id(user_id)
    if normalized:
        update_app_settings({_SETTING_LINKED_CLOUD_USER_ID: normalized})


def drop_linked_cloud_user_id(settings: dict) -> None:
    """Remove the account link from a settings dict the caller will save.

    The link lives in profile settings, not in the database, so it would
    otherwise carry over to whatever database the profile opens next and
    skip the first-link ownership check. Without it, the next sync runs
    ``_verify_unlinked_database_owner`` against the new database. Dropping
    it in the same write that switches the database leaves no moment in
    which the new database is linked to the old account.
    """
    settings.pop(_SETTING_LINKED_CLOUD_USER_ID, None)


def forget_linked_cloud_user_id() -> None:
    """Drop the stored account link (see :func:`drop_linked_cloud_user_id`)."""
    with APP_SETTINGS_LOCK:  # no other write may land between the read and the save
        settings = get_app_settings()
        if _SETTING_LINKED_CLOUD_USER_ID in settings:
            drop_linked_cloud_user_id(settings)
            save_app_settings(settings)


_FIRST_LINK_OWNERSHIP_SAMPLE = 50


def _local_synced_observation_cloud_ids(limit: int = _FIRST_LINK_OWNERSHIP_SAMPLE) -> list[str]:
    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT cloud_id FROM observations "
            "WHERE cloud_id IS NOT NULL AND TRIM(CAST(cloud_id AS TEXT)) <> '' "
            "ORDER BY synced_at IS NULL, synced_at DESC, id DESC LIMIT ?",
            (int(limit),),
        ).fetchall()
    finally:
        conn.close()
    return [str(row[0]).strip() for row in rows]


def _verify_unlinked_database_owner(client: "SporelyCloudClient") -> None:
    """Refuse to adopt an account that owns none of this DB's synced observations.

    The link lives in per-profile app settings, so a copied or restored
    database can arrive unlinked while still holding another account's
    cloud ids. Only a database with no synced observations (new, or reset
    through Reset Cloud Sync) may bind to any account; otherwise the account
    must own every observation in the sample (up to
    ``_FIRST_LINK_OWNERSHIP_SAMPLE``, most recently synced first), so a
    database whose sample holds rows of two accounts binds to neither (F10).
    A sampled cloud id that is not a valid observation id fails closed.
    """
    local_ids = _local_synced_observation_cloud_ids()
    if not local_ids:
        return
    sampled: set[int] = set()
    for value in local_ids:
        text = str(value or '').strip()
        if not (text.isascii() and text.isdigit()):
            raise AccountMismatchError(ACCOUNT_MISMATCH_MESSAGE)
        sampled.add(int(text))
    owned: set[int] = set()
    for value in client.list_owned_observation_ids(local_ids) or ():
        text = str(value or '').strip()
        if text.isascii() and text.isdigit():
            owned.add(int(text))
    if not sampled <= owned:
        raise AccountMismatchError(ACCOUNT_MISMATCH_MESSAGE)


def ensure_database_linked_to_cloud_user(client: "SporelyCloudClient") -> str:
    """Bind this local DB to the active cloud account, or reject a mismatch."""
    current_user_id = ""
    token_user_id = ""
    try:
        token_user_id = _normalize_cloud_user_id(_decode_jwt_subject(getattr(client, 'access_token', None)))
    except Exception:
        token_user_id = ""
    if token_user_id:
        current_user_id = token_user_id
        try:
            if getattr(client, 'user_id', '') != token_user_id:
                client.user_id = token_user_id
        except Exception:
            pass
    if not current_user_id:
        current_user_id = _normalize_cloud_user_id(getattr(client, 'user_id', ''))
    if not current_user_id and hasattr(client, 'fetch_current_user_id'):
        current_user_id = _normalize_cloud_user_id(client.fetch_current_user_id())
    if not current_user_id:
        raise CloudSyncError("Could not verify the active Sporely Cloud account before syncing.")
    linked_user_id = _load_linked_cloud_user_id()
    if not linked_user_id:
        _verify_unlinked_database_owner(client)
        _save_linked_cloud_user_id(current_user_id)
        return current_user_id
    if linked_user_id != current_user_id:
        raise AccountMismatchError(ACCOUNT_MISMATCH_MESSAGE)
    return current_user_id


def _create_payload_with_pair(client, payload: dict, obs: dict) -> dict:
    """The INSERT payload, with its location pair when known.

    A compatible attributed pair travels with the coordinates in the one
    INSERT; otherwise both fields are omitted (NULL/NULL).
    """
    source, status = provenance_pair(obs)
    if (
        not getattr(client, '_observation_location_provenance_unsupported', False)
        and location_pair_is_writable(
            source, status, payload.get('gps_latitude'), payload.get('gps_longitude'),
        )
    ):
        return dict(payload, location_source=source, location_status=status)
    return dict(payload)


def _post_new_observation(client, payload: dict, obs: dict, *, local_id: int | None = None,
                          marker: dict | None = None) -> list[dict]:
    """INSERT a new cloud observation once (D0 §10 point 2).

    ``payload`` is the frozen marker's phase-1 payload, the location pair
    included. A target without the provenance columns refuses it (a definite
    answer: nothing was written); the payload without the pair then replaces
    the marker's before the one resend.
    """
    try:
        return client._post('observations', payload, write='observation.create')
    except CreateTransportError:
        raise
    except CloudSyncError as exc:
        if 'location_source' not in payload or not _MISSING_LOCATION_PROVENANCE_COLUMN_PATTERN.search(
            str(exc or '').lower()
        ):
            raise
    client._observation_location_provenance_unsupported = True
    reduced = {k: v for k, v in payload.items() if k not in {'location_source', 'location_status'}}
    if marker is not None and local_id is not None:
        marker['phase1'] = dict(reduced)
        if not persist_create_marker(int(local_id), marker, replace=True):
            raise LinkInstallRefusedError(int(local_id), '', 'create_marker')
    return client._post('observations', reduced, write='observation.create')


def _normalize_observation_sync_field(field: str) -> str:
    normalized = str(field or '').strip()
    if normalized in {'visibility', 'sharing_scope'}:
        return 'sharing_scope'
    return normalized


def _non_blocking_local_only_fields(field_changes: dict) -> frozenset[str]:
    if 'local_payload' not in field_changes:
        return _PULL_NON_BLOCKING_LOCAL_ONLY_FIELDS
    local_payload = dict(field_changes.get('local_payload') or {})
    identification_is_empty = not any(
        str(local_payload.get(field) or '').strip()
        for field in ('genus', 'species', 'common_name', 'species_guess')
    )
    if identification_is_empty:
        return frozenset()
    return _PULL_NON_BLOCKING_LOCAL_ONLY_FIELDS


def _remaining_local_changes_after_remote_merge(
    field_changes: dict,
    *,
    local_media_changed: bool,
) -> bool:
    non_blocking_fields = _non_blocking_local_only_fields(field_changes)
    blocking_local_only_fields = {
        str(field or '').strip()
        for field in (field_changes.get('local_only_fields') or [])
        if str(field or '').strip() not in non_blocking_fields
    }
    return bool(blocking_local_only_fields or field_changes.get('conflict_fields') or local_media_changed)


def _commit_linked_observation(client, obs: dict, cloud_id: str, remote: dict, *,
                               settle: bool | None = None, settle_through: int | None = None,
                               create_attempt: dict | None = None, review=UNSET) -> None:
    # A row under review links only on exactly the read it was judged on
    # (the copies converged): an edit since keeps the review.
    link_requires_read = _observation_under_review(int(obs['id']))
    """Commit a link made without a cloud write, crash-safely.

    One guarded local transaction (``install_link``, B2) stores the
    ``cloud_id`` and the fetched ``remote`` row the link was judged on as the
    sync baseline, and settles the row; it is refused, and nothing is linked,
    when the row was unlinked or reset since the push read it. The legacy
    marker is cleared after it. A crash before it leaves the row unlinked (L0), and the
    retry repeats the same read-only decision; a crash after it leaves a
    linked row whose baseline and pending work survive the restart. The
    status is ``dirty`` while the create's identity step is unfinished
    (``interrupted_identity_step``), so the selection still goes out through
    the ordinary push, never as part of the link.

    A create marker's adoption (D0 §10) decides instead: ``settle`` (a
    one-phase create found as sent) up to the marker's revision
    (``settle_through``), and ``create_attempt``, the marker's phase 2,
    handed over as the row's attempt with the link.
    """
    local_id = int(obs['id'])
    cloud_value = str(cloud_id or '').strip()
    images = [dict(row or {}) for row in (client.pull_image_metadata(cloud_value) or [])]
    measurements = list(_pull_remote_measurements_for_images(
        client,
        [str(row.get('id') or '').strip() for row in images if str(row.get('id') or '').strip()],
    ))
    snapshot = _cloud_observation_snapshot(dict(remote or {}), images, measurements)
    parsed = _parse_cloud_observation_snapshot(snapshot)
    if parsed:
        snapshot = json.dumps(parsed, ensure_ascii=True, sort_keys=True, separators=(',', ':'))
    if settle is None:
        settle = not (interrupted_identity_step(obs, remote) or interrupted_phase_one(obs, remote))
    # (A row under review is linked as an automatic step: the review rule
    # keeps its review and writes no baseline under it; the gate's
    # identical-copy acknowledgement, a resolution, ends it.)
    result = _install_create_link(local_id, cloud_value, obs, snapshot, settle, settle_through,
                                  create_attempt, review, link_requires_read)
    if not result.committed:
        raise LinkInstallRefusedError(local_id, cloud_value, result.reason)
    if LEGACY_RECOVERY_MARKER_COLUMN in _observation_columns():
        conn = get_connection()
        try:
            conn.execute(
                f'UPDATE observations SET {LEGACY_RECOVERY_MARKER_COLUMN} = 0 WHERE id = ?',
                (local_id,),
            )
            conn.commit()
        finally:
            conn.close()
    remember_adopted_base(client, cloud_value, remote)


def _install_create_link(local_id, cloud_value, obs, snapshot, settle, settle_through, create_attempt, review,
                         link_requires_read):
    return install_link(
        local_id,
        cloud_value,
        link_generation=_safe_int(obs.get('sync_link_generation')),
        sync_key=local_sync_key(obs) or None,
        edit_seq=_safe_int(obs.get('sync_edit_seq')),
        baseline=snapshot,
        settle=settle,
        settle_through=settle_through,
        create_attempt=create_attempt,
        review=review,
        link_requires_read=link_requires_read,
    )


def _record_upload_block(reason: str | None) -> None:
    """Persist the upload block that keeps the banner up until uploads run."""
    value = str(reason or '')
    if str(get_app_settings().get(UPLOAD_BLOCK_SETTING) or '') != value:
        update_app_settings({UPLOAD_BLOCK_SETTING: value})


def _report_open_reviews(errors: list[str]) -> None:
    """Every linked row under review reaches the user's review list: the
    review rule holds such a row silently in every automatic path, so only
    the gate (its chooser, or the acknowledgement of identical copies) can
    end it, and the gate's candidates come from these errors."""
    reported = {
        int(match.group(1)) for error in errors
        for match in [re.search(r'needs review before applying remaining cloud changes to local observation (\d+)',
                                str(error))] if match
    }
    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT DISTINCT o.id, o.cloud_id FROM observation_sync_reviews r "
            "JOIN observations o ON o.id = r.observation_id "
            "WHERE o.cloud_id IS NOT NULL AND TRIM(o.cloud_id) != ''"
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    finally:
        conn.close()
    for local_id, cloud_id in rows:
        if int(local_id) not in reported:
            errors.append(_format_review_needed_error(int(local_id), str(cloud_id), ['review_open']))


def _format_review_needed_error(local_id: int, cloud_id: str, reasons: list[str] | None = None) -> str:
    reason_text = ', '.join(str(reason or '').strip() for reason in (reasons or []) if str(reason or '').strip())
    base = (
        f"cloud {str(cloud_id or '').strip() or '?'}: needs review before applying remaining "
        f"cloud changes to local observation {int(local_id)}"
    )
    return f'{base} ({reason_text})' if reason_text else base


def _route_child_adoption_conflict_to_review(
    errors: list[str],
    local_id: int,
    obs_cloud_id: str,
    exc: ChildAdoptionConflictError,
) -> None:
    """Report a keyed child copy whose content differs as a conflict review.

    Like an observation adoption conflict: the child row stays unlinked, the
    observation is marked for review, and the error is the review-needed
    form the conflict dialog path collects.
    """
    errors.append(_format_review_needed_error(
        int(local_id), str(obs_cloud_id or ''),
        ['push_blocked', f'cloud copy with the same sync key differs: {exc}'],
    ))
    # The children are reviewed (the review rule holds them; the
    # observation's own fields are not in question).
    _record_observation_review(int(local_id), {'images', 'measurements'})
    print(f"[cloud_sync] conflict push blocked: obs={int(local_id)} "
          f"categories=['child_sync_key_adoption'] action=review_required", flush=True)


def _linked_no_baseline_image_conflicts(
    local_id: int,
    remote_images: list[dict] | None,
    baseline_images: list[dict] | None,
) -> set[str]:
    """Cloud ids of linked images with no baseline row whose copies differ.

    Uses the push gate's comparison (``_no_baseline_image_differences``).
    """
    baseline_ids = {str((row or {}).get('id') or '').strip() for row in (baseline_images or [])}
    remote_by_id = {
        str((row or {}).get('id') or '').strip(): dict(row or {})
        for row in (remote_images or [])
        if str((row or {}).get('id') or '').strip()
    }
    conflicts: set[str] = set()
    for image_row in ImageDB.get_images_for_observation(int(local_id)):
        img = dict(image_row or {})
        linked_id = str(img.get('cloud_id') or '').strip()
        if not linked_id or linked_id in baseline_ids or linked_id not in remote_by_id:
            continue
        if _no_baseline_image_differences(
            _local_image_snapshot_payload(img), img, _remote_image_payload(remote_by_id[linked_id]),
        ):
            conflicts.add(linked_id)
    return conflicts


def _record_observation_review(local_id: int, units=(), reasons=None) -> None:
    """Open the review of an observation's units (B2: a state of its own).

    The push gate, the pull and the plan record what they found. Recording a
    review only adds pending state, so it needs no guard. An ordinary edit
    never clears it (audit D7): it ends with a resolution, or when a later
    classification finds the sides converged and its guarded commit says so.
    ``units`` empty means the whole row.
    """
    conn = get_connection()
    try:
        observation_sync_state.record_review(conn.cursor(), int(local_id), units, reasons=reasons)
        conn.commit()
    finally:
        conn.close()


def _keep_dependent_baseline_at_same_version(snapshot_remote: dict, stored_snapshot: str | None,
                                             remote: dict) -> dict:
    """The pull's snapshot keeps the stored assessment and geography when
    the cloud row is still at the stored version: the cloud did not change
    them, and a kept baseline (a shared-same dependent of a pending local
    taxon or point, ``hold_dependencies_of_local_dependents``) is never
    rewritten by a later pull of the same version."""
    stored_version = observation_sync_state.snapshot_row_version(stored_snapshot)
    remote_version = _safe_int(remote.get('row_version')) if remote.get('row_version') is not None else None
    if stored_version is None or remote_version is None or stored_version != remote_version:
        return snapshot_remote
    stored = _parse_cloud_observation_snapshot(stored_snapshot).get('observation') or {}
    kept = {name: stored.get(name) for name in (
        'red_list_category', 'red_list_categories_json', 'country_code', 'region_id',
    ) if name in stored}
    return {**dict(snapshot_remote), **kept} if kept else snapshot_remote


def _unread_review_open(local_id: int) -> bool:
    conn = get_connection()
    try:
        return conn.execute(
            "SELECT 1 FROM observation_sync_reviews WHERE observation_id = ? AND cloud_read = 0 LIMIT 1",
            (int(local_id),),
        ).fetchone() is not None
    finally:
        conn.close()


def _adoption_review_open(local_id: int) -> bool:
    """An adoption review no automatic path may touch: the row is unlinked
    beside its keyed copy under review, or a resolution linked it and its
    acknowledgement has not ended the review (only the user's resolution in
    the dialog ends it)."""
    conn = get_connection()
    try:
        cursor = conn.cursor()
        if observation_sync_state.adoption_review_open(cursor, int(local_id)):
            return True
        row = cursor.execute("SELECT cloud_id FROM observations WHERE id = ?", (int(local_id),)).fetchone()
        unlinked = row is not None and not str(row[0] or '').strip()
        return bool(unlinked and observation_sync_state.review_units(cursor, int(local_id)))
    finally:
        conn.close()


def _observation_under_review(local_id: int) -> bool:
    conn = get_connection()
    try:
        units = observation_sync_state.review_units(conn.cursor(), int(local_id))
        conn.commit()
        return bool(units)
    finally:
        conn.close()


def _review_units_for_conflict_fields(fields) -> set[str]:
    """The review units of conflicting classifier fields: their units, the
    guess on its own (it is no unit, D0 §1.4)."""
    names = [str(field or '').strip() for field in fields or ()]
    units = set(_units_for_sync_fields([name for name in names if name != 'species_guess']))
    if 'species_guess' in names:
        units.add('species_guess')
    return units


def _units_for_sync_fields(fields) -> frozenset[str]:
    """The intent units of classifier field names (B2)."""
    units = set()
    for field in fields or ():
        name = str(field or '').strip()
        if not name:
            continue
        if name == TAXON_IDENTITY_SYNC_FIELD:
            units.add('identity')
            continue
        unit = observation_sync_state.unit_for_column('sharing_scope' if name == 'visibility' else name)
        if unit is not None:
            units.add(unit)
    return frozenset(units)


def _review_units_of(local_id: int) -> set[str]:
    conn = get_connection()
    try:
        return set(observation_sync_state.review_units(conn.cursor(), int(local_id)))
    finally:
        conn.close()


def _live_intent_units(local_id: int) -> frozenset[str]:
    conn = get_connection()
    try:
        rows = conn.execute(
            'SELECT unit FROM observation_sync_intents WHERE observation_id = ?', (int(local_id),),
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    finally:
        conn.close()
    return frozenset(str(row[0]) for row in rows)


def _observation_columns() -> set[str]:
    conn = get_connection()
    try:
        return {str(row[1]) for row in conn.execute('PRAGMA table_info(observations)')}
    finally:
        conn.close()


def _cloud_media_signature() -> str:
    """Return clean cloud converter identity, excluding external publish state."""
    snapshot = {
        'converter_version': _CLEAN_CLOUD_IMAGE_CONVERTER_VERSION,
        'format': 'webp',
        'upload_mode': 'full',
    }
    return json.dumps(snapshot, ensure_ascii=True, sort_keys=True, separators=(',', ':'))


# RETIRED (2026-08-19 mass microscope upload): the observation-level
# initialization sentinel. Once set, images imported later never received a
# default and — being absent from the excluded set — looked explicitly
# checked. No code reads or writes this key anymore; existing rows in user
# databases are inert. Storage intent initialization is now recorded per
# image in the ledger key below.
_CLOUD_IMAGE_STORAGE_LEGACY_SENTINEL_PREFIX = "sporely_cloud_image_storage_initialized_"


def _cloud_child_safety_pull_due(now: datetime | None = None) -> tuple[bool, str | None]:
    """Return whether the periodic child-reconciliation backstop is due.

    The 24h TTL safety pull is defense-in-depth: it catches anything that falls
    outside the updated_at cursor's coverage — e.g. hard-deleted rows that leave
    no updated_at trace, measurement edge-cases where image_id mapping may differ,
    or any future schema event the cursor does not track.  It is NOT the primary
    detection mechanism; the cursor probe handles the common case cheaply.
    """
    raw_last = get_app_settings().get(_CLOUD_LAST_CHILD_SAFETY_PULL_AT_SETTING)
    last_text = str(raw_last or '').strip() or None
    if last_text is None:
        return True, None

    last_at = _parse_sync_timestamp(last_text)
    if last_at is None:
        return True, last_text

    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    stale_before = current.astimezone(timezone.utc) - timedelta(
        hours=_CLOUD_CHILD_SAFETY_PULL_INTERVAL_HOURS
    )
    return last_at <= stale_before, last_text


def _load_child_change_cursor() -> dict | None:
    """Return stored child-change cursor or None if missing/old-format (bootstrap needed).

    Returns None for:
    - missing key
    - parse failures
    - cursors without a matching 'v' version marker (format/semantic change —
      treat conservatively to avoid missing metadata updates that the old
      created_at/deleted_at cursor never tracked).
    """
    raw = get_app_settings().get(_CLOUD_CHILD_CHANGE_CURSOR_SETTING)
    if not raw:
        return None
    try:
        data = json.loads(str(raw)) if isinstance(raw, str) else raw
        if (
            isinstance(data, dict)
            and data.get('v') == _CHILD_CHANGE_CURSOR_VERSION
            and isinstance(data.get('images'), dict)
            and isinstance(data.get('measurements'), dict)
            and 'ts' in data['images']
            and 'id' in data['images']
            and 'ts' in data['measurements']
            and 'id' in data['measurements']
        ):
            return data
    except Exception:
        pass
    return None


def _store_child_change_cursor(cursor: dict) -> None:
    """Persist child-change cursor to app_settings (always written with version marker)."""
    payload = dict(cursor)
    payload['v'] = _CHILD_CHANGE_CURSOR_VERSION
    update_app_settings({_CLOUD_CHILD_CHANGE_CURSOR_SETTING: json.dumps(payload)})


def _child_change_cursor_id_key(rid) -> tuple:
    """Ordering key for child-change cursor row ids.

    Cloud row ids are numeric (bigint), but the cursor stores them as strings.
    Plain string comparison misorders across digit-length boundaries
    ('10000' < '9999'), which would silently drop genuinely new rows from the
    strict tuple filter and pick the wrong maximum when advancing the cursor.
    Empty (no position yet) sorts before every id; non-numeric ids (defensive)
    sort after all numeric ids, lexicographically — matching nothing the server
    currently produces but keeping the ordering total.
    """
    s = str(rid or '').strip()
    if not s:
        return (-1, 0, '')
    if s.isdigit():
        return (0, len(s), s)
    return (1, 0, s)


_PUSH_SUMMARY_REMOTE_LIST_REUSE_SAFE_POSITIVE_KEYS = frozenset({
    'calibrations_skipped_noop',
    'calibration_remote_lookups',
})


def _push_phase_requires_remote_observation_refresh(
    calibration_push_result: dict | None,
    push_result: dict | None,
) -> bool:
    """Return False only when push results prove no cloud mutation occurred."""
    calibration_data = dict(calibration_push_result or {})
    push_data = dict(push_result or {})
    if calibration_data.get('errors') or push_data.get('errors'):
        return True

    required_zero_values = (
        calibration_data.get('pushed'),
        push_data.get('pushed'),
        push_data.get('total'),
    )
    try:
        if any(int(value) != 0 for value in required_zero_values):
            return True
    except (TypeError, ValueError):
        return True

    for key in ('spore_measurement_reconcile', 'spore_summary_reconcile'):
        reconciliation = push_data.get(key)
        if not isinstance(reconciliation, dict):
            return True
        try:
            if int(reconciliation.get('attempted')) != 0:
                return True
        except (TypeError, ValueError):
            return True

    summary = push_data.get('sync_summary')
    if not isinstance(summary, dict):
        return True
    for key, value in summary.items():
        if key in _PUSH_SUMMARY_REMOTE_LIST_REUSE_SAFE_POSITIVE_KEYS:
            continue
        if _sync_summary_value(summary, key) > 0:
            return True
    return False


@within_sync_binding
def sync_all(
    client: SporelyCloudClient,
    progress_cb: ProgressCallback | None = None,
    sync_images: bool = True,
    materialize_remote_images: bool = True,
    prepare_images_cb: PreparedImagesCallback | None = None,
    full_pull: bool = True,
    child_safety_pull: bool = False,
    pull_only: bool = False,
) -> dict:
    """Run a full bidirectional sync: push local changes then pull remote ones.

    ``full_pull=False`` enables the "no-op fast path" appropriate for background
    / Refresh sync: the pull step only touches observations whose remote
    ``updated_at`` is newer than the local ``synced_at``, skipping the bulk
    image-metadata + measurement prefetches that dominate no-op sync time.
    Spore-summary reconciliation across all synced observations is also
    skipped — per-observation summaries still sync inside push for locally
    dirty rows. ``child_safety_pull=True`` periodically upgrades only the pull
    phase to a metadata-only deep reconciliation so child changes cannot stay
    hidden indefinitely when a parent timestamp was not bumped.
    """
    profiler = CloudSyncProfiler() if _cloud_sync_profile_enabled() else None
    profile_token = None
    if profiler is not None:
        profile_token = _CLOUD_SYNC_PROFILE_CONTEXT.set(profiler)
    sync_summary = _new_sync_summary()
    summary_token = _CLOUD_SYNC_SUMMARY_CONTEXT.set(sync_summary)
    progress_trace = {'start': _cloud_sync_perf_counter(), 'last_t': None, 'last_msg': None}
    progress_trace_token = _CLOUD_SYNC_PROGRESS_TRACE_CONTEXT.set(progress_trace)

    sync_error: Exception | None = None
    result: dict | None = None
    try:
        # Safety check: ensure this DB belongs to the current user
        with _cloud_sync_phase_scope(profiler, 'ensure_database_linked_to_cloud_user'):
            ensure_database_linked_to_cloud_user(client)
        try:
            repair_legacy_location_precision()
        except Exception:
            logger.exception('Location precision repair failed')

        if pull_only:
            # Download from Cloud: strict cloud → desktop. Skip both push
            # phases entirely and wrap the client so any accidental write
            # fails closed. This branch shares the pull implementation with
            # normal sync — no parallel engine.
            pull_only_client = (
                client
                if isinstance(client, PullOnlyCloudClient)
                else PullOnlyCloudClient(client)
            )
            progress_state: dict = {'done': 0, 'total': 0}
            _set_progress_phase(progress_state, 'auth')
            _emit_progress(progress_cb, "Connecting to Sporely Cloud...", progress_state)
            _emit_progress(progress_cb, "Loading cloud observations…", progress_state)
            remote_obs = pull_only_client.list_remote_observations()
            with _cloud_sync_phase_scope(profiler, 'pull_all'):
                pull_result = pull_all(
                    pull_only_client,
                    progress_cb=progress_cb,
                    progress_state=progress_state,
                    remote_obs=remote_obs,
                    sync_calibrations=True,
                    materialize_remote_images=materialize_remote_images,
                    sync_images=sync_images,
                    full_pull=True,
                    pull_only=True,
                )
            # Import lazily: the typed adapter depends on cloud-sync's public
            # error classes, so a module-level import would create a cycle.
            from utils.reference_cloud_sync import (
                merge_reference_sync_result,
                sync_reference_library,
            )

            with _cloud_sync_phase_scope(profiler, 'reference_sync'):
                reference_result = sync_reference_library(
                    pull_only_client, pull_only=True
                )
            _set_progress_phase(progress_state, 'finalize', phase_total=1)
            _advance_progress(progress_state, 1)
            _emit_progress(progress_cb, "Finalizing cloud sync…", progress_state)
            summary_snapshot = dict(sync_summary)
            result = {
                'pushed': 0,
                'pulled': pull_result.get('pulled', 0),
                'calibrations_pushed': 0,
                'calibrations_pulled': pull_result.get('calibrations_pulled', 0),
                'errors': list(pull_result.get('errors') or []),
                'deleted_remote': pull_result.get('deleted_remote', []),
                'sync_summary': summary_snapshot,
                'pull_only': True,
                'images_downloaded': int(summary_snapshot.get('remote_media_materializations', 0) or 0),
                'observations_updated': pull_result.get('pulled', 0),
                # Writes that actually reached the network. Under pull-only
                # this is always 0 — the wrapper fails closed on every writer
                # and source-level gates prevent even the wrapper from being
                # reached in the normal flow.
                'cloud_writes_completed': 0,
                # Writes the wrapper blocked (defence in depth). Should also
                # be empty once source-level suppression is in place; any
                # entry here indicates a new pull-side write path that needs
                # to be gated at its source.
                'blocked_write_attempts': list(pull_only_client.write_attempts),
            }
            merge_reference_sync_result(result, reference_result)
            return result

        # Progress state feeds a weighted global bar: each phase maps onto a
        # fixed percentage range so the bar never sits at 99% while real work
        # is still running. Sub-functions update the per-phase (done, total)
        # counters; _emit_progress projects that onto the 0–100 range.
        progress_state: dict = {'done': 0, 'total': 0}
        _set_progress_phase(progress_state, 'auth')
        _emit_progress(progress_cb, "Connecting to Sporely Cloud...", progress_state)

        # Pre-fetch remote metadata once to reuse in both phases
        _emit_progress(progress_cb, "Loading cloud observations…", progress_state)
        with _cloud_sync_phase_scope(profiler, 'list_remote_observations'):
            remote_obs = client.list_remote_observations()
        _emit_progress(progress_cb, "Loading cloud calibrations…", progress_state)
        with _cloud_sync_phase_scope(profiler, 'list_remote_calibrations'):
            remote_calibrations = client.list_remote_calibrations()

        # Upload phase gate: a server without the sync_key schema blocks
        # uploads ("cloud not ready"); an upload refusal (write stop or
        # identity guard) stops them for the rest of the run. Pull runs
        # either way, and rows stay dirty for the next sync.
        upload_block: str | None = None
        if hasattr(client, '_upload_refusal'):
            # A refusal stops one run's upload phase; each run asks again, so
            # a long-lived client uploads once the block is lifted.
            client._upload_refusal = None
        readiness_probe = getattr(client, 'sync_identity_ready', None)
        if callable(readiness_probe) and not readiness_probe():
            upload_block = UPLOAD_BLOCK_CLOUD_NOT_READY
            print(
                '[cloud_sync] uploads blocked: cloud not ready (no sync_key column); '
                'pull continues',
                flush=True,
            )

        _set_progress_phase(progress_state, 'calibration_push')
        calibration_push_result: dict = {'pushed': 0, 'total': 0, 'errors': []}
        if upload_block is None:
            try:
                with _cloud_sync_phase_scope(profiler, 'push_calibrations'):
                    calibration_push_result = push_calibrations(
                        client,
                        progress_cb=progress_cb,
                        progress_state=progress_state,
                        remote_calibrations=remote_calibrations,
                    )
            except CloudUploadRefusedError:
                upload_block = UPLOAD_BLOCK_UPGRADE_REQUIRED
            if upload_block is None and getattr(client, 'upload_refusal', None) is not None:
                upload_block = UPLOAD_BLOCK_UPGRADE_REQUIRED

        safety_pull_due = False
        safety_pull_last = None
        if child_safety_pull and not full_pull:
            safety_pull_due, safety_pull_last = _cloud_child_safety_pull_due()
        verify_stamped_measurements, measurement_verify_reason = (
            _cloud_measurement_remote_verification_due(
                full_pull=full_pull,
                child_safety_pull=child_safety_pull,
                safety_pull_due=safety_pull_due,
            )
        )
        print(
            f'[cloud_sync] spore measurement remote verification: '
            f'{"enabled" if verify_stamped_measurements else "skipped"} '
            f'reason={measurement_verify_reason}',
            flush=True,
        )

        # Phase 1: Push local edits to the cloud
        push_result: dict = {'pushed': 0, 'total': 0, 'errors': []}
        if upload_block is None:
            try:
                with _cloud_sync_phase_scope(profiler, 'push_all'):
                    push_result = push_all(
                        client,
                        progress_cb=progress_cb,
                        sync_images=sync_images,
                        prepare_images_cb=prepare_images_cb,
                        progress_state=progress_state,
                        remote_obs=remote_obs,
                        sync_calibrations=False,
                        full_pull=full_pull,
                        verify_stamped_measurements=verify_stamped_measurements,
                    )
            except CloudUploadRefusedError:
                upload_block = UPLOAD_BLOCK_UPGRADE_REQUIRED
            if upload_block is None and getattr(client, 'upload_refusal', None) is not None:
                upload_block = UPLOAD_BLOCK_UPGRADE_REQUIRED
        _record_upload_block(upload_block)

        # Refresh after any push-side cloud mutation so pull comparisons see
        # the resulting parent timestamps. A fully-described zero-candidate,
        # zero-reconciliation push can safely reuse the initial list.
        _set_progress_phase(progress_state, 'refresh_remote')
        if _push_phase_requires_remote_observation_refresh(
            calibration_push_result,
            push_result,
        ):
            _emit_progress(progress_cb, "Loading cloud observations…", progress_state)
            refresh_start = _cloud_sync_perf_counter()
            with _cloud_sync_phase_scope(profiler, 'refresh_remote_observations_after_push'):
                remote_obs = client.list_remote_observations()
            refresh_elapsed = _cloud_sync_perf_counter() - refresh_start
            print(
                f"[cloud_sync] observation preflight: remote observations refreshed "
                f"count={len(remote_obs or [])} duration={refresh_elapsed * 1000:.0f}ms",
                flush=True,
            )
        else:
            _emit_progress(
                progress_cb,
                "Cloud observations unchanged; reusing loaded list…",
                progress_state,
            )
            print(
                f"[cloud_sync] observation preflight: remote observations reused "
                f"count={len(remote_obs or [])} reason=push_phase_proven_no_cloud_mutation",
                flush=True,
            )

        if child_safety_pull and not full_pull:
            if safety_pull_due:
                print(
                    f"[cloud_sync] child-change safety pull: "
                    f"reason=stale_child_watermark last={safety_pull_last or 'missing'} "
                    f"interval_hours={_CLOUD_CHILD_SAFETY_PULL_INTERVAL_HOURS}",
                    flush=True,
                )
            else:
                print(
                    f"[cloud_sync] child-change safety pull skipped: "
                    f"fresh watermark last={safety_pull_last}",
                    flush=True,
                )

        forced_pull_cloud_ids: frozenset[str] = frozenset()
        child_probe_ok = False
        child_probe_rows: dict[str, list] = {'images': [], 'measurements': []}
        # Pre-scan seed captured before the authoritative bootstrap scan so that
        # nothing written between scan start and cursor seed is skipped on the
        # next probe. None means bootstrap did not run or pre-capture failed.
        _pre_scan_img_seed: dict | None = None
        _pre_scan_meas_seed: dict | None = None
        _bootstrap_needed = False

        if child_safety_pull and not full_pull:
            cursor = _load_child_change_cursor()
            if cursor is None:
                # No valid cursor (missing or old format): force the authoritative
                # child safety scan immediately, regardless of the 24h TTL.
                # Capture remote max(updated_at, id) BEFORE the scan so that rows
                # written between scan start and cursor seed are not skipped.
                _bootstrap_needed = True
                print('[cloud_sync] child-change cursor missing/old: forcing authoritative bootstrap scan', flush=True)
                try:
                    img_seed_rows = client._get(
                        f'observation_images?user_id=eq.{client.user_id}'
                        f'&select=id,updated_at'
                        f'&order=updated_at.desc,id.desc&limit=1'
                    )
                    meas_seed_rows = client._get(
                        f'spore_measurements?user_id=eq.{client.user_id}'
                        f'&select=id,measured_at'
                        f'&order=measured_at.desc&limit=1'
                    )
                    _pre_scan_img_seed = img_seed_rows[0] if img_seed_rows else {}
                    _pre_scan_meas_seed = meas_seed_rows[0] if meas_seed_rows else {}
                except Exception as e:
                    print(f'[cloud_sync] child-change pre-scan seed capture failed (non-fatal): {e}', flush=True)
            else:
                try:
                    img_rows = client.list_image_changes_since(cursor['images']['ts'], cursor['images']['id'])
                    meas_rows = client.list_measurement_changes_since(cursor['measurements']['ts'], cursor['measurements']['id'])
                    child_probe_ok = True
                    child_probe_rows['images'] = img_rows
                    child_probe_rows['measurements'] = meas_rows
                    _forced: set[str] = set()
                    for r in img_rows:
                        _forced.add(str(r['observation_id']))
                    for r in meas_rows:
                        if r.get('observation_id') is not None:
                            _forced.add(str(r['observation_id']))
                    forced_pull_cloud_ids = frozenset(_forced)
                    changed = 'yes' if forced_pull_cloud_ids else 'no'
                    print(
                        f"[cloud_sync] child-change watermark check: "
                        f"local_images=({cursor['images']['ts']}, {cursor['images']['id'] or '<none>'}) "
                        f"local_measurements=({cursor['measurements']['ts']}, {cursor['measurements']['id'] or '<none>'}) "
                        f"remote_rows={len(img_rows)+len(meas_rows)} changed={changed}",
                        flush=True,
                    )
                    if forced_pull_cloud_ids:
                        print(
                            f'[cloud_sync] child-change pull candidates: '
                            f'rows={len(img_rows)+len(meas_rows)} '
                            f'observations={len(forced_pull_cloud_ids)}',
                            flush=True,
                        )
                except Exception as e:
                    print(f'[cloud_sync] child-change probe failed (non-fatal): {e}', flush=True)

        # Phase 2: Pull cloud edits to the desktop. A due safety pass changes
        # only candidate breadth; media upload and materialization remain
        # controlled by their existing independent flags.
        with _cloud_sync_phase_scope(profiler, 'pull_all'):
            pull_result = pull_all(
                client,
                progress_cb=progress_cb,
                progress_state=progress_state,
                remote_obs=remote_obs,
                sync_calibrations=False,
                materialize_remote_images=materialize_remote_images,
                sync_images=sync_images,
                full_pull=full_pull or safety_pull_due or _bootstrap_needed,
                forced_pull_cloud_ids=forced_pull_cloud_ids,
            )
        # Row-level review issues are a completed reconciliation outcome, not a
        # failed safety pass. Exceptions from auth, transport, or bulk child
        # fetches escape pull_all and therefore never reach this write.
        completed_settings: dict[str, object] = {}
        completed_at = datetime.now(timezone.utc).isoformat()
        if safety_pull_due:
            completed_settings[_CLOUD_LAST_CHILD_SAFETY_PULL_AT_SETTING] = completed_at
        measurement_verification_completed = bool(
            verify_stamped_measurements
            and push_result.get('spore_measurement_reconcile') is not None
        )
        if measurement_verification_completed:
            completed_settings.update({
                _CLOUD_MEASUREMENT_RECONCILE_VERSION_SETTING: _CLOUD_MEASUREMENT_RECONCILE_VERSION,
                _CLOUD_MEASUREMENT_RECONCILE_AT_SETTING: completed_at,
            })
        if completed_settings:
            update_app_settings(completed_settings)

        # Advance child-change cursor after successful pull
        if child_safety_pull and not full_pull and child_probe_ok:
            # Advance images cursor (uses updated_at as authoritative timestamp).
            # Ids compare numerically via _child_change_cursor_id_key so the
            # committed position is the true MAX(updated_at, id) over every
            # inspected row, matching the strict filter's ordering exactly.
            new_img_ts = ''
            new_img_id = ''
            for r in child_probe_rows['images']:
                ts = str(r.get('updated_at') or '')
                rid = str(r.get('id', ''))
                if (ts, _child_change_cursor_id_key(rid)) > (
                    new_img_ts, _child_change_cursor_id_key(new_img_id)
                ):
                    new_img_ts, new_img_id = ts, rid
            # Advance measurements cursor
            new_meas_ts = ''
            new_meas_id = ''
            for r in child_probe_rows['measurements']:
                ts = str(r.get('measured_at') or '')
                rid = str(r.get('id', ''))
                if (ts, _child_change_cursor_id_key(rid)) > (
                    new_meas_ts, _child_change_cursor_id_key(new_meas_id)
                ):
                    new_meas_ts, new_meas_id = ts, rid
            existing_cursor = _load_child_change_cursor()
            if existing_cursor is not None:
                if not new_img_ts:
                    new_img_ts = existing_cursor['images']['ts']
                    new_img_id = existing_cursor['images']['id']
                if not new_meas_ts:
                    new_meas_ts = existing_cursor['measurements']['ts']
                    new_meas_id = existing_cursor['measurements']['id']
            # Only persist when position strictly advanced (avoids a no-op write
            # when the probe returned no rows and existing cursor is unchanged).
            if new_img_ts or new_meas_ts:
                old_img_ts = (existing_cursor or {}).get('images', {}).get('ts', '')
                old_img_id = (existing_cursor or {}).get('images', {}).get('id', '')
                old_meas_ts = (existing_cursor or {}).get('measurements', {}).get('ts', '')
                old_meas_id = (existing_cursor or {}).get('measurements', {}).get('id', '')
                position_changed = (
                    (new_img_ts, new_img_id) != (old_img_ts, old_img_id)
                    or (new_meas_ts, new_meas_id) != (old_meas_ts, old_meas_id)
                )
                if position_changed:
                    _store_child_change_cursor({
                        'images': {'ts': new_img_ts, 'id': new_img_id},
                        'measurements': {'ts': new_meas_ts, 'id': new_meas_id},
                    })

        # Bootstrap seeding: when _bootstrap_needed the full-scan ran above;
        # seed the cursor with the pre-scan max so that rows written between
        # scan start and seed are not skipped on the next probe.
        # If pull_all raised we never reach this block, so a failed scan does not
        # seed — the next explicit sync retries bootstrap (repeated full-scan cost
        # while persistently failing is correct behaviour). If only the pre-scan
        # max capture failed, seeding at EPOCH is the safe fallback: the next
        # probe re-reads everything rather than skipping anything.
        if child_safety_pull and not full_pull and _bootstrap_needed and _load_child_change_cursor() is None:
            try:
                _EPOCH = '1970-01-01T00:00:00+00:00'
                # Use the pre-scan snapshot captured before pull_all ran.
                if _pre_scan_img_seed is not None:
                    r = _pre_scan_img_seed
                    img_ts = str(r.get('updated_at') or '') or _EPOCH
                    img_id = str(r.get('id', ''))
                else:
                    img_ts, img_id = _EPOCH, ''
                if _pre_scan_meas_seed is not None:
                    r = _pre_scan_meas_seed
                    meas_ts = str(r.get('measured_at') or '') or _EPOCH
                    meas_id = str(r.get('id', ''))
                else:
                    meas_ts, meas_id = _EPOCH, ''
                _store_child_change_cursor({
                    'images': {'ts': img_ts, 'id': img_id},
                    'measurements': {'ts': meas_ts, 'id': meas_id},
                })
                print('[cloud_sync] child-change cursor bootstrapped after authoritative scan', flush=True)
            except Exception as e:
                print(
                    f'[cloud_sync] child-change cursor bootstrap seed failed — will retry on next explicit sync: {e}',
                    flush=True,
                )

        _set_progress_phase(progress_state, 'calibration_pull')
        with _cloud_sync_phase_scope(profiler, 'pull_calibrations'):
            calibration_pull_result = pull_calibrations(
                client,
                progress_cb=progress_cb,
                progress_state=progress_state,
                remote_calibrations=remote_calibrations,
            )

        # The observation pull has established any cloud identities required
        # by reference-use reconciliation. Keep this as a sibling executor and
        # import lazily to avoid a cloud-sync/adapter import cycle.
        from utils.reference_cloud_sync import (
            merge_reference_sync_result,
            sync_reference_library,
        )

        with _cloud_sync_phase_scope(profiler, 'reference_sync'):
            reference_result = sync_reference_library(
                client, pull_only=upload_block is not None
            )

        # Leave the UI on a neutral phase rather than the last per-calibration
        # message while the worker finishes and the table refreshes. The
        # finalize phase is the only slot that may reach 100%.
        _set_progress_phase(progress_state, 'finalize', phase_total=1)
        _advance_progress(progress_state, 1)
        _emit_progress(progress_cb, "Finalizing cloud sync…", progress_state)
        print(
            f"[cloud_sync] sync progress complete "
            f"duration={(_cloud_sync_perf_counter() - progress_trace['start']) * 1000:.0f}ms",
            flush=True,
        )

        # Combine results for the UI summary
        result = {
            'pushed': push_result.get('pushed', 0),
            'pulled': pull_result.get('pulled', 0),
            'calibrations_pushed': calibration_push_result.get('pushed', 0),
            'calibrations_pulled': calibration_pull_result.get('pulled', 0),
            'errors': (
                calibration_push_result.get('errors', [])
                + push_result.get('errors', [])
                + pull_result.get('errors', [])
                + calibration_pull_result.get('errors', [])
            ),
            'deleted_remote': pull_result.get('deleted_remote', []),
        }
        original_sync = push_result.get('original_sync')
        if original_sync is not None:
            result['original_sync'] = original_sync
        if upload_block is not None:
            result['upload_blocked'] = upload_block
            result['upload_blocked_message'] = upload_block_message(upload_block)
        result['sync_summary'] = dict(sync_summary)
        merge_reference_sync_result(result, reference_result)
        return result
    except Exception as exc:
        sync_error = exc
        raise
    finally:
        if profiler is not None:
            try:
                profiler.finish(result=result, error=sync_error)
            except Exception:
                pass
            if profile_token is not None:
                try:
                    _CLOUD_SYNC_PROFILE_CONTEXT.reset(profile_token)
                except Exception:
                    pass
        try:
            _CLOUD_SYNC_SUMMARY_CONTEXT.reset(summary_token)
        except Exception:
            pass
        try:
            _CLOUD_SYNC_PROGRESS_TRACE_CONTEXT.reset(progress_trace_token)
        except Exception:
            pass


def _detect_deleted_remote_observations(remote_obs: list[dict] | None) -> list[dict]:
    remote_ids = {
        str(row.get('id') or '').strip()
        for row in (remote_obs or [])
        if str(row.get('id') or '').strip()
    }
    conn = get_connection()
    conn.row_factory = __import__('sqlite3').Row
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            SELECT *
            FROM observations
            WHERE cloud_id IS NOT NULL
              AND TRIM(COALESCE(cloud_id, '')) != ''
            ORDER BY date DESC, id DESC
            """
        )
        rows = [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()

    deleted: list[dict] = []
    for local_obs in rows:
        cloud_id = str(local_obs.get('cloud_id') or '').strip()
        if not cloud_id or cloud_id in remote_ids:
            continue
        deleted.append(
            {
                'local_id': int(local_obs.get('id') or 0),
                'cloud_id': cloud_id,
                'title': _observation_display_name(local_obs),
                'date': local_obs.get('date'),
                'location': local_obs.get('location'),
                'sync_status': str(local_obs.get('sync_status') or '').strip().lower(),
                'observation': dict(local_obs),
            }
        )
    return deleted


def unlink_local_observation_from_cloud(local_id: int) -> dict:
    local_obs = ObservationDB.get_observation(int(local_id))
    if not local_obs:
        raise CloudSyncError(f'Local observation {local_id} not found')

    cloud_id = str(local_obs.get('cloud_id') or '').strip()
    image_rows = list(ImageDB.get_images_for_observation(int(local_id)) or [])

    # One transaction (B2): a new link generation, and no link, intents,
    # reviews or baseline of the old binding, for the row and its children.
    # A sync still running for the old link can no longer install or settle
    # anything on it.
    conn = get_connection()
    try:
        cursor = conn.cursor()
        observation_sync_state.forget_cloud_binding(cursor, int(local_id), status=None)
        cursor.execute(
            """
            UPDATE images
            SET cloud_id = NULL,
                synced_at = NULL
            WHERE observation_id = ?
            """,
            (int(local_id),),
        )
        cursor.execute(
            """
            UPDATE spore_measurements
            SET cloud_id = NULL
            WHERE image_id IN (SELECT id FROM images WHERE observation_id = ?)
            """,
            (int(local_id),),
        )
        conn.commit()
    finally:
        conn.close()

    _clear_local_cloud_media_signature(int(local_id))
    for image_row in image_rows:
        image_id = _safe_int(image_row.get('id'))
        cloud_image_id = str(image_row.get('cloud_id') or '').strip()
        if image_id > 0:
            _clear_cloud_image_file_signature(int(local_id), image_id)
        if cloud_image_id:
            _clear_cloud_image_file_signature(int(local_id), cloud_image_id)
    return {'local_id': int(local_id), 'cloud_id': cloud_id}


def _clear_explicit_image_restore_source(image_id: int | str) -> None:
    image_id = _safe_int(image_id)
    if image_id > 0:
        SettingsDB.set_setting(_explicit_image_restore_source_key(image_id), "")


def _local_media_signatures_match_ignoring_tombstoned_images(
    stored_signature: str | None,
    current_signature: str | None,
) -> bool:
    stored_text = str(stored_signature or '').strip()
    current_text = str(current_signature or '').strip()
    if not stored_text or not current_text:
        return stored_text == current_text
    if stored_text == current_text:
        return True

    tombstoned_local_ids = _local_tombstoned_local_image_ids()
    if not tombstoned_local_ids:
        return False

    stored_payload = _parsed_local_media_signature(stored_text)
    current_payload = _parsed_local_media_signature(current_text)
    if not stored_payload or not current_payload:
        return False

    def _filtered_payload(payload: dict) -> dict:
        filtered = dict(payload or {})
        images: list[dict] = []
        for row in list(filtered.get('images') or []):
            if not isinstance(row, dict):
                continue
            if _safe_int(row.get('id')) in tombstoned_local_ids:
                continue
            images.append(dict(row))
        filtered['images'] = images
        return filtered

    return _normalized_local_media_signature_payload(
        _filtered_payload(stored_payload),
        include_measurements=False,
    ) == _normalized_local_media_signature_payload(
        _filtered_payload(current_payload),
        include_measurements=False,
    )


def _local_media_prep_diagnostics(
    observation_id: int | str,
    stored_signature: str | None,
    current_signature: str | None,
) -> dict:
    stored_text = str(stored_signature or '').strip()
    current_text = str(current_signature or '').strip()
    stored_payload = _parsed_local_media_signature(stored_text)
    current_payload = _parsed_local_media_signature(current_text)
    image_render_signature_matched = bool(
        stored_text
        and current_text
        and _local_media_signatures_match(
            stored_text,
            current_text,
            include_measurements=False,
        )
    )
    tombstone_aware_signature_matched = bool(
        stored_text
        and current_text
        and _local_media_signatures_match_ignoring_tombstoned_images(
            stored_text,
            current_text,
        )
    )
    measurement_only_matched = bool(
        stored_text
        and current_text
        and image_render_signature_matched
        and not _local_media_signatures_match(stored_text, current_text)
    )

    local_image_rows: list[dict] = []
    obs_id = _safe_int(observation_id)
    if obs_id > 0:
        try:
            local_image_rows = [dict(row or {}) for row in ImageDB.get_images_for_observation(obs_id) or []]
        except Exception:
            local_image_rows = []
    has_local_image_cloud_id_null = any(not str(row.get('cloud_id') or '').strip() for row in local_image_rows)

    changed_keys: list[str] = []
    any_image_file_signature_changed = False
    any_render_affecting_field_changed = False
    only_metadata_fields_changed = False

    def _normalized_path_signature(path_value: object) -> dict:
        if not isinstance(path_value, dict):
            return {'path': '', 'exists': False}
        normalized = dict(path_value)
        normalized.pop('mtime_ns', None)
        return normalized

    if stored_payload and current_payload:
        stored_images = [dict(row or {}) for row in (stored_payload.get('images') or [])]
        current_images = [dict(row or {}) for row in (current_payload.get('images') or [])]
        image_changes = _analyze_image_changes(current_images, stored_images)
        changed_keys.extend(f'+{key}' for key in (image_changes.get('added_keys') or []))
        changed_keys.extend(f'-{key}' for key in (image_changes.get('removed_keys') or []))

        current_map = {_image_compare_key(row): row for row in current_images}
        stored_map = {_image_compare_key(row): row for row in stored_images}
        shared_keys = [key for key in current_map if key in stored_map]
        metadata_changed_field_count = 0

        for key in shared_keys:
            current_row = current_map[key]
            stored_row = stored_map[key]

            for path_key in ('filepath', 'original_filepath'):
                if _normalized_path_signature(current_row.get(path_key)) != _normalized_path_signature(stored_row.get(path_key)):
                    any_image_file_signature_changed = True
                    changed_keys.append(f'{key}:{path_key}')

            current_meta = _image_metadata_payload(current_row)
            stored_meta = _image_metadata_payload(stored_row)
            for field, current_value in current_meta.items():
                if current_value == stored_meta.get(field):
                    continue
                metadata_changed_field_count += 1
                changed_keys.append(f'{key}:{field}')
                if field in _LOCAL_MEDIA_PREP_RENDER_AFFECTING_IMAGE_FIELDS:
                    any_render_affecting_field_changed = True

        for field in _LOCAL_MEDIA_PREP_RENDER_AFFECTING_TOP_LEVEL_FIELDS:
            if current_payload.get(field) != stored_payload.get(field):
                any_render_affecting_field_changed = True
                changed_keys.append(field)

        if image_changes.get('added_keys') or image_changes.get('removed_keys'):
            any_image_file_signature_changed = True

        only_metadata_fields_changed = bool(
            metadata_changed_field_count
            and not any_image_file_signature_changed
            and not any_render_affecting_field_changed
            and not image_changes.get('added_keys')
            and not image_changes.get('removed_keys')
        )

    changed_keys = list(dict.fromkeys(str(key).strip() for key in changed_keys if str(key).strip()))

    return {
        'image_render_signature_matched': image_render_signature_matched,
        'tombstone_aware_signature_matched': tombstone_aware_signature_matched,
        'measurement_only_matched': measurement_only_matched,
        'has_local_image_cloud_id_null': has_local_image_cloud_id_null,
        'any_image_file_signature_changed': any_image_file_signature_changed,
        'any_render_affecting_field_changed': any_render_affecting_field_changed,
        'only_metadata_fields_changed': only_metadata_fields_changed,
        'changed_keys': changed_keys,
    }


def _format_local_media_prep_diagnostic_keys(keys: list[str], *, limit: int = 8) -> str:
    normalized_keys = [str(key).strip() for key in (keys or []) if str(key or '').strip()]
    if not normalized_keys:
        return '[]'
    display_keys = normalized_keys[: max(1, int(limit))]
    suffix = ''
    if len(normalized_keys) > len(display_keys):
        suffix = f', … (+{len(normalized_keys) - len(display_keys)} more)'
    return f"[{', '.join(display_keys)}{suffix}]"


_OBSERVATION_SELECT_COLUMNS = _join_select_columns(
    'id',
    # D3: the server's content version (sporely-web D1). Required: a server
    # without it fails the read, so a D3 desktop never syncs against a
    # pre-D1 database (it must not be released before D4).
    'row_version',
    'selected_sporely_taxon_id',
    'captured_at',
    'created_at',
    'updated_at',
    *SNAPSHOT_OBSERVATION_FIELDS,
)

_OBSERVATION_IMAGE_SELECT_COLUMNS = _join_select_columns(
    'id',
    'observation_id',
    'created_at',
    'deleted_at',
    *_SNAPSHOT_IMG_FIELDS,
    *_SNAPSHOT_IMG_PASSIVE_FIELDS,
)

_OBSERVATION_IDENTIFICATION_SELECT_COLUMNS = _join_select_columns(
    'id',
    'service',
    'created_at',
    'results',
    'top_scientific_name',
    'top_vernacular_name',
    'top_taxon_id',
    'top_species_url',
    'top_probability',
)


def _mark_cloud_observations_dirty_for_media_changes() -> None:
    current_signature = _cloud_media_signature()
    previous_signature = str(SettingsDB.get_setting(_SETTING_CLOUD_MEDIA_SIGNATURE, '') or '').strip()
    if previous_signature == current_signature:
        return
    # Background cloud sync currently uploads source images/metadata, not the
    # optional rendered overlays/gallery/plate outputs tied to these settings.
    # Persist the new signature so future comparisons are stable, but don't mark
    # every linked observation dirty just because a global render preference changed.
    SettingsDB.set_setting(_SETTING_CLOUD_MEDIA_SIGNATURE, current_signature)


def _mark_cloud_observations_dirty_for_image_capture_time_changes() -> int:
    """Schedule linked images whose capture time is absent from the baseline.

    Older sync signatures predate ``images.captured_at``. Merely adding the
    field to the normal snapshot contract cannot revisit observations already
    stamped as synced, so explicit media sync performs this narrow comparison.
    Once a successful sync refreshes the local signature, the scan is a no-op.
    """
    conn = get_connection()
    try:
        image_columns = {
            str(row[1] or '').strip()
            for row in conn.execute("PRAGMA table_info(images)").fetchall()
        }
        if 'captured_at' not in image_columns:
            return 0
        rows = conn.execute(
            """
            SELECT DISTINCT o.id
            FROM observations o
            JOIN images i ON i.observation_id = o.id
            WHERE o.cloud_id IS NOT NULL
              AND COALESCE(o.sync_status, '') != 'dirty'
              AND i.cloud_id IS NOT NULL
              AND i.captured_at IS NOT NULL
              AND TRIM(CAST(i.captured_at AS TEXT)) != ''
            """
        ).fetchall()
    finally:
        conn.close()

    marked = 0
    for row in rows:
        observation_id = _safe_int(row[0])
        if observation_id <= 0:
            continue
        stored = _parsed_local_media_signature(
            _load_local_cloud_media_signature(observation_id)
        )
        current = _parsed_local_media_signature(
            _local_cloud_image_media_signature(observation_id)
        )
        stored_by_id = {
            _safe_int(image.get('id')): dict(image)
            for image in (stored.get('images') or [])
            if isinstance(image, dict) and _safe_int(image.get('id')) > 0
        }
        needs_sync = any(
            image.get('captured_at') is not None
            and image.get('captured_at')
            != stored_by_id.get(_safe_int(image.get('id')), {}).get('captured_at')
            for image in (current.get('images') or [])
            if isinstance(image, dict)
        )
        if not needs_sync:
            continue
        mark_observation_dirty(observation_id)
        marked += 1
    return marked


def _load_local_observation_lookup() -> tuple[dict[str, dict], dict[str, dict]]:
    """Local observations by ``cloud_id`` and by ``sync_key`` (never by integer id)."""
    conn = get_connection()
    conn.row_factory = __import__('sqlite3').Row
    cursor = conn.cursor()
    try:
        cursor.execute('SELECT * FROM observations')
        rows = [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()
    by_cloud_id: dict[str, dict] = {}
    by_sync_key: dict[str, dict] = {}
    for row in rows:
        cloud_id = str(row.get('cloud_id') or '').strip()
        sync_key = local_sync_key(row)
        if cloud_id:
            by_cloud_id[cloud_id] = row
        if sync_key:
            by_sync_key[sync_key] = row
    return by_cloud_id, by_sync_key


def _find_local_observation_for_remote_cached(
    remote: dict,
    by_cloud_id: dict[str, dict],
    by_sync_key: dict[str, dict],
) -> tuple[dict | None, str]:
    """Pair a cloud observation with a local one: by cloud id, else by ``sync_key``.

    Returns ``(local_row, outcome)``. ``local_row`` is set only for a cloud-id
    match. With no cloud-id match the outcome says what the cloud row's key
    means here (see ``pull_identity``): ``KEY_FREE`` lets pull create the
    local row; any other outcome means pull must not create a second local
    row for it. A cloud ``desktop_id`` is never read.
    """
    cloud_id = str((remote or {}).get('id') or '').strip()
    if cloud_id and cloud_id in by_cloud_id:
        return dict(by_cloud_id[cloud_id]), KEY_LINKED
    holder = by_sync_key.get(remote_sync_key(remote) or '')
    outcome, _ = classify_remote_sync_key(
        'observations', remote, holder=holder, use_holder=True,
    )
    return None, outcome


def remote_observations_not_on_this_desktop(remote_rows: list[dict] | None) -> list[dict]:
    """Cloud observations no local row holds by cloud id or by ``sync_key``."""
    by_cloud_id, by_sync_key = _load_local_observation_lookup()
    pending_deletes = pending_observation_delete_ids()
    unheld: list[dict] = []
    for remote in remote_rows or []:
        if str((remote or {}).get('id') or '').strip() in pending_deletes:
            continue
        local_obs, key_outcome = _find_local_observation_for_remote_cached(
            remote, by_cloud_id, by_sync_key,
        )
        if local_obs is None and key_outcome == KEY_FREE:
            unheld.append(remote)
    return unheld


def remote_row_version_changed(remote: dict | None, baseline_observation: dict | None) -> bool:
    """Whether the cloud row's content moved past the baseline (D3): the
    versions differ, or either is unknown."""
    remote_version = _normalize_observation_int_value((remote or {}).get('row_version'))
    baseline_version = _normalize_observation_int_value((baseline_observation or {}).get('row_version'))
    return remote_version is None or baseline_version is None or remote_version != baseline_version


def _remote_snapshot_has_meaningful_changes(
    remote: dict | None,
    remote_images: list[dict] | None,
    remote_measurements: list[dict] | None,
    stored_snapshot: str | None,
) -> bool:
    snapshot = _parse_cloud_observation_snapshot(stored_snapshot)
    if not snapshot:
        return True
    # D3: the observation's own content changed exactly when its row_version
    # differs from the acknowledged one (deletion item 13: no field-by-field
    # change predicate). A baseline without a version is unknown: changed.
    if remote_row_version_changed(remote, snapshot.get('observation') or {}):
        return True
    baseline_images = [dict(row or {}) for row in (snapshot.get('images') or [])]
    remote_image_payloads = [_remote_image_payload(img) for img in (remote_images or [])]
    remote_image_changes = _analyze_image_changes(remote_image_payloads, baseline_images)
    baseline_measurements = [dict(row or {}) for row in (snapshot.get('measurements') or [])]
    remote_measurement_payloads = [_remote_measurement_snapshot_payload(row) for row in (remote_measurements or [])]
    remote_measurement_changes = _analyze_measurement_changes(remote_measurement_payloads, baseline_measurements)
    return bool(
        remote_image_changes.get('added_keys')
        or remote_image_changes.get('removed_keys')
        or remote_image_changes.get('metadata_changed_keys')
        or remote_measurement_changes.get('changed')
    )


def _set_observation_sync_blocked(local_id: int, raw_error: str, blocked_reason: str, *, error_code: str | None = None) -> str:
    code, _ = _collect_sync_error_details(raw_error)
    conn = get_connection()
    try:
        cursor = conn.cursor()
        update_observation_sync_state(
            cursor,
            int(local_id),
            sync_status='blocked',
            sync_error_code=error_code or code or None,
            sync_error_message=str(raw_error or '').strip() or None,
            sync_blocked_reason=blocked_reason,
            sync_blocked_at=datetime.now(timezone.utc).isoformat(),
        )
        conn.commit()
    finally:
        conn.close()
    return blocked_reason


def _set_observation_sync_error_detail_only(local_id: int, message: str, *, error_code: str) -> None:
    """Record an error code/message without disturbing sync_status or the
    blocked-reason marker.

    Used when a secondary problem occurs on an observation some other,
    more specific mechanism already blocked for a different reason (e.g.
    the Case F conflict-review marker) — this must never overwrite or
    clear that primary marker, only make the secondary failure visible
    instead of a log line alone (Stage C review round 3, finding 1).
    """
    conn = get_connection()
    try:
        cursor = conn.cursor()
        update_observation_sync_state(
            cursor,
            int(local_id),
            sync_error_code=error_code,
            sync_error_message=message,
        )
        conn.commit()
    finally:
        conn.close()


def _set_observation_privacy_blocked(local_id: int, raw_error: str) -> str:
    return _set_observation_sync_blocked(
        local_id,
        raw_error,
        privacy_slot_limit_user_message(),
        error_code='privacy_slot_limit',
    )


def _set_observation_plan_image_retryable(local_id: int, raw_error: str) -> str:
    conn = get_connection()
    try:
        cursor = conn.cursor()
        update_observation_sync_state(
            cursor,
            int(local_id),
            sync_status='dirty',
            sync_error_code='image_too_large_for_plan',
            sync_error_message=str(raw_error or '').strip() or None,
            sync_blocked_reason=None,
            sync_blocked_at=None,
        )
        conn.commit()
    finally:
        conn.close()
    return summarize_image_too_large_for_plan_error(raw_error)


def _pull_spore_data_visibility(value) -> str:
    raw = str(value or 'public').strip().lower()
    return raw if raw in {'private', 'friends', 'public'} else 'public'


def _pull_publish_target(value):
    raw = str(value or '').strip()
    return normalize_publish_target(raw) if raw else None


def _pull_json_text(value):
    """A cloud JSON(B) value as the local TEXT column stores it.

    The cloud stores ``spore_statistics`` and ``red_list_categories_json`` as
    JSON; the local columns are TEXT. Serialize back to a JSON string so the
    local writer stores the exact payload sporely-web shows.
    """
    serialized = _normalize_observation_json_value(value)
    if serialized is not None and not isinstance(serialized, str):
        serialized = json.dumps(serialized, ensure_ascii=False, sort_keys=True)
    return serialized


#: The pull's per-value conversions, named by the registry's
#: ``ObservationField.pull_rule``. ``taxon``, ``sharing_scope`` and
#: ``provenance`` read several cloud columns and are built below.
_PULL_VALUE_RULES = {
    'raw': lambda value: value,
    'bool_or_none': lambda value: _normalize_observation_bool_value(value, default=None),
    'bool_or_false': lambda value: _normalize_observation_bool_value(value, default=False),
    'draft': lambda value: _normalize_observation_bool_value(value, default=True),
    'float': _normalize_observation_float_value,
    'int': _normalize_observation_int_value,
    'location_precision': ObservationDB._normalize_location_precision,
    'spore_data_visibility': _pull_spore_data_visibility,
    'publish_target': _pull_publish_target,
    'country_code': normalize_country_code,
    'region_id': lambda value: _normalize_observation_field_value('region_id', value),
    'json_text': _pull_json_text,
}
_PULL_JOINT_RULES = frozenset({'taxon', 'sharing_scope', 'provenance'})


def _remote_observation_update_kwargs(remote: dict) -> dict:
    """``ObservationDB.update_observation`` keywords for the registry's model-applied fields."""
    location_public = _normalize_observation_bool_value(remote.get('location_public'), default=None)
    genus, species, species_guess = resolve_observation_taxon_fields(
        remote.get('genus'),
        remote.get('species'),
        remote.get('species_guess'),
        remote.get('ai_selected_scientific_name'),
    )
    joint = {
        'genus': genus,
        'species': species,
        'species_guess': species_guess,
        'visibility': _cloud_visibility_to_sharing_scope(
            remote.get('visibility') or remote.get('sharing_scope'),
            fallback='friends' if location_public else 'private',
        ),
    }
    kwargs = {}
    for field in PULL_MODEL_FIELDS:
        if field.pull_rule == 'provenance':
            continue  # the pair, below, and only when the row carries it
        if field.pull_rule in _PULL_JOINT_RULES:
            kwargs[field.local_column] = joint[field.name]
        else:
            kwargs[field.local_column] = _PULL_VALUE_RULES[field.pull_rule](remote.get(field.cloud_column))
    kwargs.update(_remote_location_provenance_kwargs(remote))
    kwargs['allow_nulls'] = True
    return kwargs


def _remote_location_provenance_kwargs(remote: dict | None) -> dict:
    """The cloud pair as received, or nothing when the row lacks the columns.

    Absent keys (a target or projection without the columns) leave the local
    pair unchanged; an explicit NULL is stored as NULL.
    """
    if not row_carries_provenance(remote):
        return {}
    source, status = provenance_pair(remote)
    return {'location_source': source, 'location_status': status}


def _remote_observation_extra_values(remote: dict) -> dict:
    """Column values for the registry's directly applied fields (no model keyword)."""
    return {
        field.local_column: _PULL_VALUE_RULES[field.pull_rule](remote.get(field.cloud_column))
        for field in PULL_DIRECT_FIELDS
    }


def _normalize_cloud_identification_service(value: object) -> str | None:
    raw = str(value or '').strip().lower()
    if raw in {'artsorakel', 'arts'}:
        return 'artsorakel'
    if raw in {'inat', 'inaturalist'}:
        return 'inat'
    return None


def _cloud_identification_prediction_taxon(prediction: dict, service: str | None = None) -> dict | None:
    pred = dict(prediction or {})
    taxon = dict(pred.get('taxon') or {})
    scientific_name = str(
        pred.get('scientificName')
        or pred.get('scientific_name')
        or pred.get('name')
        or ''
    ).strip()
    vernacular_name = str(
        pred.get('vernacularName')
        or pred.get('vernacular_name')
        or pred.get('commonName')
        or pred.get('common_name')
        or ''
    ).strip()
    taxon_id = pred.get('taxonId') or pred.get('taxon_id')

    if scientific_name:
        taxon.setdefault('scientificName', scientific_name)
        taxon.setdefault('scientific_name', scientific_name)
        taxon.setdefault('name', scientific_name)
    if vernacular_name:
        taxon.setdefault('vernacularName', vernacular_name)
        taxon.setdefault('vernacular_name', vernacular_name)
        taxon.setdefault('preferred_common_name', vernacular_name)
        taxon.setdefault('common_name', vernacular_name)
    if taxon_id not in (None, ''):
        taxon.setdefault('id', taxon_id)
        taxon.setdefault('taxonId', taxon_id)
        taxon.setdefault('taxon_id', taxon_id)
    if service == 'inat' and vernacular_name and not taxon.get('preferred_common_name'):
        taxon['preferred_common_name'] = vernacular_name

    # Preserve Artsorakel redlist metadata so the desktop's Species AI panel
    # can render the badge for predictions produced remotely. sporely-web
    # emits `redlistCategory` / `redlist_category` (lowercase l) plus the
    # rich `redlist_categories` payload; the raw Artsorakel API uses
    # `redListCategory` (capital L). Copy whichever form we find and mirror
    # it under all three aliases so the reader in observations_tab.py can
    # pick it up regardless of casing.
    for key in ('redListCategory', 'redlistCategory', 'redlist_category'):
        value = pred.get(key) or taxon.get(key)
        if value:
            for alias in ('redListCategory', 'redlistCategory', 'redlist_category'):
                taxon.setdefault(alias, value)
            break
    for key in ('redListCategories', 'redlistCategories', 'redlist_categories'):
        value = pred.get(key)
        if value is None:
            value = taxon.get(key)
        if isinstance(value, dict) and value:
            for alias in ('redListCategories', 'redlistCategories', 'redlist_categories'):
                taxon.setdefault(alias, value)
            break

    return taxon or None


def _cloud_identification_prediction_display_name(prediction: dict) -> str:
    scientific_name = str(
        prediction.get('scientificName')
        or prediction.get('scientific_name')
        or prediction.get('name')
        or ''
    ).strip()
    vernacular_name = str(
        prediction.get('vernacularName')
        or prediction.get('vernacular_name')
        or prediction.get('commonName')
        or prediction.get('common_name')
        or ''
    ).strip()
    display_name = str(prediction.get('displayName') or prediction.get('display_name') or '').strip()

    if display_name:
        return display_name
    if vernacular_name and scientific_name and vernacular_name.casefold() != scientific_name.casefold():
        return f'{vernacular_name} ({scientific_name})'
    return vernacular_name or scientific_name


def _cloud_identification_prediction_species_url(prediction: dict, service: str | None = None) -> str | None:
    pred = dict(prediction or {})
    taxon = dict(pred.get('taxon') or {})
    if service == 'inat':
        taxon_id = str(
            pred.get('taxonId')
            or pred.get('taxon_id')
            or taxon.get('id')
            or taxon.get('taxonId')
            or taxon.get('taxon_id')
            or ''
        ).strip()
        if taxon_id:
            return f'https://www.inaturalist.org/taxa/{taxon_id}'
        return None

    for source in (pred, taxon):
        for key in (
            'species_url',
            'speciesUrl',
            'adbUrl',
            'url',
            'link',
            'href',
            'uri',
            'infoUrl',
            'infoURL',
            'info_url',
        ):
            value = source.get(key)
            if isinstance(value, str) and value.strip().startswith('http'):
                return value.strip()

    taxon_id = str(
        pred.get('taxonId')
        or pred.get('taxon_id')
        or taxon.get('taxonId')
        or taxon.get('taxon_id')
        or taxon.get('id')
        or ''
    ).strip()
    if taxon_id and taxon_id.isdigit():
        # Stage 3B.5: this helper runs on the GUI thread inside a
        # per-prediction loop when the observation-detail dialog opens.
        # A 5 s network resolve × ~10 predictions would freeze the
        # editor for tens of seconds on a bad link. Use cache-only mode:
        # cache hits return the true concept URL, misses fall to the
        # NorTaxa fallback with no network I/O.
        return concept_link_from_name_id(taxon_id, network=False)
    return None


def _cloud_identification_prediction_matches_observation(prediction: dict, observation: dict | None) -> bool:
    obs = dict(observation or {})
    obs_scientific_name = str(
        obs.get('genus')
        or ''
    ).strip()
    obs_species = str(obs.get('species') or '').strip()
    if obs_scientific_name and obs_species:
        obs_scientific_name = f'{obs_scientific_name} {obs_species}'.strip()
    else:
        obs_scientific_name = str(obs.get('species_guess') or obs_scientific_name or '').strip()
    obs_common_name = str(obs.get('common_name') or '').strip()

    prediction_scientific_name = str(
        prediction.get('scientificName')
        or prediction.get('scientific_name')
        or prediction.get('name')
        or ''
    ).strip()
    taxon = dict(prediction.get('taxon') or {})
    if not prediction_scientific_name:
        prediction_scientific_name = str(
            taxon.get('scientificName')
            or taxon.get('scientific_name')
            or taxon.get('name')
            or ''
        ).strip()
    prediction_common_name = str(
        prediction.get('vernacularName')
        or prediction.get('vernacular_name')
        or prediction.get('commonName')
        or prediction.get('common_name')
        or ''
    ).strip()
    if not prediction_common_name:
        prediction_common_name = str(
            taxon.get('vernacularName')
            or taxon.get('vernacular_name')
            or taxon.get('preferred_common_name')
            or taxon.get('common_name')
            or ''
        ).strip()
    prediction_taxon_id = str(
        prediction.get('taxonId')
        or prediction.get('taxon_id')
        or ''
    ).strip()
    if not prediction_taxon_id:
        prediction_taxon_id = str(
            taxon.get('id')
            or taxon.get('taxonId')
            or taxon.get('taxon_id')
            or ''
        ).strip()
    selected_taxon_id = str(obs.get('ai_selected_taxon_id') or '').strip()
    selected_scientific_name = str(obs.get('ai_selected_scientific_name') or '').strip()

    if selected_taxon_id and prediction_taxon_id and selected_taxon_id == prediction_taxon_id:
        return True
    if selected_scientific_name and prediction_scientific_name and selected_scientific_name == prediction_scientific_name:
        return True
    if obs_scientific_name and prediction_scientific_name and obs_scientific_name == prediction_scientific_name:
        return True
    if obs_common_name and prediction_common_name and obs_common_name == prediction_common_name:
        return True
    return False


def build_cloud_ai_state_from_observation_identifications(
    observation: dict | None,
    identification_rows: list[dict] | None,
    local_images: list[dict] | None = None,
) -> dict | None:
    """Build the desktop AI-state cache from cloud observation_identifications rows.

    The cloud table stays authoritative; the desktop only keeps a derived cache
    so the observation detail dialog can render the same suggestions without a
    separate local AI run.
    """
    obs = dict(observation or {})
    rows = [dict(row or {}) for row in (identification_rows or []) if row]
    if not rows:
        return None

    local_image_rows = [dict(row or {}) for row in (local_images or []) if row]
    index_count = len(local_image_rows) or 1
    indices = list(range(index_count))
    paths = [str(row.get('filepath') or '').strip() for row in local_image_rows]
    image_ids = [_safe_int(row.get('id')) or None for row in local_image_rows]
    selected_service = _normalize_cloud_identification_service(obs.get('ai_selected_service'))

    service_rows: dict[str, dict] = {}
    for row in sorted(
        rows,
        key=lambda item: (
            _parse_sync_timestamp(item.get('created_at')) or datetime.min.replace(tzinfo=timezone.utc),
            _safe_int(item.get('id')) or 0,
        ),
        reverse=True,
    ):
        service = _normalize_cloud_identification_service(row.get('service'))
        if not service or service in service_rows:
            continue
        service_rows[service] = row

    predictions_by_service: dict[str, list[dict]] = {'artsorakel': [], 'inat': []}
    selected_by_service: dict[str, dict] = {}
    for service, row in service_rows.items():
        raw_predictions = [dict(pred or {}) for pred in (row.get('results') or []) if isinstance(pred, dict)]
        normalized_predictions: list[dict] = []
        for prediction in raw_predictions:
            taxon = _cloud_identification_prediction_taxon(prediction, service=service)
            if taxon:
                prediction['taxon'] = taxon
            if not str(prediction.get('scientificName') or '').strip():
                scientific_name = str(
                    prediction.get('scientific_name')
                    or taxon.get('scientificName')
                    or taxon.get('scientific_name')
                    or taxon.get('name')
                    or ''
                ).strip()
                if scientific_name:
                    prediction['scientificName'] = scientific_name
                    prediction['scientific_name'] = scientific_name
            if not str(prediction.get('vernacularName') or '').strip():
                vernacular_name = str(
                    prediction.get('vernacular_name')
                    or taxon.get('vernacularName')
                    or taxon.get('vernacular_name')
                    or taxon.get('preferred_common_name')
                    or taxon.get('common_name')
                    or ''
                ).strip()
                if vernacular_name:
                    prediction['vernacularName'] = vernacular_name
                    prediction['vernacular_name'] = vernacular_name
            if not str(prediction.get('displayName') or '').strip():
                display_name = _cloud_identification_prediction_display_name(prediction)
                if display_name:
                    prediction['displayName'] = display_name
                    prediction['display_name'] = display_name
            species_url = _cloud_identification_prediction_species_url(prediction, service=service)
            if species_url:
                prediction['species_url'] = species_url
                prediction['speciesUrl'] = species_url
                prediction['adbUrl'] = species_url
            normalized_predictions.append(prediction)

        if not normalized_predictions:
            top_scientific_name = str(row.get('top_scientific_name') or '').strip()
            top_vernacular_name = str(row.get('top_vernacular_name') or '').strip()
            top_taxon_id = str(row.get('top_taxon_id') or '').strip()
            top_species_url = str(
                row.get('top_species_url')
                or row.get('top_speciesUrl')
                or row.get('top_adbUrl')
                or ''
            ).strip()
            if top_scientific_name or top_vernacular_name or top_taxon_id:
                synth_prediction = {
                    'service': service,
                    'rank': 1,
                    'scientificName': top_scientific_name or None,
                    'scientific_name': top_scientific_name or None,
                    'vernacularName': top_vernacular_name or None,
                    'vernacular_name': top_vernacular_name or None,
                    'displayName': top_vernacular_name or top_scientific_name or top_taxon_id or 'Unknown',
                    'taxonId': top_taxon_id or None,
                    'taxon_id': top_taxon_id or None,
                    'probability': row.get('top_probability'),
                }
                if top_species_url:
                    synth_prediction['species_url'] = top_species_url
                    synth_prediction['speciesUrl'] = top_species_url
                    synth_prediction['adbUrl'] = top_species_url
                taxon = _cloud_identification_prediction_taxon(synth_prediction, service=service)
                if taxon:
                    synth_prediction['taxon'] = taxon
                normalized_predictions = [synth_prediction]

        if not normalized_predictions:
            continue

        selected_prediction = None
        if selected_service == service:
            selected_prediction = next(
                (
                    prediction
                    for prediction in normalized_predictions
                    if _cloud_identification_prediction_matches_observation(prediction, obs)
                ),
                None,
            )

        predictions_by_service[service] = normalized_predictions
        if selected_prediction:
            selected_by_service[service] = selected_prediction

    if not any(predictions_by_service.values()) and not selected_by_service:
        selected_service = _normalize_cloud_identification_service(obs.get('ai_selected_service'))
        selected_scientific_name = str(obs.get('ai_selected_scientific_name') or '').strip()
        selected_taxon_id = str(obs.get('ai_selected_taxon_id') or '').strip()
        if selected_service and (selected_scientific_name or selected_taxon_id):
            synth_prediction = {
                'service': selected_service,
                'rank': 1,
                'scientificName': selected_scientific_name or None,
                'scientific_name': selected_scientific_name or None,
                'vernacularName': str(obs.get('common_name') or '').strip() or None,
                'vernacular_name': str(obs.get('common_name') or '').strip() or None,
                'displayName': selected_scientific_name or str(obs.get('common_name') or '').strip() or selected_taxon_id or 'Unknown',
                'taxonId': selected_taxon_id or None,
                'taxon_id': selected_taxon_id or None,
                'probability': obs.get('ai_selected_probability'),
            }
            taxon = _cloud_identification_prediction_taxon(synth_prediction, service=selected_service)
            if taxon:
                synth_prediction['taxon'] = taxon
            predictions_by_service[selected_service] = [synth_prediction]
            selected_by_service[selected_service] = synth_prediction

    if not any(predictions_by_service.values()) and not selected_by_service:
        return None

    state: dict = {
        'predictions': {},
        'selected': {},
        'inat_predictions': {},
        'inat_selected': {},
        'selected_index': indices[0] if indices else None,
        'paths': paths,
        'image_ids': image_ids,
    }

    for index in indices:
        if predictions_by_service.get('artsorakel'):
            state['predictions'][index] = [dict(pred or {}) for pred in predictions_by_service['artsorakel']]
            if selected_by_service.get('artsorakel'):
                state['selected'][index] = dict(selected_by_service['artsorakel'])
        if predictions_by_service.get('inat'):
            state['inat_predictions'][index] = [dict(pred or {}) for pred in predictions_by_service['inat']]
            if selected_by_service.get('inat'):
                state['inat_selected'][index] = dict(selected_by_service['inat'])

    return state


# ── Cloud → desktop taxonomy identity ────────────────────────────────────────
#
# The cloud describes an observation's identity with `selected_sporely_taxon_id`
# (writable only through the guarded RPCs) plus, once the provenance migration
# is deployed, `taxon_identity_state` and the preserved external tuple. A
# desktop never trusts that as proof: a Sporely ID is kept only when the
# installed artifact contains the concept, and then only as
# `cloud_selected_unverified` (see utils/taxon_identity.py). Contract:
# docs/supabase-sync-contract.md §28.


#: PostgREST's "column observations.taxon_identity_state does not exist" (42703)
#: and "Could not find the 'taxon_identity_state' column" (PGRST204).
_MISSING_IDENTITY_COLUMN_PATTERN = re.compile(
    r"column \S*taxon_identity_\w+ does not exist"
    r"|could not find the '?taxon_identity_\w+'? column"
)

#: The same server phrasing for the private provenance columns (sporely-web
#: migration 20261012105630); a target without them is read without them.
_MISSING_LOCATION_PROVENANCE_COLUMN_PATTERN = re.compile(
    r"column \S*location_(?:source|status) does not exist"
    r"|could not find the '?location_(?:source|status)'? column"
)
_MISSING_INGEST_METHOD_COLUMN_PATTERN = re.compile(
    r"column \S*ingest_method does not exist"
    r"|could not find the '?ingest_method'? column"
)
#: RPCs that only read. After an upload refusal every other RPC fails fast
#: without a request, like a row write; these keep downloads working.
_UPLOAD_REFUSAL_READ_RPCS = frozenset({
    'community_spore_taxon_summary',
    'get_community_spore_dataset',
    'get_public_curated_reference_set',
    'get_observation_child_inventory',
    'get_public_observation',
    'get_public_reference_contribution_v2',
    'list_my_reference_sharing',
    'list_reference_library_feed',
    'search_community_spore_datasets',
    'search_public_curated_reference_sets',
    'search_public_reference_contributions_v2',
    'search_public_reference_values',
})
_MISSING_SYNC_KEY_COLUMN_PATTERN = re.compile(
    r"column \S*sync_key does not exist"
    r"|could not find the '?sync_key'? column"
)
#: The D6 child version (redesign option B): read when the server has it;
#: without it the precondition of a photo write is its ``updated_at`` (A').
_MISSING_ROW_VERSION_COLUMN_PATTERN = re.compile(
    r"column \S*row_version does not exist"
    r"|could not find the '?row_version'? column"
)


#: PostgREST's PGRST202 for the D6 inventory RPC on a server without option B.
_MISSING_CHILD_INVENTORY_RPC_PATTERN = re.compile(
    r"could not find the function \S*get_observation_child_inventory"
)


class _ObservationEditedDuringSync(CloudSyncError):
    """A guarded sync commit was refused: the user edited the observation
    after the sync read it (B2). Nothing was written; the row stays pending."""

    def __init__(self, local_id: int):
        super().__init__(f'observation {int(local_id)} was edited during the sync; left pending')
        self.local_id = int(local_id)


def _with_unguarded_cursor(write):
    """Run a sync-owned write in its own transaction (tests only: sync paths
    pass the cursor of ``commit_sync_result``)."""
    conn = get_connection()
    conn.row_factory = sqlite3.Row
    try:
        result = write(conn.cursor())
        conn.commit()
        return result
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _apply_remote_observation_fields(
    local_id: int,
    remote: dict,
    *,
    cursor=None,
    fields: set[str] | None = None,
    identity_fail_closed: bool = False,
    identity_absence_is_evidence: bool | None = None,
) -> str:
    """Apply cloud observation fields locally; returns the identity outcome.

    A sync-owned write (B2): sync paths run it inside ``commit_sync_result``'s
    guarded transaction, on its ``cursor``; it records no intent. Without a
    cursor (tests) it commits on its own.

    ``identity_fail_closed`` — see `_apply_remote_identity_to_local`.
    """
    if cursor is None:
        return _with_unguarded_cursor(lambda own: _apply_remote_observation_fields(
            local_id, remote, cursor=own, fields=fields, identity_fail_closed=identity_fail_closed,
            identity_absence_is_evidence=identity_absence_is_evidence,
        ))
    identity_outcome = IDENTITY_APPLY_UNCHANGED
    requested_fields = {
        str(field or '').strip()
        for field in (fields or set(SNAPSHOT_OBSERVATION_FIELDS))
        if str(field or '').strip()
    }
    # The review rule: an automatic path applies no cloud value to a unit
    # under review; only the user's resolution does (``resolution_scope``).
    reviewed = automatic_review_units(cursor, int(local_id))
    if reviewed:
        requested_fields = {
            field for field in requested_fields
            if not observation_sync_state.review_protects(reviewed, field)
            and not (field == TAXON_IDENTITY_SYNC_FIELD and observation_sync_state.review_protects(reviewed, 'genus'))
        }
        fields = requested_fields
    if not requested_fields:
        return identity_outcome

    normalized_fields = {
        'sharing_scope' if field in {'visibility', 'sharing_scope'} else field
        for field in requested_fields
    }
    # The coordinate bundle moves as a unit: applying cloud coordinates applies
    # the cloud's pair with them (or, without the columns, lets the local
    # invalidation rule clear a pair that described the old coordinates).
    if normalized_fields & set(LOCATION_COORDINATE_FIELDS):
        normalized_fields |= set(LOCATION_PROVENANCE_FIELDS)
    applies_identity = fields is None or TAXON_IDENTITY_SYNC_FIELD in normalized_fields
    local_before = ObservationDB.get_observation(int(local_id)) if applies_identity else None
    update_kwargs = _remote_observation_update_kwargs(remote)
    partial_kwargs = {
        key: value
        for key, value in update_kwargs.items()
        if key == 'allow_nulls' or key in normalized_fields
    }
    if len(partial_kwargs) > 1:
        ObservationDB.apply_sync_owned_observation_values(cursor, int(local_id), **partial_kwargs)

    # Identity travels as one virtual field: a full apply ("cloud wins") or an
    # explicit request for it. Three-way reconciliation decides when to ask.
    if applies_identity:
        identity_outcome = _apply_remote_identity_to_local(
            int(local_id), remote,
            local_before=local_before,
            cursor=cursor,
            fail_closed_on_local_claim=identity_fail_closed,
            # An explicit request for the identity field comes from a
            # three-way decision (or the owner's choice) that the cloud's
            # current identity — including "none" — is the one to take.
            absence_is_evidence=(
                fields is not None if identity_absence_is_evidence is None else identity_absence_is_evidence
            ),
        )

    extra_values = _remote_observation_extra_values(remote)
    extra_updates = {
        key: value
        for key, value in extra_values.items()
        if key in normalized_fields
    }
    if not extra_updates:
        return identity_outcome

    assignments = [f'{column} = ?' for column in extra_updates]
    values = list(extra_updates.values())
    values.append(int(local_id))
    cursor.execute(
        f"UPDATE observations SET {', '.join(assignments)} WHERE id = ?",
        tuple(values),
    )
    return identity_outcome


def _cloud_thumb_save_format(path: Path) -> tuple[str, str, dict]:
    if features.check('webp'):
        return 'WEBP', 'image/webp', {'quality': 65, 'method': 4}
    return 'JPEG', 'image/jpeg', {'quality': 72}


def _cloud_upload_policy_from_meta(upload_meta: dict | None) -> dict[str, object]:
    meta = dict(upload_meta or {})
    upload_mode = str(meta.get('upload_mode') or meta.get('uploadMode') or 'full').strip().lower() or 'full'
    cloud_plan = str(meta.get('cloud_plan') or meta.get('cloudPlan') or '').strip().lower()
    quality_profile = str(meta.get('quality_profile') or meta.get('qualityProfile') or '').strip().lower()
    profile = {}
    if cloud_plan:
        profile['cloud_plan'] = cloud_plan
    elif quality_profile == 'high':
        profile['is_pro'] = True
    return build_cloud_upload_policy(normalize_cloud_plan_profile(profile), upload_mode=upload_mode)


def _prepare_cloud_image_upload_file(
    source_path: str,
    temp_dir: Path,
    image_id: int,
    upload_meta: dict | None,
) -> tuple[Path, int, int, int, int, str, int | float | None]:
    source = Path(str(source_path or '').strip())
    if not source.exists():
        raise FileNotFoundError(source)

    policy = _cloud_upload_policy_from_meta(upload_meta)
    resize_max_pixels = max(
        1,
        int(
            policy.get('resizeMaxPixels')
            or policy.get('resize_max_pixels')
            or policy.get('maxPixels')
            or 0
        ) or 20_000_000,
    )
    resize_max_edge = policy.get('resizeMaxEdge') or policy.get('resize_max_edge')
    quality_profile = str(policy.get('qualityProfile') or 'standard').strip().lower() or 'standard'
    byte_cap = int(policy.get('fullImageByteCap') or 0)
    webp_qualities = list(build_full_image_webp_quality_attempts(quality_profile))

    if not features.check('webp'):
        raise CloudSyncError(WEBP_REQUIRED_FOR_CLOUD_MEDIA_UPLOAD_MESSAGE)

    with Image.open(source) as img:
        img = ImageOps.exif_transpose(img)
        source_width = int(img.width or 0)
        source_height = int(img.height or 0)
        if not source_width or not source_height:
            raise RuntimeError('Could not determine image dimensions')

        if img.mode in ('RGBA', 'LA') or 'transparency' in img.info:
            rgba = img.convert('RGBA')
            background = Image.new('RGB', rgba.size, (255, 255, 255))
            background.paste(rgba, mask=rgba.getchannel('A'))
            img = background
        elif img.mode != 'RGB':
            img = img.convert('RGB')

        target = scale_dimensions_to_max_pixels(source_width, source_height, resize_max_pixels, resize_max_edge)
        if target['resized']:
            img = img.resize((int(target['width']), int(target['height'])), Image.Resampling.LANCZOS)

        for attempt_quality in webp_qualities:
            buffer = io.BytesIO()
            img.save(buffer, 'WEBP', quality=attempt_quality, method=4)
            data = buffer.getvalue()
            if byte_cap and len(data) > byte_cap:
                continue

            out_path = temp_dir / f'cloud_{int(image_id):04d}.webp'
            out_path.write_bytes(data)
            try:
                source_stat = source.stat()
                os.utime(out_path, (source_stat.st_atime, source_stat.st_mtime))
            except Exception:
                pass

            return (
                out_path,
                source_width,
                source_height,
                int(img.width or 0),
                int(img.height or 0),
                'image/webp',
                attempt_quality,
            )

    raise CloudSyncError(IMAGE_TOO_LARGE_FOR_PLAN_MESSAGE)


def _content_type_for_path(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix == '.webp':
        return 'image/webp'
    return mimetypes.guess_type(path.name)[0] or 'image/jpeg'


def finalize_sync_candidates(
    client: "SporelyCloudClient",
    candidates: list[dict],
    *,
    prepare_images_cb=None,
) -> tuple[list[dict], list[dict]]:
    """The shared final gate used by both caller sites before the dialog opens.

    For each preflight-flagged candidate:

    1. Load read-only conflict detail.
    2. If ``automatic_decisions`` contains any operations, execute them
       through :func:`resolve_conflict_plan` (same executor used for manual
       plans — same drift/identity/finalization guarantees).
    3. Reread and reclassify.
    4. Keep only candidates whose FINAL detail has ``has_manual_conflicts=True``.

    Automatic-execution failures are returned separately as sync errors —
    they are never silently hidden.  A candidate that fails an automatic
    step and still has manual work is passed through so the dialog can
    receive it; a candidate that fails an automatic step with no remaining
    manual work becomes a plain sync error. A candidate with neither
    automatic nor manual work is also returned as an error.
    """
    manual_candidates: list[dict] = []
    automatic_errors: list[dict] = []
    for candidate in candidates or []:
        try:
            local_id = int(candidate.get('local_id') or 0)
        except (TypeError, ValueError):
            local_id = 0
        cloud_id = str(candidate.get('cloud_id') or '').strip()
        if not local_id:
            # Malformed candidate — do not silently drop; treat as error.
            automatic_errors.append({
                'local_id': 0, 'cloud_id': cloud_id,
                'phase': 'read', 'error': 'candidate missing local_id',
            })
            continue
        try:
            detail = get_conflict_detail(client, local_id, cloud_id or None)
        except Exception as exc:
            automatic_errors.append({
                'local_id': local_id, 'cloud_id': cloud_id,
                'phase': 'read', 'error': str(exc),
            })
            continue
        auto_ops = detail.get('automatic_decisions') or {}
        has_automatic = bool(auto_ops.get('fields') or auto_ops.get('media'))
        has_manual = bool(detail.get('has_manual_conflicts'))
        if _observation_under_review(local_id) and _copies_identical(detail, has_manual, has_automatic):
            # Under review, but the copies hold the same in every unit,
            # child and region: nothing is left for the user to decide, so
            # the review is acknowledged as it stands (owner decision
            # 2026-12-17), by a resolution that refuses if anything differs.
            outcome = _acknowledge_identical_copies(client, local_id, cloud_id, detail)
            if outcome is None:
                continue
            automatic_errors.append(outcome)
            continue
        if _adoption_review_open(local_id) or (has_automatic and _unread_review_open(local_id)):
            # An adoption review is the user's whole, and no automatic plan
            # runs beside an unread review (it would act on the reviewed
            # row): the dialog decides.
            manual_candidates.append({**candidate, 'detail': detail})
            continue
        if has_automatic:
            plan = _build_plan_from_automatic_decisions(detail)
            if 'spore_statistics' in _review_units_of(local_id) \
                    or observation_sync_state.covers_children(_review_units_of(local_id)):
                plan['derived_statistics'] = 'unchanged'     # reviewed: the user's
            try:
                resolve_conflict_plan(
                    client, local_id,
                    cloud_id=cloud_id or None,
                    plan=plan,
                    prepare_images_cb=prepare_images_cb,
                )
            except Exception as exc:
                automatic_errors.append({
                    'local_id': local_id, 'cloud_id': cloud_id,
                    'phase': 'execute', 'error': str(exc),
                })
                if has_manual:
                    manual_candidates.append({**candidate, 'detail': detail})
                continue
        # Reread and reclassify.
        try:
            final_detail = get_conflict_detail(client, local_id, cloud_id or None)
        except Exception as exc:
            automatic_errors.append({
                'local_id': local_id, 'cloud_id': cloud_id,
                'phase': 'verify', 'error': str(exc),
            })
            continue
        if final_detail.get('has_manual_conflicts'):
            manual_candidates.append({**candidate, 'detail': final_detail})
        elif _observation_under_review(local_id) and _copies_identical(
                final_detail, False, bool((final_detail.get('automatic_decisions') or {}).get('fields')
                                          or (final_detail.get('automatic_decisions') or {}).get('media'))):
            outcome = _acknowledge_identical_copies(client, local_id, cloud_id, final_detail)
            if outcome is not None:
                automatic_errors.append(outcome)
        elif _observation_under_review(local_id):
            # Still marked but review finds nothing to decide: never dropped
            # silently. It stays dirty and marked for review (the next push
            # re-checks it) and is reported. An automatic plan leaves the
            # marker only for a conflict it could not settle, and clears it
            # itself when nothing is left; without the marker the candidate
            # has simply converged.
            automatic_errors.append({
                'local_id': local_id, 'cloud_id': cloud_id,
                'phase': 'classify',
                'error': (
                    f'observation {local_id} was flagged for conflict review, '
                    f'but no reviewable difference was found'
                ),
            })
    return manual_candidates, automatic_errors


def _copies_identical(detail: dict, has_manual: bool, has_automatic: bool) -> bool:
    """Whether a conflict detail shows nothing at all to decide: no field,
    child or statistics difference, and the same region (a field no row
    shows)."""
    if has_manual or has_automatic or detail.get('derived_statistics'):
        return False
    local = detail.get('local_observation') or {}
    remote = detail.get('remote_observation') or {}
    if not str(local.get('cloud_id') or '').strip():
        return False
    # The region follows the country and is never sent: with the same
    # country a cloud region is taken by the acknowledgement.
    if str(local.get('country_code') or '').strip().upper() != str(remote.get('country_code') or '').strip().upper():
        return False
    # The precision as stored (the detail compares a guarded one).
    stored = ObservationDB.get_observation(int(detail.get('local_id') or 0)) or {}
    # (Guarded as the detail shows it, unless the precision itself is
    # reviewed: an unconfirmed older 'exact' is no difference.)
    precision_row = stored if not stored or _precision_under_review(stored.get('id')) \
        else _guard_local_location_precision(stored, remote)
    if str(precision_row.get('location_precision') or '').strip() != str(remote.get('location_precision') or '').strip() \
            and remote.get('location_precision') is not None:
        return False
    # Every field this desktop sends, compared directly (a difference no
    # dialog row shows, such as a citation or the point's provenance, is
    # never acknowledged as identical).
    from utils.cloud_sync_impl.observation_create import differing_columns

    expected = _observation_push_payload(stored, local=True) if stored else {}
    for column in ('region_id', 'user_id', 'sync_key', 'location_precision'):
        expected.pop(column, None)
    derived = ' '.join(str(stored.get(c) or '').strip() for c in ('genus', 'species')).strip()
    local_guess = str(expected.get('species_guess') or '').strip()
    remote_guess = str(remote.get('species_guess') or '').strip()
    if {local_guess, remote_guess} <= {derived, ''}:
        # A guess that is the name itself is no guess (as the dialog reads
        # it), on either side.
        expected.pop('species_guess', None)
    # (A cloud read carries every column; one it lacks is not compared.)
    expected = {column: value for column, value in expected.items() if column in remote}
    if not stored or differing_columns(expected, remote):
        return False
    # The point's provenance pair (no push payload column), each column the
    # cloud read carries.
    for index, column in enumerate(LOCATION_PROVENANCE_FIELDS):
        if column in remote and provenance_pair(stored)[index] != provenance_pair(remote)[index]:
            return False
    if tuple_enrichment_due(stored, remote):
        # The identity's provider tuple (sent with the identity, no payload
        # column) is missing in the cloud: not identical.
        return False
    # A photo is identical when the dialog shows no difference for it: the
    # dialog's comparison (the one comparator, with its no-baseline anchor
    # context and the push's sample spelling) is the only one, so nothing is
    # acknowledged that the dialog would show, and no review stays without a
    # row. Presentation (order) follows its automatic policy.
    for pair in detail.get('image_pairs') or ():
        if pair.get('local') and pair.get('remote') and (
                pair.get('metadata_diff_fields') or pair.get('pairing') == 'identity_conflict'):
            return False
    # Every linked child gone from the cloud, and every paired measurement,
    # field by field (a measurement's parent link is the photo pairing).
    baseline = detail.get('plan_baseline') or {}
    for kind, fields, local_key, remote_key in (
            (_compare.PHOTO, (), 'local_images', 'remote_images'),
            (_compare.MEASUREMENT, tuple(f for f in _compare.MEASUREMENT_FIELDS if f != 'image_id'),
             'local_measurements', 'remote_measurements')):
        remote_by_id = {str(row.get('__cloud_id') or ''): row for row in baseline.get(remote_key) or []}
        for local_row in baseline.get(local_key) or []:
            remote_row = remote_by_id.get(str(local_row.get('__cloud_id') or ''))
            if remote_row is None:
                if str(local_row.get('__cloud_id') or '').strip():
                    return False        # linked, and gone from the cloud
                continue
            shared = [field for field in fields if field in local_row and field in remote_row]
            if _compare.differing(kind, shared, local_row, remote_row):
                return False
    return True


def _unlinked_copies_identical(client, local_id: int, cloud_id: str) -> bool:
    """An unlinked row under review links to its keyed copy only when the
    copies hold the same in every field and child (a differing photo caption
    keeps the review)."""
    try:
        detail = get_conflict_detail(client, int(local_id), str(cloud_id))
    except Exception:
        return False
    automatic = detail.get('automatic_decisions') or {}
    if detail.get('has_manual_conflicts') or automatic.get('fields') or automatic.get('media') \
            or any(pair.get('status') != 'same' or pair.get('metadata_diff_details')
                   or pair.get('measurement_conflicts') for pair in detail.get('image_pairs') or ()) \
            or detail.get('derived_statistics'):
        return False
    local = detail.get('local_observation') or {}
    remote = detail.get('remote_observation') or {}
    return str(local.get('region_id') or '').strip() == str(remote.get('region_id') or '').strip()


def _acknowledge_identical_copies(client, local_id: int, cloud_id: str, detail: dict) -> dict | None:
    """End a review whose copies are identical: an empty plan that refuses
    if any child or field changed since the detail (``require_identical``).
    ``None`` when settled, else the error entry."""
    try:
        with resolution_scope(local_id):     # nothing differs: accepted (owner decision)
            result = resolve_conflict_plan(client, local_id, cloud_id=cloud_id or None, plan={
                'items': [], 'baseline': detail.get('plan_baseline'), 'require_identical': True,
            })
    except Exception as exc:
        return {'local_id': local_id, 'cloud_id': cloud_id, 'phase': 'execute', 'error': str(exc)}
    if result.get('settled'):
        remote = detail.get('remote_observation') or {}
        if str(remote.get('region_id') or '').strip() != str(
                (detail.get('local_observation') or {}).get('region_id') or '').strip():
            # The cloud's region for the same country (server-derived, never
            # sent), now that no review protects it.
            commit_sync_result(read_guard(int(local_id)), apply=lambda cursor: _apply_remote_observation_fields(
                int(local_id), remote, fields={'region_id'}, cursor=cursor))
        return None
    return {'local_id': local_id, 'cloud_id': cloud_id, 'phase': 'classify',
            'error': f'observation {local_id} is under review and its copies are not settled'}


def _link_sync_key_adoption_conflict(
    client: "SporelyCloudClient",
    local_id: int,
    cloud_id: str | None,
    judged_out: dict | None = None,
    find_by_key: bool = False,
) -> None:
    """Link an unlinked row to its own keyed cloud copy on explicit resolution.

    The create path never links a cloud copy whose content differs: it
    raises ``ObservationAdoptionConflictError`` and the row stays unlinked
    (L0), so an unresolved difference is never PATCHed. When the owner
    resolves that conflict, the named row is linked first, and only if it
    carries this row's own ``sync_key`` under this owner. Otherwise nothing
    changes.
    """
    cloud_value = str(cloud_id or '').strip()
    if not cloud_value and not find_by_key:
        return None
    local_obs = ObservationDB.get_observation(int(local_id)) or {}
    if str(local_obs.get('cloud_id') or '').strip():
        return None
    sync_key = local_sync_key(local_obs)
    if not sync_key:
        return None
    # ``find_by_key``: no copy was named; the row carrying this row's own key
    # under this owner is the copy (one read, the judged row itself).
    id_filter = f'id=eq.{cloud_value}&' if cloud_value else ''
    rows = client._get(
        f'observations?{id_filter}user_id=eq.{client.user_id}'
        f'&sync_key=eq.{sync_key}&select=*&limit=1'
    )
    if not rows:
        return None
    cloud_value = str(rows[0].get('id') or '').strip()
    # The link and the judged row as its baseline, in one guarded commit
    # (S6, B2): a crash or failure after it never leaves a linked row without
    # a baseline. Held until the resolution's own commit settles it.
    judged = dict(rows[0])
    images = [dict(row or {}) for row in (client.pull_image_metadata(cloud_value) or [])]
    measurements = list(_pull_remote_measurements_for_images(
        client,
        [str(row.get('id') or '').strip() for row in images if str(row.get('id') or '').strip()],
    ))
    # The review is about this difference. The identity's base is what the
    # create wrote (D0 §10: no identity; phase 2 writes it), not the copy's
    # identity: a claim on each side is then a conflict only a choice
    # decides, never a difference a preset settles unseen. A known (empty)
    # key, never an unknown one: an interrupted resolution must not let the
    # next push adopt the copy's fields as a pre-identity snapshot.
    snapshot = json.loads(_cloud_observation_snapshot(judged, images, measurements))
    if isinstance(snapshot.get('observation'), dict):
        snapshot['observation'][TAXON_IDENTITY_SYNC_FIELD] = ''
    # The frozen create marker stays through the link: the acknowledgement
    # of the user's resolution ends it with the review, and an undone link
    # keeps it (``_revert_sync_key_adoption_link``), so a create whose outcome
    # was unknown is never sent again.
    # Until the resolution's own acknowledgement ends it, the whole row stays
    # under an unread review: against the judged baseline every local
    # difference would read as a local change, and an interrupted resolution
    # must never let the ordinary push (or the gate's automatic plan) send
    # it over the copy unseen.
    with resolution_scope(local_id):        # the user's resolution links it
        result = _install_adoption_link(local_id, cloud_value, local_obs, sync_key, snapshot)
    if not result.committed:
        raise LinkInstallRefusedError(int(local_id), cloud_value, result.reason)
    if judged_out is not None:
        judged_out.update(judged)
    return _AdoptionLink(str(local_obs.get('sync_status') or '') or None, None, cloud_value,
                         _safe_int(local_obs.get('sync_link_generation')))


def _install_adoption_link(local_id, cloud_value, local_obs, sync_key, snapshot):
    return install_link(
        int(local_id), cloud_value,
        link_generation=_safe_int(local_obs.get('sync_link_generation')),
        sync_key=sync_key,
        edit_seq=_safe_int(local_obs.get('sync_edit_seq')),
        baseline=_normalized_snapshot_text(json.dumps(snapshot)),
        review={observation_sync_state.WHOLE_ROW_REVIEW},
        review_reasons=[ADOPTION_REVIEW_REASON],
        review_unread=True,
        keep_create_marker=True,
    )


#: The reason of the review an adoption link leaves until its resolution
#: is acknowledged (``_link_sync_key_adoption_conflict``).
ADOPTION_REVIEW_REASON = observation_sync_state.ADOPTION_LINK_REASON


@dataclass(frozen=True)
class _AdoptionLink:
    """What undoing a resolution's adoption link restores."""

    previous_status: str | None
    create_marker: dict | None
    cloud_id: str = ''
    link_generation: int = 0


def _revert_sync_key_adoption_link(local_id: int, link: _AdoptionLink) -> None:
    """Undo a resolution's adoption link when the resolution fails before
    any write: the row is unlinked again, under a new link generation, and
    the frozen create marker the link ended is restored under it (D0 §10:
    never a second INSERT for a create whose outcome was unknown)."""
    conn = get_connection()
    try:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.cursor()
        row = cursor.execute(
            "SELECT cloud_id, sync_link_generation FROM observations WHERE id = ?", (int(local_id),),
        ).fetchone()
        if row is None or str(row[0] or '') != link.cloud_id or int(row[1] or 0) != link.link_generation \
                or not observation_sync_state.adoption_review_open(cursor, int(local_id)):
            # Unlinked or relinked since (that binding and its pending edits
            # are not this link's to undo), or another resolution of the
            # review already settled it.
            conn.rollback()
            return
        # Whatever marker the row holds now (frozen before the link, or by
        # a push meanwhile) is kept under the new link generation.
        marker = observation_sync_state.load_create_marker(cursor, int(local_id))
        # The row's pending edits and open reviews are not the link's: they
        # stay with the unlinked row (only the link and its baseline go).
        intents = cursor.execute(
            "SELECT unit, intent_id, value, context, moves, created_at FROM observation_sync_intents "
            "WHERE observation_id = ?", (int(local_id),),
        ).fetchall()
        # (Restored with their ids: the same reviews, not re-recorded.)
        reviews = cursor.execute(
            "SELECT review_id, unit, cloud_read, reasons, recorded_at, decided_rows FROM observation_sync_reviews "
            "WHERE observation_id = ?", (int(local_id),),
        ).fetchall()
        observation_sync_state.forget_cloud_binding(cursor, int(local_id), status=link.previous_status)
        cursor.executemany(
            "INSERT OR REPLACE INTO observation_sync_intents "
            "(observation_id, unit, intent_id, value, context, moves, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            [(int(local_id), *row) for row in intents],
        )
        cursor.executemany(
            "INSERT OR REPLACE INTO observation_sync_reviews "
            "(review_id, observation_id, unit, cloud_read, reasons, recorded_at, decided_rows) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            [(row[0], int(local_id), *row[1:]) for row in reviews],
        )
        observation_sync_state.refresh_sync_status(cursor, int(local_id))
        if marker is not None:
            observation_sync_state.restore_create_marker(cursor, int(local_id), marker)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _link_reviewed_child_key_pairs(
    client: "SporelyCloudClient",
    local_id: int,
    cloud_id: str | None,
    *,
    remote_images: list[dict] | None = None,
    pairs: set[tuple[str, int, str]] | None = None,
) -> dict:
    """On explicit resolution, link unlinked children to their own keyed cloud rows.

    See ``link_reviewed_key_pairs``: conflict review pairs them by
    ``sync_key``; the owner's choice then runs on the verified ``cloud_id``
    path. Reads only; no cloud write.
    """
    cloud_value = str(cloud_id or '').strip()
    if not cloud_value:
        return {}
    images = (
        [dict(row or {}) for row in remote_images]
        if remote_images is not None
        else [dict(row or {}) for row in (_pull_remote_images_for_sync(client, cloud_value) or [])]
    )
    measurements = _pull_remote_measurements_for_images(
        client,
        [str(row.get('id') or '').strip() for row in images if str(row.get('id') or '').strip()],
    )
    return link_reviewed_key_pairs(
        int(local_id), cloud_value,
        remote_images=images, remote_measurements=measurements, pairs=pairs,
    )


def _as_explicit_resolution(fn):
    """The user chose a copy: the no-baseline refusal in push_image_metadata
    does not apply to the writes this resolution makes."""
    import functools

    @functools.wraps(fn)
    def wrapper(client, *args, **kwargs):
        previous = getattr(client, '_explicit_conflict_resolution', False)
        try:
            client._explicit_conflict_resolution = True
        except Exception:
            return fn(client, *args, **kwargs)
        try:
            return fn(client, *args, **kwargs)
        finally:
            client._explicit_conflict_resolution = previous
    return wrapper


def _store_snapshot_then_commit(commit, *args, **kwargs):
    """Store a baseline through ``commit(snapshot)`` (B2), or, when no
    snapshot was stored (the cloud row was not found), still commit the
    row's state through ``commit(UNSET)``, with no baseline."""
    result = _store_remote_snapshot(*args, commit=commit, **kwargs)
    if result is None:
        result = commit(UNSET)
    return result


def _store_post_push_snapshot(
    client: "SporelyCloudClient", cloud_id: str, local_id: int, *, commit, **kwargs,
) -> bool:
    """Store the post-push baseline after copying cloud-only image edits into
    the local rows (so the baseline never moves past a stale local row), in
    ``commit`` with the row's state.

    Returns True when cloud edits were copied into a local row."""
    adopted: list[bool] = []
    _store_snapshot_then_commit(
        commit, client, cloud_id, **kwargs,
        before_store_images=lambda rows: adopted.append(bool(
            reconcile_cloud_photos(client, cloud_id, int(local_id), rows)
        )),
    )
    return any(adopted)


#: Whole-observation resolutions: presets of the one executor
#: (``resolve_conflict``). ``plan`` is the dialog's per-item plan.
RESOLUTION_PRESETS = ('keep_local', 'keep_cloud', 'merge', 'plan')


def _preset_field_choices(preset: str, local: dict, remote: dict, baseline_obs: dict | None) -> dict[str, str]:
    """The unit choices of a whole-observation preset.

    ``keep_cloud`` takes the cloud's every unit. ``keep_local`` and
    ``merge`` keep this device's value for every unit both sides changed
    and every local change; a change only the cloud made is not contested
    and is taken (minimal payloads, deletion item 11). With an unknown base
    every difference is contested, except an AI selection (or an assessment
    of the same identity) the local row lacks: the cloud's is taken rather
    than cleared.
    """
    choices: dict[str, str] = {}
    _classification, _review = resolution_classification(local, remote, baseline_obs, {})
    decided = classify_units(_classification.field_changes).decisions
    for unit, decision in decided.items():
        if preset == 'keep_cloud':
            choices[unit] = CHOICE_CLOUD
        elif decision == DECISION_APPLY_REMOTE:
            choices[unit] = CHOICE_CLOUD
        else:
            choices[unit] = CHOICE_LOCAL
    guess_fields = _classification.field_changes
    if 'species_guess' in set(guess_fields.get('conflict_fields') or ()) | set(
            guess_fields.get('local_only_fields') or ()) | set(guess_fields.get('remote_only_fields') or ()):
        # The guess is no unit (D0 §1.4), but a preset decides it too.
        only_cloud = 'species_guess' in set(guess_fields.get('remote_only_fields') or ()) and bool(baseline_obs)
        choices[GUESS_CHOICE] = CHOICE_CLOUD if preset == 'keep_cloud' or only_cloud else CHOICE_LOCAL
    if preset != 'keep_cloud' and not baseline_obs:
        identity_differs = BUNDLE_IDENTITY in decided
        for unit in (BUNDLE_AI_SELECTION, BUNDLE_ASSESSMENT):
            if unit not in decided or (unit == BUNDLE_ASSESSMENT and identity_differs):
                continue
            columns = unit_local_columns(unit)
            if not any(local.get(column) not in (None, '') for column in columns):
                choices[unit] = CHOICE_CLOUD
    return choices


def _resolution_start(local_id: int) -> SyncGuard:
    """The local state a resolution decides on, read before its media step;
    refused while an earlier save of the row is still outstanding."""
    if load_outstanding_save_attempt(int(local_id)) is not None:
        raise CloudSyncError(
            f'Observation {int(local_id)}: an earlier cloud save is still being settled; '
            f'sync once more, then reopen the conflict'
        )
    guard = read_guard(int(local_id))
    if guard is None:
        raise CloudSyncError(f'Local observation {local_id} not found')
    return guard


def _resolution_read(client, local_id: int, cloud_id: str | None) -> tuple[dict, str, dict]:
    """The local row, its linked cloud id and the resolution's read of the
    cloud row.

    An unlinked row is first linked to its own keyed copy (the one named, or
    found by its ``sync_key``). That link's judged row is then the read: the
    copy the user decided on, so a cloud change since it makes the save
    conflict instead of being overwritten unseen."""
    requested = str(cloud_id or '').strip()
    judged: dict = {}
    _link_sync_key_adoption_conflict(client, int(local_id), requested or None, judged_out=judged,
                                     find_by_key=not requested)
    local_obs = ObservationDB.get_observation(int(local_id))
    if not local_obs:
        raise CloudSyncError(f'Local observation {local_id} not found')
    linked = str(local_obs.get('cloud_id') or '').strip()
    if not linked:
        raise CloudSyncError(f'Observation {local_id} is not linked to Sporely Cloud')
    if requested and requested != linked:
        # A dialog opened for another binding (B2): never apply that row here.
        raise CloudSyncError(
            f'Observation {local_id} is now linked to cloud {linked}, not {requested}; reopen the conflict'
        )
    remote_obs = judged or client.get_observation(linked)
    if not remote_obs:
        raise CloudSyncError(f'Cloud observation {linked} not found')
    return dict(local_obs), linked, dict(remote_obs)


def _require_unedited_since_read(local_id: int, local_obs: dict, start: SyncGuard) -> None:
    """The local row a resolution decides on and its start guard are the
    same edit: a user edit between the two reads (for example a visibility
    change while the cloud row was fetched) refuses the resolution before
    any write."""
    if int(guard_from_row(local_obs).edit_seq) != int(start.edit_seq):
        raise CloudSyncError(
            f'Observation {int(local_id)} was edited on this device while the conflict was being '
            f'resolved; reopen the conflict'
        )


def _narrow_resolution_first(client, local_id: int, cloud_id: str, remote_obs: dict, choices: dict[str, str], *,
                             start: SyncGuard, automatic=frozenset()) -> tuple[dict, dict | None]:
    """A resolution's narrowing, before its media step (owner decision
    2026-12-17): ``(row, None)`` with the row the rest of the resolution is
    saved against, or ``(remote_obs, blocked result)`` for a quota refusal.
    Any other narrowing that did not land raises, so no media is written
    under the wider audience: ``ResolutionConflictError`` for a cloud
    change since the read, ``CloudSyncError`` otherwise."""
    narrowing = narrow_resolution_visibility(
        client, int(local_id), cloud_id, remote_obs, choices, automatic=automatic, start=start,
    )
    if narrowing.landed:
        if narrowing.outcome is not None:
            current = read_guard(int(local_id))
            if current is None or int(current.edit_seq) != int(start.edit_seq):
                # Edited while the narrowing was in flight: the media and
                # choices reviewed are no longer the user's (nothing more is
                # written; the landed narrowing stays).
                raise CloudSyncError(
                    f'Observation {int(local_id)} was edited on this device while the conflict was '
                    f'being resolved; reopen the conflict'
                )
        return narrowing.remote, None
    outcome = narrowing.outcome
    if outcome.detail == 'conflict':
        raise ResolutionConflictError(int(local_id), outcome.acknowledged_row)
    if outcome.detail in {'visibility_undecided', 'narrowing_not_automatic'}:
        raise CloudSyncError(
            f'Observation {int(local_id)}: this device keeps a narrower visibility than Sporely Cloud '
            f'that this resolution does not decide; choose the visibility first. Nothing was written.'
        )
    blocked = _resolution_blocked_result(int(local_id), cloud_id, outcome)
    if blocked is not None:
        return dict(remote_obs), blocked
    raise CloudSyncError(
        f'Observation {int(local_id)}: the narrower visibility has not reached Sporely Cloud yet '
        f'({outcome.detail or outcome.status}); nothing else was written. Sync once more, then '
        f'reopen the conflict.'
    )


@_as_explicit_resolution
def resolve_conflict(
    client: "SporelyCloudClient",
    local_id: int,
    preset: str,
    *,
    cloud_id: str | None = None,
    plan: dict | None = None,
    prepare_images_cb: PreparedImagesCallback | None = None,
    prior_result: dict | None = None,
    allow_delete: bool = False,
    progress_cb: ProgressCallback | None = None,
) -> dict:
    """Resolve one conflict: the one executor (sync-integrity audit §7.3, D3).

    Order: a visibility the resolution narrows is saved first, alone
    (``narrow_resolution_visibility``); only once it landed do the media
    operations run (they keep their retries). Then one ``save_observation``
    carries every other observation field decision (local choices sent,
    cloud choices applied from the acknowledged row), and its
    acknowledgement ends the review in one local transaction
    (``save_resolution``). A cloud change since the resolution's read
    raises ``ResolutionConflictError``: nothing more is written and the
    review stays open.

    Presets: ``keep_local`` (this device's fields and media), ``keep_cloud``
    (the cloud's fields and media; ``allow_delete`` removes local media the
    cloud lacks), ``merge`` (this device's fields, both sides' media) and
    ``plan`` (the dialog's per-item plan, ``resolve_conflict_plan``).
    """
    # S4: a child write left outstanding by an earlier sync is settled from
    # its record first; while one remains (uncertain, or under review now),
    # the legacy resolver does not start (every writer of a row refuses
    # while its operation is outstanding).
    _settle_child_ops_before_resolution(client, int(local_id))
    if preset == 'plan':
        return _resolve_conflict_plan(
            client, local_id, cloud_id=cloud_id, plan=plan,
            prepare_images_cb=prepare_images_cb, prior_result=prior_result,
        )
    if preset not in RESOLUTION_PRESETS:
        raise CloudSyncError(f'Unknown conflict resolution {preset!r}')
    with _plans_in_progress_lock:
        if int(local_id) in _plans_in_progress:
            raise CloudSyncError(
                f'Observation {int(local_id)} is already being resolved; wait for it, then reopen the conflict'
            )
        _plans_in_progress.add(int(local_id))
    try:
        # A preset decides every photo of the observation.
        with resolution_scope(local_id), resolution_photos(
                [row['id'] for row in ImageDB.get_images_for_observation(int(local_id))]):
            return _resolve_conflict_preset(
                client, local_id, preset, cloud_id=cloud_id, prepare_images_cb=prepare_images_cb,
                allow_delete=allow_delete, progress_cb=progress_cb,
            )
    finally:
        with _plans_in_progress_lock:
            _plans_in_progress.discard(int(local_id))


def _settle_child_ops_before_resolution(client, local_id: int) -> None:
    conn = get_connection()
    try:
        row = conn.execute('SELECT cloud_id FROM observations WHERE id = ?', (int(local_id),)).fetchone()
        outstanding = observation_sync_state.observation_child_ops(conn.cursor(), int(local_id))
        conn.commit()
    finally:
        conn.close()
    if not outstanding or row is None or not str(row[0] or '').strip():
        return
    held = settle_child_ops(client, int(local_id), str(row[0]).strip())
    conn = get_connection()
    try:
        left = observation_sync_state.observation_child_ops(conn.cursor(), int(local_id))
        conn.commit()
    finally:
        conn.close()
    if left:
        raise CloudSyncError(
            f'Observation {int(local_id)}: an earlier photo write is unsettled '
            f'({"; ".join(held) or ", ".join(str(r["unit_key"]) for r in left if r)}); sync again, then reopen the conflict'
        )


def _resolve_conflict_preset(client, local_id, preset, *, cloud_id, prepare_images_cb, allow_delete,
                             progress_cb) -> dict:
    local_obs, resolved_cloud_id, remote_obs = _resolution_read(client, int(local_id), cloud_id)
    start = _resolution_start(int(local_id))
    _require_unedited_since_read(int(local_id), local_obs, start)
    baseline_obs = _parse_cloud_observation_snapshot(
        _load_cloud_observation_snapshot(resolved_cloud_id)
    ).get('observation') or None
    choices = _preset_field_choices(preset, local_obs, remote_obs, baseline_obs)
    # A narrower visibility lands first, alone (owner decision 2026-12-17):
    # no media of this resolution is written under the wider audience.
    remote_obs, narrowing_blocked = _narrow_resolution_first(
        client, int(local_id), resolved_cloud_id, remote_obs, choices, start=start,
    )
    if narrowing_blocked is not None:
        narrowing_blocked['warnings'] = []
        return narrowing_blocked

    remote_images_raw = _pull_remote_images_for_sync(client, resolved_cloud_id) or []
    _record_remote_image_tombstones(
        remote_images_raw, local_observation_id=int(local_id), cloud_observation_id=resolved_cloud_id,
    )
    remote_images = [
        dict(row or {}) for row in remote_images_raw
        if should_pull_cloud_image_to_desktop(row) and not str(row.get('deleted_at') or '').strip()
    ]
    # The owner chose: unlinked children link to their own keyed cloud rows
    # first, so the media step works on verified ids.
    _link_reviewed_child_key_pairs(client, int(local_id), resolved_cloud_id, remote_images=remote_images_raw)
    warnings: list[str] = []
    snapshot: dict = {}
    if preset == 'keep_cloud':
        warnings.extend(_apply_remote_images_to_local(
            client, int(local_id), remote_images, allow_delete=allow_delete,
        ))
        remote_measurements = _pull_remote_measurements_for_images(
            client, [str(row.get('id') or '').strip() for row in remote_images if str(row.get('id') or '').strip()],
        )
        measurement_result = _import_remote_measurements_for_observation(
            client, int(local_id), resolved_cloud_id,
            remote_images=remote_images, remote_measurements=remote_measurements,
            materialize_remote_images=True, overwrite_conflicts=True,
        )
        warnings.extend(str(item) for item in (measurement_result.get('warnings') or []))
        if measurement_result.get('failed'):
            raise CloudSyncError(f'Could not apply all Sporely Cloud measurements for observation {local_id}')
        snapshot = {'remote_images': remote_images, 'remote_measurements': remote_measurements}
        settle_children = True
    else:
        if preset == 'merge':
            warnings.extend(_apply_remote_images_to_local(client, int(local_id), remote_images, allow_delete=False))
        _push_resolution_media(
            client, local_obs, resolved_cloud_id, remote_images_raw, preset=preset,
            prepare_images_cb=prepare_images_cb, progress_cb=progress_cb,
        )
        snapshot = {'before_store_images': lambda rows: reconcile_cloud_photos(
            client, resolved_cloud_id, int(local_id), rows,
        )}
        # Merge sends images (with a callback) but never measurements, so it
        # never settles child work: the next push sends what is left.
        settle_children = preset == 'keep_local' and prepare_images_cb is not None

    outcome = save_resolution(
        client, int(local_id), resolved_cloud_id, remote_obs, choices,
        resolution={'snapshot': snapshot, 'settle_children': settle_children}, start=start,
    )
    blocked = _resolution_blocked_result(int(local_id), resolved_cloud_id, outcome)
    if blocked is not None:
        blocked['warnings'] = warnings
        return blocked
    _refresh_local_cloud_media_signature(int(local_id))
    return {
        'local_id': int(local_id), 'cloud_id': resolved_cloud_id, 'warnings': warnings,
        'settled': outcome.resolved, 'save_status': outcome.status,
    }


def _push_resolution_media(
    client, local_obs: dict, cloud_id: str, remote_images_raw: list[dict], *, preset: str,
    prepare_images_cb, progress_cb,
) -> None:
    """The media step of ``keep_local`` and ``merge``: this device's images
    (with a preparation callback), and for ``keep_local`` its measurements
    and public spore mosaic."""
    local_id = int(local_obs['id'])
    should_push_images = prepare_images_cb is not None
    if preset == 'keep_local':
        stored_signature = _load_local_cloud_media_signature(local_id)
        current_signature = _local_cloud_media_signature(local_id)
        local_media_changed = bool(
            stored_signature and current_signature
            and not _local_media_signatures_match(stored_signature, current_signature)
        )
        if not local_media_changed:
            _store_local_media_signature_if_equivalent(local_id, stored_signature, current_signature)
        if should_push_images:
            stored_snapshot = _load_cloud_observation_snapshot(cloud_id)
            if stored_snapshot:
                baseline_images = [
                    dict(row or {})
                    for row in (_parse_cloud_observation_snapshot(stored_snapshot).get('images') or [])
                ]
                remote_images = [
                    dict(row or {}) for row in remote_images_raw
                    if should_pull_cloud_image_to_desktop(row) and not str(row.get('deleted_at') or '').strip()
                ]
                remote_image_changes = _analyze_image_changes(
                    [_remote_image_payload(img) for img in remote_images],
                    baseline_images,
                    ignored_keys=_deleted_remote_image_identity_keys(remote_images_raw),
                )
                should_push_images = bool(
                    local_media_changed
                    or remote_image_changes.get('added_keys')
                    or remote_image_changes.get('removed_keys')
                    or remote_image_changes.get('metadata_changed_keys')
                )
    if should_push_images:
        # Keep local chose this device's copy of every photo (S4 bridge
        # until S5's token): each is written whole; merge chooses none.
        chosen = [row['id'] for row in ImageDB.get_images_for_observation(local_id)] \
            if preset == 'keep_local' else []
        with local_metadata_chosen(chosen):
            images_ok = _push_images_for_observation(
                client, local_obs, cloud_id,
                prepare_images_cb=prepare_images_cb, progress_cb=progress_cb,
                progress_state={'done': 0, 'total': 0}, observation_index=1, observation_total=1,
            )
        if not images_ok:
            mark_observation_dirty(local_id)
            raise CloudSyncError(f'Could not fully upload images for observation {local_id}')
    if preset != 'keep_local':
        return
    _push_measurements_for_observation(client, local_id, chosen_local=True)
    try:
        _push_spore_mosaic_for_observation(client, local_id, cloud_id)
    except Exception as exc:
        if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
            raise
        print(
            f'[cloud_sync] Mosaic push errored while keeping local observation {local_id}: {exc}',
            flush=True,
        )


def _format_recomputed_spore_statistics(observation_id: int) -> str | None:
    stats = MeasurementDB.get_statistics_for_observation(
        int(observation_id), measurement_category='spores'
    )
    if not stats:
        return None
    text = (
        f"Spores: ({stats['length_min']:.1f}-){stats['length_p5']:.1f}-"
        f"{stats['length_p95']:.1f}(-{stats['length_max']:.1f}) um"
    )
    if stats.get('width_mean', 0) > 0:
        text += (
            f" x ({stats['width_min']:.1f}-){stats['width_p5']:.1f}-"
            f"{stats['width_p95']:.1f}(-{stats['width_max']:.1f}) um"
            f", Q = ({stats['ratio_min']:.1f}-){stats['ratio_p5']:.1f}-"
            f"{stats['ratio_p95']:.1f}(-{stats['ratio_max']:.1f})"
            f", Qm = {stats['ratio_mean']:.1f}"
        )
    return text + f", n = {stats['count']}"


# ── Per-item conflict plan — helpers ──────────────────────────────────────────


def _capture_local_presentation(rows: list[dict]) -> dict[int, dict]:
    """Snapshot ``gallery_rotation`` and ``sort_order`` per local image id."""
    capture: dict[int, dict] = {}
    for row in rows or []:
        rid = _safe_int(row.get('id'))
        if rid <= 0:
            continue
        capture[rid] = {
            'gallery_rotation': row.get('gallery_rotation'),
            'sort_order': row.get('sort_order'),
        }
    return capture


def _restore_local_presentation(
    captured: dict[int, dict],
    *,
    matched_local_ids: set[int],
) -> list[dict]:
    """Restore captured rotation/sort_order for matched images and verify.

    A3: presentation is no longer silently swallowed.  Each attempted write
    is followed by a read-back that verifies the row now has the intended
    ``gallery_rotation`` and ``sort_order``.  Per-row status is returned so
    the resolver can surface it in the operation log.
    """
    statuses: list[dict] = []
    for local_id in matched_local_ids:
        snapshot = captured.get(int(local_id))
        if not snapshot:
            continue
        expected_rotation = snapshot.get('gallery_rotation')
        expected_order = snapshot.get('sort_order')
        error_message: str | None = None
        try:
            ImageDB.update_image(
                int(local_id),
                gallery_rotation=expected_rotation,
                sort_order=expected_order,
                sync_owned=True,
            )
        except Exception as exc:
            error_message = f'update_image failed: {exc}'
        try:
            current_rows = ImageDB.get_images_for_observation(int(local_id))
        except Exception as exc:
            current_rows = []
            error_message = error_message or f'read-back failed: {exc}'
        current = next(
            (row for row in current_rows if _safe_int(row.get('id')) == int(local_id)),
            None,
        )
        status = 'failed'
        if error_message is None and current is not None:
            actual_rotation = current.get('gallery_rotation')
            actual_order = current.get('sort_order')
            already = (
                actual_rotation == expected_rotation and actual_order == expected_order
            )
            status = 'completed' if already else 'failed'
            if status == 'failed':
                error_message = (
                    f'presentation drift after restore: expected rotation={expected_rotation!r} '
                    f'order={expected_order!r}, got rotation={actual_rotation!r} '
                    f'order={actual_order!r}'
                )
        statuses.append({
            'op': 'restore_presentation',
            'local_id': int(local_id),
            'status': status,
            'expected': {'gallery_rotation': expected_rotation, 'sort_order': expected_order},
            'error': error_message,
        })
    return statuses


def _assign_downloaded_image_order(
    *,
    local_id: int,
    downloaded_cloud_ids: set[str],
    captured_before: dict[int, dict],
) -> list[dict]:
    """Give newly-downloaded cloud-only images deterministic non-colliding order.

    Returns per-row status entries so the resolver can surface completed vs
    failed presentation policy in the plan operation log.
    """
    statuses: list[dict] = []
    if not downloaded_cloud_ids:
        return statuses
    try:
        current_rows = ImageDB.get_images_for_observation(int(local_id))
    except Exception as exc:
        return [{
            'op': 'assign_downloaded_order',
            'status': 'failed',
            'cloud_ids': sorted(downloaded_cloud_ids),
            'error': f'read images failed: {exc}',
        }]
    new_rows = [
        row for row in current_rows
        if str(row.get('cloud_id') or '').strip() in downloaded_cloud_ids
        and _safe_int(row.get('id')) not in captured_before
    ]
    if not new_rows:
        return statuses
    existing_orders = [_safe_int(v.get('sort_order')) for v in captured_before.values()]
    base = (max(existing_orders) + 1) if existing_orders else 1
    for offset, row in enumerate(
        sorted(new_rows, key=lambda r: str(r.get('cloud_id') or ''))
    ):
        expected_order = base + offset
        row_local_id = _safe_int(row.get('id'))
        error_message: str | None = None
        try:
            ImageDB.update_image(int(row_local_id), sort_order=expected_order, sync_owned=True)
        except Exception as exc:
            error_message = f'update_image failed: {exc}'
        try:
            after_rows = ImageDB.get_images_for_observation(int(local_id))
        except Exception as exc:
            after_rows = []
            error_message = error_message or f'read-back failed: {exc}'
        current = next(
            (r for r in after_rows if _safe_int(r.get('id')) == row_local_id),
            None,
        )
        status = 'failed'
        if error_message is None and current is not None:
            status = 'completed' if _safe_int(current.get('sort_order')) == expected_order else 'failed'
            if status == 'failed':
                error_message = (
                    f'assigned order drift: expected {expected_order}, '
                    f'got {current.get("sort_order")!r}'
                )
        statuses.append({
            'op': 'assign_downloaded_order',
            'local_id': row_local_id,
            'cloud_id': str(row.get('cloud_id') or '').strip(),
            'expected_sort_order': expected_order,
            'status': status,
            'error': error_message,
        })
    return statuses


def _paired_remote_row(local_row: dict, remote_rows: list[dict]) -> dict:
    """The cloud row a local row pairs with: by its ``cloud_id``, else by ``sync_key``."""
    cloud_id = str((local_row or {}).get('cloud_id') or '').strip()
    sync_key = _normalize_sync_key_value((local_row or {}).get('sync_key'))
    for row in remote_rows or []:
        if cloud_id and str(row.get('id') or '').strip() == cloud_id:
            return row
    for row in remote_rows or []:
        if sync_key and _normalize_sync_key_value(row.get('sync_key')) == sync_key:
            return row
    return {}


def resolve_conflict_plan(
    client: "SporelyCloudClient",
    local_id: int,
    *,
    cloud_id: str | None = None,
    plan: dict | None = None,
    prepare_images_cb: PreparedImagesCallback | None = None,
    prior_result: dict | None = None,
) -> dict:
    """The dialog's per-item plan: the ``plan`` preset of ``resolve_conflict``."""
    return resolve_conflict(
        client, local_id, 'plan', cloud_id=cloud_id, plan=plan,
        prepare_images_cb=prepare_images_cb, prior_result=prior_result,
    )


def _resolve_conflict_plan(
    client: "SporelyCloudClient",
    local_id: int,
    *,
    cloud_id: str | None = None,
    plan: dict | None = None,
    prepare_images_cb: PreparedImagesCallback | None = None,
    prior_result: dict | None = None,
) -> dict:
    """Apply one explicit, non-destructive per-item conflict plan.

    Turn-A execution order:

    1. Refetch local and cloud state.
    2. Validate identity (belt-and-braces of UI-side detection).
    3. Verify the reviewed plan against the fresh state (drift check).
    4. Build an explicit per-(kind, side, choice) operation list.
    5. Capture local presentation state so cloud metadata cannot silently
       overwrite ``gallery_rotation`` / ``sort_order`` on matched images.
    6. Save a visibility the plan narrows first, alone (it must land
       before any media is written under the wider audience); then execute
       every media operation exactly once (the other field items are
       decisions of the final save, not writes).
    7. Restore presentation for matched images; assign deterministic order to
       downloaded cloud-only images.
    8. Recompute spore statistics from the *final* measurement set, preserving
       cloud value when recomputation legitimately yields nothing.
    9. Finalize: one ``save_observation`` with every field choice; its
       acknowledged row is the baseline (D3), committed with the review's end.
    """
    selected_plan = dict(plan or {})
    if selected_plan.get('allow_media_deletion'):
        raise CloudSyncError('Conflict plans cannot authorize media deletion')
    # Before any local or cloud write, the adoption link included.
    _validate_plan_field_items(selected_plan.get('items') or [])

    with _plans_in_progress_lock:
        if int(local_id) in _plans_in_progress:
            raise CloudSyncError(
                f'Observation {int(local_id)} is already being resolved; wait for it, then reopen the conflict'
            )
        _plans_in_progress.add(int(local_id))
    # The user's plan runs as the user's resolution; the gate's automatic
    # plan does not (the review rule).
    # It decides only the reviews its comparison showed (the plan baseline's
    # ``review_units``); one opened since stays open (the review rule).
    shown_units = (selected_plan.get('baseline') or {}).get('review_units') \
        if isinstance(selected_plan.get('baseline'), dict) else None
    # (By id, as the comparison read them: a review re-recorded since is not
    # the one shown.)
    shown_ids = (selected_plan.get('baseline') or {}).get('review_ids') \
        if isinstance(selected_plan.get('baseline'), dict) else None
    scope = outside_resolution_scope() if selected_plan.get('automatic_plan') \
        else resolution_scope(local_id, shown=shown_ids, known_units=shown_units, admit_narrowing=any(
            isinstance(item, dict) and item.get('kind') == 'field' and item.get('field') == 'visibility'
            for item in (selected_plan.get('items') or [])))
    # (The photos whose device metadata the user chose: nothing of the
    # cloud's is kept or adopted for them.)
    chosen_local = local_metadata_chosen(() if selected_plan.get('automatic_plan') else (
        _safe_int(item.get('local_id')) for item in (selected_plan.get('items') or [])
        if isinstance(item, dict) and item.get('kind') == 'image_metadata' and item.get('choice') == 'local'
        and not item.get('automatic')
    ))
    # (The photos the user decided, either side: only their post-push apply
    # runs with the resolution's authority.)
    decided_photos = resolution_photos(() if selected_plan.get('automatic_plan') else (
        _safe_int(item.get('local_id')) for item in (selected_plan.get('items') or [])
        if isinstance(item, dict) and item.get('kind') == 'image_metadata' and not item.get('automatic')
    ))
    # One scope for the adoption link and the plan: the link too decides
    # only what the comparison showed.
    try:
        scope.__enter__()
    except BaseException:
        with _plans_in_progress_lock:
            _plans_in_progress.discard(int(local_id))
        raise
    try:
        adoption_status = _link_sync_key_adoption_conflict(client, int(local_id), cloud_id)
        if adoption_status is not None:
            _plan_adoption_links[int(local_id)] = adoption_status.cloud_id
        try:
            with chosen_local, decided_photos:
                return _resolve_conflict_plan_linked(
                    client, local_id, cloud_id, selected_plan, prior_result, prepare_images_cb,
                )
        except PartialConflictPlanError:
            raise
        except CloudSyncError:
            if adoption_status is not None and not _plan_wrote_anything.get(int(local_id)):
                _revert_sync_key_adoption_link(int(local_id), adoption_status)
            raise
    finally:
        scope.__exit__(None, None, None)
        _plan_wrote_anything.pop(int(local_id), None)
        _plan_adoption_links.pop(int(local_id), None)
        with _plans_in_progress_lock:
            _plans_in_progress.discard(int(local_id))


# Set by a conflict plan's first write; a failure before it undoes the
# adoption link the plan made (B2).
_plan_wrote_anything: dict[int, bool] = {}
# The cloud id this plan linked an unlinked row to (its own adoption link):
# the one link the plan's verification accepts as no drift.
_plan_adoption_links: dict[int, str] = {}
# One plan per observation at a time: a second one is refused before it
# reads or links anything (its per-observation state is not shared).
_plans_in_progress: set[int] = set()
_plans_in_progress_lock = threading.Lock()


def _statistics_reviewed_now(local_id: int) -> bool:
    conn = get_connection()
    try:
        units = automatic_review_units(conn.cursor(), int(local_id))
    finally:
        conn.close()
    return 'spore_statistics' in units or observation_sync_state.covers_children(units)


def _resolve_conflict_plan_linked(client, local_id, cloud_id, selected_plan, prior_result, prepare_images_cb):
    local_obs = ObservationDB.get_observation(int(local_id))
    if not local_obs:
        raise CloudSyncError(f'Local observation {local_id} not found')
    resolved_cloud_id = str(cloud_id or local_obs.get('cloud_id') or '').strip()
    if not resolved_cloud_id:
        raise CloudSyncError(f'Observation {local_id} is not linked to Sporely Cloud')

    items = [dict(item or {}) for item in (selected_plan.get('items') or [])]
    baseline = selected_plan.get('baseline')
    # A1: item-level plans MUST carry a reviewed baseline (the whole-observation
    # presets of resolve_conflict take none).
    _validate_plan_baseline_shape(baseline)
    baseline = dict(baseline)
    # The reviews the user saw when the comparison was read: a review opened
    # after it is no part of this resolution and stays open (review rule).
    known_reviews = baseline.get('review_units')

    # ── B2: partial-retry — carry forward completed operations ─────────────
    completed_prior_ops: list[dict] = []
    completed_prior_keys: set = set()
    if isinstance(prior_result, dict):
        for op in prior_result.get('operations') or []:
            if isinstance(op, dict) and op.get('status') in {
                'completed', 'verification_pending'
            }:
                completed_prior_ops.append(dict(op))
                completed_prior_keys |= _plan_dispatch_keys(op)

    # Before any write: no save of this row may be outstanding, and the
    # local state the plan decides on is captured (D3: an edit made during
    # the media step is never decided by this plan).
    plan_start = _resolution_start(int(local_id))
    _require_unedited_since_read(int(local_id), local_obs, plan_start)

    # ── Step 1: refetch current state ─────────────────────────────────────────
    remote_obs = client.get_observation(resolved_cloud_id)
    remote_images = [
        dict(row or {})
        for row in (_pull_remote_images_for_sync(client, resolved_cloud_id) or [])
        if not str((row or {}).get('deleted_at') or '').strip()
        and should_pull_cloud_image_to_desktop(row)
    ]
    remote_measurements = _pull_remote_measurements_for_images(
        client,
        [
            str(row.get('id') or '').strip()
            for row in remote_images
            if str(row.get('id') or '').strip()
        ],
    )
    current_local_images = ImageDB.get_images_for_observation(int(local_id))
    current_local_measurements = MeasurementDB.get_measurements_for_observation(int(local_id))
    # A sync-key link this plan committed on an earlier, partial attempt is
    # compared as reviewed (unlinked); content and parents are compared as is.
    reviewed_local_images, reviewed_local_measurements = _as_reviewed_local_rows(
        baseline,
        local_images=current_local_images,
        local_measurements=current_local_measurements,
        remote_images=remote_images,
        remote_measurements=remote_measurements,
        prior_result=prior_result if isinstance(prior_result, dict) else None,
    )

    # ── Step 2: identity validation ───────────────────────────────────────────
    _validate_plan_identity_state(
        local_images=reviewed_local_images,
        remote_images=remote_images,
        local_measurements=reviewed_local_measurements,
        remote_measurements=remote_measurements,
        items=items,
    )

    # ── Step 2b: retry rebasing ──────────────────────────────────────────────
    # Turn-B fix 1: expected-effect-aware rebasing.  If we were handed a
    # ``prior_result`` from an earlier PartialConflictPlanError, verify each
    # completed op's ``expected_after`` against the current state, ensure that
    # every UNRELATED record still matches the original baseline, then replace
    # the baseline with a fresh one so the drift check for the remaining
    # (pending/failed) ops runs against the rebased state.
    verified_completed_ops: list[dict] = []
    if isinstance(prior_result, dict) and prior_result.get('operations'):
        baseline, rebased_keys, verified_completed_ops = _verify_completed_ops_and_rebase(
            prior_result, baseline,
            local_obs=local_obs, remote_obs=remote_obs,
            local_images=reviewed_local_images, remote_images=remote_images,
            local_measurements=reviewed_local_measurements,
            remote_measurements=remote_measurements,
        )
        # Expand the completed keys to include plan-dispatch variants.
        for op in prior_result.get('operations') or []:
            if isinstance(op, dict) and op.get('status') in {
                'completed', 'verification_pending'
            }:
                completed_prior_keys |= _plan_dispatch_keys(op)
        completed_prior_keys |= rebased_keys

    # ── Step 3: drift validation against (possibly rebased) baseline ─────────
    # The local row as the detail fingerprinted it (its location precision
    # guarded against the cloud's and the baseline's), never the stored one.
    _verify_plan_baseline(
        baseline,
        items,
        local_obs=_guard_local_location_precision(
            local_obs,
            _baseline_observation_compare_payload(
                _parse_cloud_observation_snapshot(_load_cloud_observation_snapshot(resolved_cloud_id))
                .get('observation') or {}),
            remote_obs,
        ),
        remote_obs=remote_obs,
        local_images=reviewed_local_images,
        remote_images=remote_images,
        local_measurements=reviewed_local_measurements,
        remote_measurements=remote_measurements,
        adopted_cloud_id=_plan_adoption_links.get(int(local_id)),
    )
    if selected_plan.get('require_identical'):
        # The acknowledgement of identical copies: any child added, removed
        # or changed since the detail is drift, never acknowledged unseen.
        from utils.cloud_sync_impl.conflict_plan import (
            _conflict_plan_local_image_fingerprint as _local_image_fp,
            _conflict_plan_remote_image_fingerprint as _remote_image_fp,
            _conflict_plan_local_measurement_fingerprint as _local_measurement_fp,
            _conflict_plan_remote_measurement_fingerprint as _remote_measurement_fp,
        )

        def _unchanged_rows(rows, expected, fingerprint, _kind):
            # The drift rule: exactly the rows the detail fingerprinted.
            return _compare.unchanged(
                sorted(json.dumps(row, sort_keys=True, default=str) for row in expected or []),
                sorted(json.dumps(fingerprint(row), sort_keys=True, default=str) for row in rows or []))

        from utils.cloud_sync_impl.conflict_plan import (
            _conflict_plan_local_observation_fingerprint as _local_obs_fp,
            _conflict_plan_remote_observation_fingerprint as _remote_obs_fp,
        )
        raw_expected = baseline.get('local_observation_raw')
        def _obs_differs(current, expected):
            return not _compare.unchanged(expected, current)

        if _obs_differs(_remote_obs_fp(remote_obs), baseline.get('remote_observation')) or (
                _obs_differs(_local_obs_fp(local_obs), raw_expected) if raw_expected is not None
                else (_obs_differs(_local_obs_fp(_guard_local_location_precision(local_obs, remote_obs)),
                                   baseline.get('local_observation'))
                      and _obs_differs(_local_obs_fp(local_obs), baseline.get('local_observation')))):
            # (The stored row, not only its precision-guarded view: a
            # precision changed since the detail is drift.)
            raise CloudSyncError(_plan_drift_message())
        if not (_unchanged_rows(reviewed_local_images, baseline.get('local_images'), _local_image_fp, _compare.PHOTO)
                and _unchanged_rows(remote_images, baseline.get('remote_images'), _remote_image_fp, _compare.PHOTO)
                and _unchanged_rows(reviewed_local_measurements, baseline.get('local_measurements'), _local_measurement_fp,
                          _compare.MEASUREMENT)
                and _unchanged_rows(remote_measurements, baseline.get('remote_measurements'), _remote_measurement_fp,
                          _compare.MEASUREMENT)):
            raise CloudSyncError(_plan_drift_message())

    # Validation is done: from here on the plan writes (B2: a failure no
    # longer undoes the adoption link; the judged baseline stays with it).
    _plan_wrote_anything[int(local_id)] = True

    # ── Step 3b: link the reviewed sync-key pairs ────────────────────────────
    # Review pairs an unlinked child with the cloud row carrying its own key.
    # The owner's choice for that pair runs on the verified cloud_id path, so
    # the reviewed pair is linked locally first (parent-checked, no cloud write).
    if any(item.get('kind') in {'image', 'image_metadata', 'measurement'} for item in items) \
            and _plan_children_reviewed(int(local_id)):
        # The review rule before the first child write: a review of the
        # children opened since the comparison stops the plan.
        raise CloudSyncError(_plan_drift_message())
    reviewed_pairs = {
        (
            'images' if item.get('kind') in {'image', 'image_metadata'} else 'spore_measurements',
            _safe_int(item.get('local_id')),
            str(item.get('cloud_id') or '').strip(),
        )
        for item in items
        if item.get('kind') in {'image', 'image_metadata', 'measurement'}
        and _safe_int(item.get('local_id')) > 0
        and str(item.get('cloud_id') or '').strip()
    }
    if reviewed_pairs:
        key_links = link_reviewed_key_pairs(
            int(local_id), resolved_cloud_id,
            remote_images=remote_images, remote_measurements=remote_measurements,
            pairs=reviewed_pairs,
        )
        if any(key_links.values()):
            current_local_images = ImageDB.get_images_for_observation(int(local_id))
            current_local_measurements = MeasurementDB.get_measurements_for_observation(int(local_id))
        # Every reviewed pair must now be one linked pair; otherwise no choice
        # could be applied to it, so nothing runs (never a silent no-op).
        linked_now = {
            ('images', _safe_int(row.get('id')), str(row.get('cloud_id') or '').strip())
            for row in current_local_images
        } | {
            ('spore_measurements', _safe_int(row.get('id')), str(row.get('cloud_id') or '').strip())
            for row in current_local_measurements
        }
        unlinked_pairs = sorted(reviewed_pairs - linked_now)
        if unlinked_pairs:
            raise CloudSyncError(
                'Identity conflict: reviewed rows are not paired '
                f'({", ".join(f"{t} {lid} / cloud {cid}" for t, lid, cid in unlinked_pairs)}). '
                'Refresh the comparison and try again.'
            )

    # ── Step 4: build the explicit operation list ─────────────────────────────
    ops = [
        op for op in _build_plan_operations(items)
        if not _op_already_completed(op, completed_prior_keys)
    ]

    # ── Step 5: capture local presentation state ──────────────────────────────
    presentation_before = _capture_local_presentation(current_local_images)

    # ── Step 6: execute operations, in a stable order ─────────────────────────
    # Retry carries verified completed prior ops forward as ``already_complete``
    # entries so the return value reports the full history.
    executed: list[dict] = list(verified_completed_ops) if verified_completed_ops else list(completed_prior_ops)
    matched_image_local_ids: set[int] = set()

    def _partial_error(message: str, failing: dict | None = None,
                       cause: Exception | None = None) -> PartialConflictPlanError:
        pending = list(executed)
        if failing is not None:
            pending.append({
                **failing,
                'status': 'failed',
                'error': str(cause) if cause else message,
            })
        err = PartialConflictPlanError(
            message,
            partial_result={
                'local_id': int(local_id),
                'cloud_id': resolved_cloud_id,
                'plan_applied': False,
                'operations': pending,
            },
        )
        if cause is not None:
            err.__cause__ = cause
        return err

    # Fields: the plan's observation field choices are decisions, not
    # writes. They travel together in the one save at the end (D3, audit
    # §7.3), after every media operation: local choices are sent, cloud
    # choices are applied locally from the acknowledged row. The exception
    # is a narrower visibility, saved alone before the media step.
    def _children_still_decidable() -> None:
        # The review rule at each child write (round 10): a review of the
        # children opened since this plan started (any, for the gate's
        # automatic plan) stops it before the write; it is retried after
        # the user decides.
        if _plan_children_reviewed(int(local_id)):
            raise _partial_error(
                'A review of this observation\'s photos or measurements opened; reopen the conflict',
                failing={'op': 'children_reviewed'},
            )

    field_choices = _plan_field_choices(ops)
    automatic_units = {
        unit for unit in (
            field_unit(str(item.get('field') or '').strip())
            for item in items if item.get('kind') == 'field' and item.get('automatic')
        ) if unit
    }
    # Units the user chose on their own dialog row (an assessment or country
    # chosen apart from its taxon or point is the user's, never overridden).
    shown_units = {
        unit for unit in (
            field_unit(str(item.get('field') or '').strip())
            for item in items if item.get('kind') == 'field' and not item.get('automatic')
        ) if unit
    }
    # A narrower visibility lands first, alone, before any media operation
    # (owner decision 2026-12-17); the final save is versioned at the row it
    # returned.
    remote_before_narrowing = dict(remote_obs or {})
    remote_obs, narrowing_blocked = _narrow_resolution_first(
        client, int(local_id), resolved_cloud_id, remote_before_narrowing, field_choices,
        start=plan_start, automatic=automatic_units,
    )
    if narrowing_blocked is not None:
        return narrowing_blocked
    if remote_obs.get('row_version') != remote_before_narrowing.get('row_version'):
        # A retry of a partial plan verifies this effect instead of reading
        # the narrowed audience as cloud drift.
        executed.append({
            'op': 'narrow_visibility', 'status': 'completed',
            'expected_after': {'kind': 'visibility', 'visibility': remote_obs.get('visibility')},
        })

    # Image: import from cloud (materialize) + apply metadata from cloud
    remote_ids_to_import = {
        str(op.get('cloud_id') or '')
        for op in ops
        if op.get('op') == 'import_image' and str(op.get('cloud_id') or '')
    }
    remote_ids_metadata_only = {
        str(op.get('cloud_id') or '')
        for op in ops
        if op.get('op') == 'apply_image_metadata' and str(op.get('cloud_id') or '')
    }
    combined_remote_ids = remote_ids_to_import | remote_ids_metadata_only
    if combined_remote_ids:
        try:
            _apply_remote_images_to_local(
                client,
                int(local_id),
                [row for row in remote_images if str(row.get('id') or '') in combined_remote_ids],
                allow_delete=False,
                materialize_remote_images=True,
            )
        except Exception as exc:
            raise _partial_error(
                f'Could not apply cloud images to local: {exc}',
                failing={'op': 'apply_or_import_image',
                         'cloud_ids': sorted(combined_remote_ids)},
                cause=exc,
            )
        try:
            local_after = ImageDB.get_images_for_observation(int(local_id))
            local_by_cloud = {
                str(r.get('cloud_id') or '').strip(): r for r in local_after
                if str(r.get('cloud_id') or '').strip()
            }
            remote_by_cloud_after = {
                str(row.get('id') or '').strip(): row for row in remote_images
                if str(row.get('id') or '').strip()
            }
            for cid in sorted(combined_remote_ids):
                local_link = local_by_cloud.get(cid) or {}
                remote_row = remote_by_cloud_after.get(cid) or {}
                op_kind = ('import_image' if cid in remote_ids_to_import
                           else 'apply_image_metadata')
                executed.append({
                    'op': op_kind,
                    'cloud_id': cid,
                    'local_id': _safe_int(local_link.get('id')) or None,
                    'status': 'completed',
                    'stable_identity': {'cloud_id': cid,
                                        'local_id': _safe_int(local_link.get('id')) or None},
                    'expected_after': {
                        'kind': 'image',
                        'material_local': _material_image_expected_state(
                            local_link, side='local'
                        ),
                        'material_remote': _material_image_expected_state(
                            remote_row, side='remote'
                        ),
                    },
                })
        except Exception as exc:
            remote_by_cloud_after = {
                str(row.get('id') or '').strip(): row for row in remote_images
                if str(row.get('id') or '').strip()
            }
            for cid in sorted(combined_remote_ids):
                remote_row = remote_by_cloud_after.get(cid) or {}
                op_kind = ('import_image' if cid in remote_ids_to_import
                           else 'apply_image_metadata')
                executed.append({
                    'op': op_kind,
                    'cloud_id': cid,
                    'status': 'verification_pending',
                    'write_attempted': True,
                    'stable_identity': {'cloud_id': cid},
                    'intended_after': _intended_after_image_from_remote(remote_row),
                })
            raise _partial_error(
                f'Cloud→local image apply succeeded but verification read failed: {exc}',
                failing=None, cause=exc,
            )

    # Track matched image local ids for later presentation restore.
    # Matched = the local id appears in an image_metadata op (this attempt) OR
    # was touched by an already-verified image op from a prior attempt.  Even
    # if the underlying apply is not re-run this attempt, presentation restore
    # is a nonblocking write that MUST still be re-attempted so a failed
    # presentation from the prior attempt is retried.
    for op in ops:
        if op.get('op') in {'apply_image_metadata', 'push_image_metadata'}:
            lid = _safe_int(op.get('local_id'))
            if lid:
                matched_image_local_ids.add(lid)
    for op in verified_completed_ops or []:
        if op.get('op') in {'apply_image_metadata', 'push_image_metadata'}:
            lid = _safe_int(op.get('local_id'))
            if lid:
                matched_image_local_ids.add(lid)

    # Image: upload
    local_image_ids_to_push = {
        _safe_int(op.get('local_id'))
        for op in ops
        if op.get('op') == 'push_image' and _safe_int(op.get('local_id')) > 0
    }
    if local_image_ids_to_push and prepare_images_cb is None:
        raise CloudSyncError('Selected local images require the desktop image preparer')
    if local_image_ids_to_push:
        _children_still_decidable()
        try:
            refreshed_local = ObservationDB.get_observation(int(local_id)) or local_obs
            pushed_ok = _push_images_for_observation(
                client,
                refreshed_local,
                resolved_cloud_id,
                prepare_images_cb=prepare_images_cb,
                include_image_ids=local_image_ids_to_push,
            )
        except Exception as exc:
            raise _partial_error(
                f'Could not upload all selected local images: {exc}',
                failing={'op': 'push_image', 'local_ids': sorted(local_image_ids_to_push)},
                cause=exc,
            )
        if not pushed_ok:
            raise _partial_error(
                'Could not upload all selected local images',
                failing={'op': 'push_image', 'local_ids': sorted(local_image_ids_to_push)},
            )
        # Reread both sides.  If the verification read-back fails after the
        # write succeeded, emit ``verification_pending`` ops so retry can
        # discover the created rows via stable identity without re-dispatch.
        try:
            local_after_push = ImageDB.get_images_for_observation(int(local_id))
            by_local_id = {_safe_int(r.get('id')): r for r in local_after_push
                           if _safe_int(r.get('id'))}
            remote_after_push = [
                dict(row or {})
                for row in (_pull_remote_images_for_sync(client, resolved_cloud_id) or [])
                if not str((row or {}).get('deleted_at') or '').strip()
                and should_pull_cloud_image_to_desktop(row)
            ]
            for lid in sorted(local_image_ids_to_push):
                local_row = by_local_id.get(int(lid)) or {}
                cid_after = str(local_row.get('cloud_id') or '').strip() or None
                remote_row = _paired_remote_row(local_row, remote_after_push)
                executed.append({
                    'op': 'push_image', 'local_id': lid,
                    'cloud_id': cid_after,
                    'status': 'completed',
                    'stable_identity': {'local_id': lid, 'cloud_id': cid_after},
                    'expected_after': {
                        'kind': 'image',
                        'material_local': _material_image_expected_state(
                            local_row, side='local'
                        ),
                        'material_remote': _material_image_expected_state(
                            remote_row, side='remote'
                        ),
                    },
                })
        except Exception as exc:
            # Cloud write succeeded but verification fetch failed.  Capture
            # intended_after from the local rows we tried to push, then raise
            # a partial error so the caller can retry safely.
            best_local_rows = {_safe_int(r.get('id')): r
                               for r in current_local_images
                               if _safe_int(r.get('id'))}
            for lid in sorted(local_image_ids_to_push):
                source = best_local_rows.get(int(lid)) or {}
                cid = str(source.get('cloud_id') or '').strip() or None
                executed.append({
                    'op': 'push_image', 'local_id': lid,
                    'cloud_id': cid,
                    'status': 'verification_pending',
                    'write_attempted': True,
                    'stable_identity': {'local_id': lid, 'cloud_id': cid},
                    'intended_after': _intended_after_image_from_local(source),
                })
            raise _partial_error(
                f'Push succeeded but verification fetch failed: {exc}',
                failing=None, cause=exc,
            )

    # Image metadata: local → cloud.  Only when the user chose 'local'.
    local_metadata_image_ids_to_push = {
        _safe_int(op.get('local_id'))
        for op in ops
        if op.get('op') == 'push_image_metadata' and _safe_int(op.get('local_id')) > 0
    }
    if local_metadata_image_ids_to_push and prepare_images_cb is None:
        raise CloudSyncError('Selected local images require the desktop image preparer')
    if local_metadata_image_ids_to_push:
        _children_still_decidable()
        try:
            refreshed_local = ObservationDB.get_observation(int(local_id)) or local_obs
            pushed_ok = _push_images_for_observation(
                client,
                refreshed_local,
                resolved_cloud_id,
                prepare_images_cb=prepare_images_cb,
                include_image_ids=local_metadata_image_ids_to_push,
            )
        except Exception as exc:
            raise _partial_error(
                f'Could not push local image metadata: {exc}',
                failing={'op': 'push_image_metadata',
                         'local_ids': sorted(local_metadata_image_ids_to_push)},
                cause=exc,
            )
        if not pushed_ok:
            raise _partial_error(
                'Could not push local image metadata',
                failing={'op': 'push_image_metadata',
                         'local_ids': sorted(local_metadata_image_ids_to_push)},
            )
        try:
            local_after_meta = ImageDB.get_images_for_observation(int(local_id))
            by_local_id_meta = {_safe_int(r.get('id')): r for r in local_after_meta
                                if _safe_int(r.get('id'))}
            remote_after_meta = [
                dict(row or {})
                for row in (_pull_remote_images_for_sync(client, resolved_cloud_id) or [])
                if not str((row or {}).get('deleted_at') or '').strip()
                and should_pull_cloud_image_to_desktop(row)
            ]
            for lid in sorted(local_metadata_image_ids_to_push):
                local_row = by_local_id_meta.get(int(lid)) or {}
                cid_after = str(local_row.get('cloud_id') or '').strip() or None
                remote_row = _paired_remote_row(local_row, remote_after_meta)
                executed.append({
                    'op': 'push_image_metadata', 'local_id': lid,
                    'cloud_id': cid_after,
                    'status': 'completed',
                    'stable_identity': {'local_id': lid, 'cloud_id': cid_after},
                    'expected_after': {
                        'kind': 'image',
                        'material_local': _material_image_expected_state(
                            local_row, side='local'
                        ),
                        'material_remote': _material_image_expected_state(
                            remote_row, side='remote'
                        ),
                    },
                })
        except Exception as exc:
            best_local_rows = {_safe_int(r.get('id')): r for r in current_local_images
                               if _safe_int(r.get('id'))}
            for lid in sorted(local_metadata_image_ids_to_push):
                source = best_local_rows.get(int(lid)) or {}
                cid = str(source.get('cloud_id') or '').strip() or None
                executed.append({
                    'op': 'push_image_metadata', 'local_id': lid,
                    'cloud_id': cid,
                    'status': 'verification_pending',
                    'write_attempted': True,
                    'stable_identity': {'local_id': lid, 'cloud_id': cid},
                    'intended_after': _intended_after_image_from_local(source),
                })
            raise _partial_error(
                f'Metadata push succeeded but verification fetch failed: {exc}',
                failing=None, cause=exc,
            )

    # Measurement: cloud → local (matched with choice=cloud, or cloud_only+download)
    remote_measurement_ids_to_apply = {
        str(op.get('cloud_id') or '')
        for op in ops
        if op.get('op') == 'import_measurement' and str(op.get('cloud_id') or '')
    }
    if remote_measurement_ids_to_apply:
        _children_still_decidable()
        try:
            result = _import_remote_measurements_for_observation(
                client,
                int(local_id),
                resolved_cloud_id,
                remote_images=remote_images,
                remote_measurements=[
                    row for row in remote_measurements
                    if str(row.get('id') or '') in remote_measurement_ids_to_apply
                ],
                materialize_remote_images=True,
                overwrite_conflicts=True,
            )
        except Exception as exc:
            raise _partial_error(
                f'Could not apply selected cloud measurements: {exc}',
                failing={'op': 'import_measurement',
                         'cloud_ids': sorted(remote_measurement_ids_to_apply)},
                cause=exc,
            )
        if result.get('failed'):
            raise _partial_error(
                'Could not apply selected cloud measurements',
                failing={'op': 'import_measurement',
                         'cloud_ids': sorted(remote_measurement_ids_to_apply)},
            )
        try:
            local_after_import = MeasurementDB.get_measurements_for_observation(int(local_id))
            by_cloud_id_import = {
                str(r.get('cloud_id') or '').strip(): r for r in local_after_import
                if str(r.get('cloud_id') or '').strip()
            }
            remote_by_cloud_import = {
                str(r.get('id') or '').strip(): r for r in remote_measurements
                if str(r.get('id') or '').strip()
            }
            for cid in sorted(remote_measurement_ids_to_apply):
                local_row = by_cloud_id_import.get(cid) or {}
                remote_row = remote_by_cloud_import.get(cid) or {}
                executed.append({
                    'op': 'import_measurement', 'cloud_id': cid,
                    'local_id': _safe_int(local_row.get('id')) or None,
                    'status': 'completed',
                    'stable_identity': {'cloud_id': cid,
                                        'local_id': _safe_int(local_row.get('id')) or None},
                    'expected_after': {
                        'kind': 'measurement',
                        'material_local': _material_measurement_expected_state(
                            local_row, side='local'
                        ),
                        'material_remote': _material_measurement_expected_state(
                            remote_row, side='remote'
                        ),
                    },
                })
        except Exception as exc:
            remote_by_cloud_import = {
                str(r.get('id') or '').strip(): r for r in remote_measurements
                if str(r.get('id') or '').strip()
            }
            for cid in sorted(remote_measurement_ids_to_apply):
                remote_row = remote_by_cloud_import.get(cid) or {}
                executed.append({
                    'op': 'import_measurement', 'cloud_id': cid,
                    'status': 'verification_pending',
                    'write_attempted': True,
                    'stable_identity': {'cloud_id': cid},
                    'intended_after': _intended_after_measurement_from_remote(remote_row),
                })
            raise _partial_error(
                f'Measurement import succeeded but verification read failed: {exc}',
                failing=None, cause=exc,
            )

    # Measurement: local → cloud.  Only ids explicitly marked as push_measurement.
    local_measurement_ids_to_push = {
        _safe_int(op.get('local_id'))
        for op in ops
        if op.get('op') == 'push_measurement' and _safe_int(op.get('local_id')) > 0
    }
    if local_measurement_ids_to_push:
        _children_still_decidable()
        try:
            _push_measurements_for_observation(
                client,
                int(local_id),
                measurement_ids=local_measurement_ids_to_push,
                chosen_local=True,
            )
        except Exception as exc:
            raise _partial_error(
                f'Could not push local measurements: {exc}',
                failing={'op': 'push_measurement',
                         'local_ids': sorted(local_measurement_ids_to_push)},
                cause=exc,
            )
        try:
            local_after_meas_push = MeasurementDB.get_measurements_for_observation(int(local_id))
            by_local_id_mp = {_safe_int(r.get('id')): r for r in local_after_meas_push
                              if _safe_int(r.get('id'))}
            remote_after_meas_push = _pull_remote_measurements_for_images(
                client,
                [str(row.get('id') or '').strip() for row in remote_images
                 if str(row.get('id') or '').strip()],
            )
            for lid in sorted(local_measurement_ids_to_push):
                local_row = by_local_id_mp.get(int(lid)) or {}
                cid_after = str(local_row.get('cloud_id') or '').strip() or None
                remote_row = _paired_remote_row(local_row, remote_after_meas_push)
                executed.append({
                    'op': 'push_measurement', 'local_id': lid,
                    'cloud_id': cid_after,
                    'status': 'completed',
                    'stable_identity': {'local_id': lid, 'cloud_id': cid_after},
                    'expected_after': {
                        'kind': 'measurement',
                        'material_local': _material_measurement_expected_state(
                            local_row, side='local'
                        ),
                        'material_remote': _material_measurement_expected_state(
                            remote_row, side='remote'
                        ),
                    },
                })
        except Exception as exc:
            best_local_rows = {_safe_int(r.get('id')): r
                               for r in current_local_measurements
                               if _safe_int(r.get('id'))}
            for lid in sorted(local_measurement_ids_to_push):
                source = best_local_rows.get(int(lid)) or {}
                cid = str(source.get('cloud_id') or '').strip() or None
                executed.append({
                    'op': 'push_measurement', 'local_id': lid,
                    'cloud_id': cid,
                    'status': 'verification_pending',
                    'write_attempted': True,
                    'stable_identity': {'local_id': lid, 'cloud_id': cid},
                    'intended_after': _intended_after_measurement_from_local(source),
                })
            raise _partial_error(
                f'Measurement push succeeded but verification fetch failed: {exc}',
                failing=None, cause=exc,
            )

    # keep-asymmetric ops are recorded here; B4 turns them into a durable
    # accepted-asymmetry baseline that _store_remote_snapshot preserves.
    for op in ops:
        if op.get('op') in {'keep_asymmetric_image', 'keep_asymmetric_measurement'}:
            recorded = dict(op)
            recorded['status'] = 'completed'
            executed.append(recorded)

    # ── Step 7: restore presentation on matched images ────────────────────────
    presentation_statuses = _restore_local_presentation(
        presentation_before, matched_local_ids=matched_image_local_ids
    )
    presentation_statuses.extend(_assign_downloaded_image_order(
        local_id=int(local_id),
        downloaded_cloud_ids=remote_ids_to_import,
        captured_before=presentation_before,
    ))
    executed.extend(presentation_statuses)
    presentation_warnings = [
        status for status in presentation_statuses if status.get('status') != 'completed'
    ]

    # ── Step 8: derived statistics ────────────────────────────────────────────
    split_measurement_sets = any(
        op.get('op') in {'keep_asymmetric_measurement'} for op in ops
    )
    statistics_expected = bool(
        MeasurementDB.get_measurements_for_observation(int(local_id))
    )
    if (
        selected_plan.get('derived_statistics') == 'recompute_from_measurements'
        and not split_measurement_sets
    ):
        try:
            if _statistics_reviewed_now(int(local_id)):
                # The review rule: a statistics review this plan may not
                # decide (any, for the gate's plan; a fresh one for the
                # user's) leaves the stored text alone.
                raise _partial_error(
                    'The spore statistics came under review; reopen the conflict',
                    failing={'op': 'recompute_spore_statistics'},
                )
            recomputed = _format_recomputed_spore_statistics(int(local_id))
        except Exception as exc:
            raise _partial_error(
                f'Could not recompute spore statistics: {exc}',
                failing={'op': 'recompute_spore_statistics'}, cause=exc,
            )
        if recomputed is None or not str(recomputed).strip():
            if statistics_expected:
                raise _partial_error(
                    'Could not recompute spore statistics from the selected measurements',
                    failing={'op': 'recompute_spore_statistics'},
                )
            # No measurements: preserve the current cloud value.
            executed.append({'op': 'preserve_spore_statistics_no_measurements',
                             'status': 'completed'})
        else:
            try:
                ObservationDB.update_spore_statistics(int(local_id), recomputed, sync_owned=True)
            except Exception as exc:
                raise _partial_error(
                    f'Could not store recomputed spore statistics: {exc}',
                    failing={'op': 'recompute_spore_statistics'}, cause=exc,
                )
            # The recomputed value is a local choice of the one save below
            # (D0 §1.3: only a value recomputed from the desktop's own set).
            field_choices[field_unit('spore_statistics') or 'spore_statistics'] = CHOICE_LOCAL
            executed.append({'op': 'recompute_spore_statistics', 'status': 'saved_with_fields'})

    # ── Step 9: build accepted-asymmetry entries from the plan ────────────────
    # Reread current local rows so freshly-created cloud IDs (from upload) or
    # freshly-linked local rows (from download) are visible for reconciliation.
    reconciled_local_images = ImageDB.get_images_for_observation(int(local_id))
    reconciled_local_measurements = MeasurementDB.get_measurements_for_observation(int(local_id))
    reconciled_remote_images = [
        dict(row or {})
        for row in (_pull_remote_images_for_sync(client, resolved_cloud_id) or [])
        if not str((row or {}).get('deleted_at') or '').strip()
        and should_pull_cloud_image_to_desktop(row)
    ]
    reconciled_remote_measurements = _pull_remote_measurements_for_images(
        client,
        [str(row.get('id') or '').strip()
         for row in reconciled_remote_images if str(row.get('id') or '').strip()],
    )
    if selected_plan.get('require_identical'):
        # The acknowledgement baselines what it read here: that must still be
        # what the detail showed (a child added since is never baselined unseen).
        # (Local children are held by the edit guards of the save.) The
        # observation row is read again after the children too: the no-write
        # acknowledgement must not baseline a row that changed meanwhile.
        if not (_unchanged_rows(reconciled_remote_images, baseline.get('remote_images'), _remote_image_fp, _compare.PHOTO)
                and _unchanged_rows(reconciled_remote_measurements, baseline.get('remote_measurements'),
                          _remote_measurement_fp, _compare.MEASUREMENT)) \
                or _obs_differs(_remote_obs_fp(client.get_observation(resolved_cloud_id)),
                                baseline.get('remote_observation')):
            raise CloudSyncError(_plan_drift_message())
    # Counterparts pair by a local cloud_id link or a shared sync_key, never
    # by a cloud desktop_id.
    keyed_local_image_ids, matched_cloud_image_ids = _counterpart_ids(
        reconciled_local_images, reconciled_remote_images,
    )
    matched_local_image_ids_now = matched_image_local_ids | keyed_local_image_ids
    matched_local_measurement_ids_now, matched_cloud_measurement_ids = _counterpart_ids(
        reconciled_local_measurements, reconciled_remote_measurements,
    )
    new_asymmetry = _build_accepted_asymmetry_from_plan(
        items,
        local_images=reconciled_local_images,
        remote_images=reconciled_remote_images,
        local_measurements=reconciled_local_measurements,
        remote_measurements=reconciled_remote_measurements,
    )
    previous_snapshot = _parse_cloud_observation_snapshot(
        _load_cloud_observation_snapshot(resolved_cloud_id)
    )
    prev_asymmetry = previous_snapshot.get('accepted_asymmetry')
    merged_asymmetry = _reconcile_accepted_asymmetry(
        prev_asymmetry, new_asymmetry,
        plan_items=items,
        current_local_images=reconciled_local_images,
        current_remote_images=reconciled_remote_images,
        current_local_measurements=reconciled_local_measurements,
        current_remote_measurements=reconciled_remote_measurements,
        matched_local_image_ids=matched_local_image_ids_now,
        matched_cloud_image_ids=matched_cloud_image_ids,
        matched_local_measurement_ids=matched_local_measurement_ids_now,
        matched_cloud_measurement_ids=matched_cloud_measurement_ids,
    )

    # ── Step 9b: public spore mosaic for a reviewed measurement upload ────────
    # Restore the observation-wide mosaic step that normal push_all and the
    # keep_local preset of resolve_conflict already run after a
    # measurement push. ``executed`` also carries forward verified prior
    # push_measurement completions (status 'already_complete') from a partial
    # retry, so a retry that only had mosaic work outstanding still runs it —
    # checking just this call's ``ops`` would lose that upload on retry.
    pushed_measurement_this_plan = any(
        op.get('op') == 'push_measurement' and op.get('status') in {
            'completed', 'already_complete',
        }
        for op in executed
    )
    # Conservative mixed-asymmetry guard: the mosaic helper selects an
    # observation-wide set of cloud-linked eligible measurements
    # (_push_spore_mosaic_for_observation, ~23044-23078), so any retained
    # measurement OR image asymmetry — new, carried from a prior plan, or
    # inherited from a previous snapshot — means the local render-relevant
    # state cannot be proven equal to the cloud-approved set. This skips
    # mosaic work for every kind of retained asymmetry (including image-only
    # asymmetry unrelated to spore geometry, e.g. a kept-local field photo);
    # distinguishing microscope-relevant asymmetry from harmless asymmetry is
    # deferred to a later stage.
    mosaic_asymmetry_present = bool(
        merged_asymmetry.get('local_only_images')
        or merged_asymmetry.get('cloud_only_images')
        or merged_asymmetry.get('local_only_measurements')
        or merged_asymmetry.get('cloud_only_measurements')
    )
    # ``merged_asymmetry`` only records *accepted* keep-local/keep-cloud
    # entries. A genuine two-sided ("both changed") matched measurement or
    # image-render difference that this plan's automatic items left for
    # manual review never becomes an accepted-asymmetry entry, yet still
    # means the local render-relevant state is not proven to match the
    # cloud-approved set. Guard against that separately.
    if not mosaic_asymmetry_present:
        mosaic_asymmetry_present = _mosaic_render_state_unverified(
            local_images=reconciled_local_images,
            remote_images=reconciled_remote_images,
            local_measurements=reconciled_local_measurements,
            remote_measurements=reconciled_remote_measurements,
        )
    if pushed_measurement_this_plan and mosaic_asymmetry_present:
        executed.append({'op': 'push_spore_mosaic', 'status': 'skipped_asymmetry'})
    elif pushed_measurement_this_plan:
        try:
            mosaic_status = _push_spore_mosaic_for_observation(
                client, int(local_id), resolved_cloud_id,
            )
        except Exception as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise _partial_error(
                    f'Could not push spore mosaic: {exc}',
                    failing={'op': 'push_spore_mosaic'}, cause=exc,
                )
            print(
                f'[cloud_sync] Mosaic push errored while resolving conflict for '
                f'observation {int(local_id)}: {exc}',
                flush=True,
            )
            # Non-'completed'/'verification_pending' status: this is a
            # best-effort side effect, not part of the retry-verified op
            # vocabulary that _verify_completed_ops_and_rebase understands.
            executed.append({'op': 'push_spore_mosaic', 'status': 'best_effort_failed',
                             'error': str(exc)})
        else:
            executed.append({'op': 'push_spore_mosaic', 'status': 'best_effort_completed',
                             'mosaic_status': mosaic_status})

    # ── Step 10: finalize in order — snapshot → signature → stamp ─────────────
    # A linked image without a baseline row that still differs and that this
    # plan made no choice for (an automatic plan beside manual work) stays
    # undecided: it gets no baseline row and the observation stays in review.
    decided_image_cloud_ids = {
        str(item.get('cloud_id') or '').strip()
        for item in items if item.get('kind') == 'image_metadata'
    }
    undecided_image_cloud_ids = _linked_no_baseline_image_conflicts(
        int(local_id),
        reconciled_remote_images,
        _parse_cloud_observation_snapshot(
            _load_cloud_observation_snapshot(resolved_cloud_id)
        ).get('images') or [],
    ) - decided_image_cloud_ids
    # The one save (D3, audit §7.3): every observation field choice of the
    # plan, at the version this resolution read. Its acknowledged row is the
    # baseline, with the child rows read above, in the transaction that ends
    # the review (or leaves open undecided images and unchosen conflicts).
    # No read after the write (deletion item 12).
    try:
        save_outcome = save_resolution(
            client, int(local_id), resolved_cloud_id, dict(remote_obs or {}), field_choices,
            start=plan_start,
            automatic=automatic_units,
            shown=shown_units,
            review_after={'images'} if undecided_image_cloud_ids else set(),
            resolution={'known_reviews': known_reviews, 'snapshot': {
                'remote_images': reconciled_remote_images,
                'remote_measurements': reconciled_remote_measurements,
                'accepted_asymmetry': merged_asymmetry,
                'withhold_image_ids': undecided_image_cloud_ids,
                'before_store_images': lambda rows: reconcile_cloud_photos(
                    client, resolved_cloud_id, int(local_id), rows,
                ),
            }},
        )
        blocked = _resolution_blocked_result(int(local_id), resolved_cloud_id, save_outcome)
    except ResolutionConflictError:
        raise
    except Exception as exc:
        if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
            raise
        raise _partial_error(
            f'Could not save the observation fields or store their snapshot: {exc}',
            failing={'op': 'save_observation', 'units': sorted(field_choices)}, cause=exc,
        )
    if blocked is not None:
        return blocked
    _refresh_local_cloud_media_signature(int(local_id))

    return {
        'local_id': int(local_id),
        'cloud_id': resolved_cloud_id,
        'plan_applied': True,
        # False when the save is still pending (an edit made during the plan,
        # an answer still to settle): the next sync reads the row again.
        'settled': save_outcome.resolved,
        'save_status': save_outcome.status,
        'media_deleted': False,
        'operations': executed,
        'presentation_warnings': presentation_warnings,
        'accepted_asymmetry': merged_asymmetry,
    }


def _plan_field_choices(ops: list[dict]) -> dict[str, str]:
    """The plan's observation field items as unit choices (``pull_field`` is
    the cloud's value, ``push_field`` this device's). A unit is chosen whole:
    the plan validation refuses members of one unit on different sides."""
    choices: dict[str, str] = {}
    for op in ops:
        name = str(op.get('field') or '').strip()
        if op.get('op') not in {'pull_field', 'push_field'} or not name:
            continue
        side = CHOICE_CLOUD if op['op'] == 'pull_field' else CHOICE_LOCAL
        if name == 'species_guess':
            # The independent guess (no save input until C3 derives it).
            choices[GUESS_CHOICE] = side
            continue
        unit = field_unit(name)
        if unit is None:
            continue
        choices[unit] = side
    return choices


def _resolution_blocked_result(local_id: int, cloud_id: str, outcome: SaveOutcome) -> dict | None:
    """The result of a resolution whose save did not land: a privacy quota
    refusal blocks the row as before; any other failure is raised."""
    if outcome.status in {'acknowledged', 'nothing_to_send', 'pending'}:
        return None
    if outcome.status == 'paused':
        raise CloudSyncError(
            'The Sporely Cloud save limit was reached; the conflict stays open. Try again later.'
        )
    error = outcome.error
    if error is not None and is_privacy_slot_limit_error(error):
        blocked_reason = _set_observation_privacy_blocked(int(local_id), str(error))
        return {
            'local_id': int(local_id),
            'cloud_id': None,
            'blocked': True,
            'blocked_reason': blocked_reason,
            'raw_error': str(error),
        }
    raise CloudSyncError(
        f'Could not save observation {int(local_id)} to Sporely Cloud: {outcome.detail or outcome.status}'
    )


def _get_keyring_module():
    try:
        import keyring  # type: ignore

        return keyring
    except Exception:
        return None


def load_saved_cloud_password() -> tuple[str, str | None, bool]:
    settings = get_app_settings()
    email = str(settings.get('cloud_user_email') or '').strip()
    keyring = _get_keyring_module()
    if keyring is None:
        return email, None, False
    try:
        password = keyring.get_password(_CLOUD_KEYRING_SERVICE, _CLOUD_KEYRING_ACCOUNT)
        if password is None and not using_isolated_profile():
            password = keyring.get_password(_CLOUD_LEGACY_KEYRING_SERVICE, _CLOUD_KEYRING_ACCOUNT)
    except Exception:
        return email, None, False
    return email, password, True


def save_cloud_password(email: str, password: str) -> None:
    keyring = _get_keyring_module()
    if keyring is None:
        raise RuntimeError("Secure password storage is unavailable on this system.")
    try:
        keyring.set_password(_CLOUD_KEYRING_SERVICE, _CLOUD_KEYRING_ACCOUNT, password)
    except Exception as exc:
        raise RuntimeError(f"Could not securely save password: {exc}") from exc
    update_app_settings({'cloud_user_email': str(email or '').strip()})


def clear_saved_cloud_password() -> list[str]:
    keyring = _get_keyring_module()
    if keyring is None:
        return []
    from utils.keyring_cleanup import delete_password_entries

    return delete_password_entries(
        keyring,
        (
            (_CLOUD_KEYRING_SERVICE, _CLOUD_KEYRING_ACCOUNT),
            (_CLOUD_LEGACY_KEYRING_SERVICE, _CLOUD_KEYRING_ACCOUNT),
        ),
    )


def has_saved_cloud_password() -> bool:
    email, password, _ = load_saved_cloud_password()
    return bool(email and password)


@dataclass(frozen=True)
class CloudSignOutResult:
    """Outcome of :func:`sign_out_cloud_session`.

    ``status`` is one of:
    - ``'revoked'``: Supabase ended the session (or it had already ended);
    - ``'no_session'``: nothing was stored, nothing was sent;
    - ``'not_supported'``: an OAuth-server session, for which Supabase
      documents no per-session revocation call; the refresh token stays
      valid at Supabase until it expires or the grant is revoked;
    - ``'failed'``: the revocation could not be sent or was refused.
    Local credentials are cleared in every case.
    """

    status: str
    message: str = ''

    @property
    def revoked(self) -> bool:
        return self.status == 'revoked'


def _decode_jwt_session_id(access_token: str | None) -> str:
    token = str(access_token or '').strip()
    parts = token.split('.')
    if len(parts) < 2:
        return ''
    payload = parts[1]
    padding = '=' * (-len(payload) % 4)
    try:
        data = json.loads(base64.urlsafe_b64decode((payload + padding).encode('ascii')).decode('utf-8'))
    except Exception:
        return ''
    value = data.get('session_id') if isinstance(data, dict) else None
    return str(value or '').strip()


def _cloud_logout_session_already_ended(response) -> bool:
    """True for Supabase's structured ``session_not_found`` refusal."""
    status = int(getattr(response, 'status_code', 0) or 0)
    if status not in {403, 404}:
        return False
    try:
        body = response.json()
    except Exception:
        return False
    if not isinstance(body, dict):
        return False
    return 'session_not_found' in {
        str(body.get('error_code') or '').strip(),
        str(body.get('code') or '').strip(),
    }


def _send_cloud_logout(access_token: str):
    return _request_with_transient_retry(
        requests.request,
        'POST',
        f'{SUPABASE_URL}/auth/v1/logout?scope=local',
        headers={
            'apikey': SUPABASE_KEY,
            'Authorization': f'Bearer {access_token}',
            'Content-Type': 'application/json',
        },
        timeout=_SUPABASE_AUTH_TIMEOUT,
        allow_redirects=False,
    )


def _renew_access_token_for_sign_out(refresh_token: str) -> str:
    """Exchange the stored refresh token for an access token, without saving it."""
    with _CLOUD_REFRESH_LOCK:  # never spend the refresh token beside a loader
        return str(SporelyCloudClient.refresh_login(refresh_token).access_token or '').strip()


@dataclass(frozen=True)
class CloudSignOutSession:
    """The stored session as it was when sign-out began (local state is already cleared)."""

    access_token: str | None = None
    refresh_token: str | None = None
    auth_method: str = ''

    def __repr__(self) -> str:  # never print tokens
        return f'CloudSignOutSession(auth_method={self.auth_method!r})'


def begin_cloud_sign_out() -> CloudSignOutSession:
    """Explicit sign-out, local half: take the stored session, then clear it.

    Local credentials (``SporelyCloudClient.clear_credentials``) are cleared
    before any network request, so a slow or unreachable Supabase never keeps
    this device signed in. Pass the returned session to
    :func:`revoke_cloud_sign_out_session` (it may run on a worker thread).
    """
    try:
        settings = get_app_settings()  # one snapshot for the method and the tokens
        session = CloudSignOutSession(
            access_token=str(settings.get('cloud_access_token') or '').strip() or None,
            refresh_token=str(settings.get('cloud_refresh_token') or '').strip() or None,
            auth_method=str(settings.get('cloud_auth_method') or '').strip(),
        )
    finally:
        SporelyCloudClient.clear_credentials()
    return session


def revoke_cloud_sign_out_session(session: CloudSignOutSession) -> CloudSignOutResult:
    """Explicit sign-out, remote half: end ``session`` at Supabase where possible.

    Password sessions are revoked with ``POST /auth/v1/logout?scope=local``,
    which ends only this device's session. The access token is used while it
    is unexpired; a missing or expired token, or one Supabase rejects with
    401, is renewed once with the refresh token and the logout retried. A
    token without a ``session_id`` claim is never sent, because Supabase then
    signs out every session of the account. Touches no stored settings.
    """
    access = session.access_token
    refresh = session.refresh_token
    if not access and not refresh:
        return CloudSignOutResult(status='no_session')
    if session.auth_method == 'oauth':
        return CloudSignOutResult(
            status='not_supported',
            message='Sporely Cloud has no supported call to end this sign-in session remotely.',
        )
    message = ''
    renewed = False
    if (not access or _jwt_expires_soon(access, leeway_seconds=0)) and refresh:
        renewed = True
        try:
            access = _renew_access_token_for_sign_out(refresh)
        except Exception as exc:
            access = None
            message = f'Could not renew the session to end it ({type(exc).__name__}).'
    while True:
        if not access:
            return CloudSignOutResult(
                status='failed', message=message or 'No usable session token to end the session with.'
            )
        if not _decode_jwt_session_id(access):
            return CloudSignOutResult(
                status='failed',
                message='The stored session token has no session id; it was not ended remotely.',
            )
        try:
            response = _send_cloud_logout(access)
        except Exception as exc:
            return CloudSignOutResult(
                status='failed',
                message=f'Could not reach Sporely Cloud to end the session ({type(exc).__name__}).',
            )
        code = int(getattr(response, 'status_code', 0) or 0)
        if code in {200, 204} or _cloud_logout_session_already_ended(response):
            return CloudSignOutResult(status='revoked')
        if code == 401 and refresh and not renewed:
            renewed = True
            try:
                access = _renew_access_token_for_sign_out(refresh)
            except Exception as exc:
                access = None
                message = f'Could not renew the session to end it ({type(exc).__name__}).'
            continue
        return CloudSignOutResult(
            status='failed', message=f'Sporely Cloud did not confirm the sign-out (HTTP {code or "?"}).'
        )


def sign_out_cloud_session() -> CloudSignOutResult:
    """Explicit sign-out in one call: clear local credentials, then revoke.

    See :func:`begin_cloud_sign_out` and :func:`revoke_cloud_sign_out_session`;
    the desktop UI calls them separately so the local half is immediate.
    ``clear_credentials`` itself stays local-only for the account-reset path.
    """
    return revoke_cloud_sign_out_session(begin_cloud_sign_out())


class SporelyCloudClient(
    CloudSyncTransportMixin,
    CloudSyncPushIdentityMixin,
    CloudSyncObservationSaveMixin,
):
    """Thin wrapper around Supabase REST API."""

    # The send-once RPC methods (observation_save) build their own URL.
    _REST_BASE_URL = SUPABASE_URL
    _REST_TIMEOUT = _SUPABASE_REST_TIMEOUT

    def __init__(self, access_token: str, user_id: str, refresh_token: str | None = None):
        self.access_token = access_token
        self.user_id = user_id
        self.refresh_token = str(refresh_token or '').strip() or None
        self._s = requests.Session()
        self._media_worker: CloudflareMediaWorkerClient | None = None
        self._column_support_cache: dict[tuple[str, str], bool] = {}
        self._cloud_image_storage_key_cache: dict[str, str] = {}
        self._s.headers.update({
            'apikey': SUPABASE_KEY,
            'Authorization': f'Bearer {access_token}',
            'Content-Type': 'application/json',
            **sync_identity_headers(),
        })
        # First upload refusal (write stop or identity guard) of this client;
        # every later row write fails fast with it. See _raise_write_rejection.
        self._upload_refusal: CloudUploadRefusedError | None = None
        self._sync_identity_ready = False

    def _get_media_worker(self) -> CloudflareMediaWorkerClient:
        if self._media_worker is None:
            self._media_worker = CloudflareMediaWorkerClient.from_access_token(self.access_token)
            self._media_worker.account = str(self.user_id or '')
            self._media_worker.on_upgrade_required = self._latch_media_upload_refusal
            self._media_worker.before_write = self._check_upload_refusal
        return self._media_worker

    # ── Upload refusal and readiness ────────────────────────────────────

    def _latch_upload_refusal(self, hint: str, detail: str) -> CloudUploadRefusedError:
        """Record the first refusal; the run's upload phase stops on it."""
        error = CloudUploadRefusedError(
            f'Cloud refused uploads from this Sporely version ({hint}): {detail}',
            hint=hint,
        )
        if getattr(self, '_upload_refusal', None) is None:
            print(
                f'[cloud_sync] upload stopped: server/client mismatch hint={hint} '
                f'(rows stay dirty; downloads continue)',
                flush=True,
            )
            self._upload_refusal = error
        return error

    def _latch_media_upload_refusal(self, hint: str) -> None:
        self._latch_upload_refusal(hint, 'media worker answered 426')

    @property
    def upload_refusal(self) -> CloudUploadRefusedError | None:
        return getattr(self, '_upload_refusal', None)

    def _check_upload_refusal(self) -> None:
        refusal = getattr(self, '_upload_refusal', None)
        if refusal is not None:
            raise CloudUploadRefusedError(str(refusal), hint=refusal.hint)

    def _raise_write_rejection(self, label: str, resp) -> None:
        """Raise the typed error for a failed Data API write.

        ``P0001`` with a refusal hint stops the upload phase
        (:class:`CloudUploadRefusedError`); everything else is a plain
        :class:`CloudWriteRejectedError` carrying the PostgREST fields.
        """
        text = str(getattr(resp, 'text', '') or '')
        body: dict = {}
        try:
            parsed = resp.json()
            if isinstance(parsed, dict):
                body = parsed
        except Exception:
            body = {}
        code = str(body.get('code') or '').strip()
        hint = str(body.get('hint') or '').strip()
        message = str(body.get('message') or '').strip()
        if code == 'P0001' and hint in UPLOAD_REFUSAL_HINTS:
            raise self._latch_upload_refusal(hint, message or text)
        raise CloudWriteRejectedError(
            f'{label}: {text}',
            status_code=int(getattr(resp, 'status_code', 0) or 0),
            code=code,
            message=message,
            hint=hint,
        )

    def sync_identity_ready(self) -> bool:
        """Probe the cloud for the ``sync_key`` schema before uploading.

        ``False`` only when the server proves the column is missing ("cloud
        not ready"); any other failure raises. A positive answer is cached.
        """
        if getattr(self, '_sync_identity_ready', False):
            return True
        try:
            self._get('observations?select=sync_key&limit=0')
        except CloudSyncError as exc:
            if _MISSING_SYNC_KEY_COLUMN_PATTERN.search(str(exc or '').lower()):
                # Pull reads then skip the column instead of failing once each.
                self._sync_key_column_unsupported = True
                return False
            raise
        self._sync_identity_ready = True
        return True

    def _response_indicates_auth_error(self, response: requests.Response) -> bool:
        return _response_indicates_auth_error(response)

    def _adopt_session_from_values(
        self,
        access_token: str,
        user_id: str | None,
        refresh_token: str | None,
    ) -> None:
        """Copy a freshly-observed session onto this client in-memory.

        Kept small so both the "adopt from settings" and "adopt from
        refresh response" branches of :meth:`_refresh_session_if_possible`
        stay symmetric.
        """
        self.access_token = access_token
        self.user_id = (
            _decode_jwt_subject(access_token)
            or _normalize_cloud_user_id(user_id)
            or self.user_id
        )
        if refresh_token:
            self.refresh_token = refresh_token
        self._s.headers.update({'Authorization': f'Bearer {self.access_token}'})
        self._media_worker = None

    def _refresh_session_if_possible(self) -> bool:
        # Serialize every refresh attempt so concurrent clients cannot
        # race Supabase into rotating the same refresh token twice.
        with _CLOUD_REFRESH_LOCK:
            session_generation = _current_cloud_session_generation()
            settings_access, settings_user_id, settings_refresh = (
                _read_current_cloud_session_settings()
            )
            self_access = str(self.access_token or '').strip() or None

            # Account-safety guard: if the on-disk session belongs to a
            # *different* Sporely Cloud user than this client is bound
            # to, refuse to adopt or refresh with any of it.  A stale
            # worker must not authenticate as another account just
            # because settings rotated under it.
            if not _settings_session_is_compatible(
                self.user_id, settings_user_id, settings_access
            ):
                raise CloudSessionAccountMismatchError(
                    "Stored cloud session belongs to a different account "
                    "than this client instance; refusing to adopt or refresh."
                )

            # Signed out: the profile holds no session at all. A client
            # loaded from the stored session before the sign-out must not
            # bring its account back by refreshing (and saving) with its
            # in-memory refresh token. A fresh sign-in whose credentials
            # are not saved yet is not such a client.
            if (
                getattr(self, '_from_stored_session', False)
                and not settings_access
                and not settings_refresh
            ):
                return False

            # Fast path: another thread already rotated tokens while we
            # were waiting for the lock.  Adopt the newer access token
            # and skip the network round-trip entirely.
            if (
                settings_access
                and settings_access != self_access
                and not _jwt_expires_soon(settings_access)
            ):
                self._adopt_session_from_values(
                    settings_access, settings_user_id, settings_refresh
                )
                return True

            # Refresh path: prefer whichever refresh token settings has
            # right now over our in-memory copy.  The account-safety
            # guard above has already confirmed settings belongs to the
            # same user, so preferring the settings refresh token is
            # safe.
            candidate_refresh = settings_refresh or (
                str(self.refresh_token or '').strip() or None
            )
            if not candidate_refresh:
                return False

            try:
                refreshed = type(self).refresh_login(candidate_refresh)
            except CloudTemporarilyUnavailableError:
                raise
            except CloudReauthRequiredError:
                # Before treating the session as dead, re-read settings
                # one more time — another thread may have just rotated
                # the refresh token so ``candidate_refresh`` looks dead
                # to Supabase (reuse detection) even though the session
                # is fine.
                after_access, after_user_id, after_refresh = (
                    _read_current_cloud_session_settings()
                )
                # Re-apply the account guard to the fresh snapshot.  If
                # the user switched accounts while we were mid-refresh
                # we must not adopt or retry with the new account's
                # tokens.  Propagate the original reauth-required
                # signal so the caller can prompt sign-in.
                if not _settings_session_is_compatible(
                    self.user_id, after_user_id, after_access
                ):
                    raise
                if (
                    after_access
                    and after_access != settings_access
                    and not _jwt_expires_soon(after_access)
                ):
                    self._adopt_session_from_values(
                        after_access, after_user_id, after_refresh
                    )
                    return True
                if after_refresh and after_refresh != candidate_refresh:
                    # A newer refresh token appeared on disk after we
                    # snapshotted.  Retry once with it before giving up.
                    try:
                        refreshed = type(self).refresh_login(after_refresh)
                    except CloudTemporarilyUnavailableError:
                        raise
                    except CloudReauthRequiredError:
                        # The newer token is also dead — this session
                        # really does need sign-in.  Do NOT clear tokens
                        # here; the UI decides how to prompt the user.
                        raise
                    except CloudSyncError:
                        return False
                else:
                    raise
            except CloudSyncError:
                return False

            with _CLOUD_SESSION_WRITE_LOCK:
                if _current_cloud_session_generation() != session_generation:
                    # The stored session was written while the request was
                    # in flight. Never save the refreshed tokens over it:
                    # after a sign-out (no token) or a sign-in to another
                    # account (incompatible) this client stops; a newer
                    # session of the same account is adopted instead.
                    after_access, after_user_id, after_refresh = (
                        _read_current_cloud_session_settings()
                    )
                    if (
                        after_access
                        and _settings_session_is_compatible(
                            self.user_id, after_user_id, after_access
                        )
                        and not _jwt_expires_soon(after_access)
                    ):
                        self._adopt_session_from_values(
                            after_access, after_user_id, after_refresh
                        )
                        return True
                    return False
                self._adopt_session_from_values(
                    refreshed.access_token, refreshed.user_id, refreshed.refresh_token
                )
                try:
                    self.save_credentials()
                except Exception:
                    pass
            return True

    def _request_with_refresh(self, method: str, url: str, *, refresh_on_auth_error: bool = True, **kwargs):
        """A read, retried on transient failures. Writes never come here:
        they go through :meth:`_send_write` (one request per ticket)."""
        _require_read_request(method, url)
        if str(method).upper() == 'POST':
            kwargs.setdefault('allow_redirects', False)   # a read RPC is never re-sent elsewhere
        return _request_with_transient_retry(
            self._s.request,
            method,
            url,
            refresh_on_auth_error=refresh_on_auth_error,
            refresh_callback=self._refresh_session_if_possible if refresh_on_auth_error else None,
            **kwargs,
        )

    def _has_column(self, table_name: str, column_name: str) -> bool:
        cache_key = (str(table_name or '').strip(), str(column_name or '').strip())
        if not all(cache_key):
            return False
        if cache_key in self._column_support_cache:
            return self._column_support_cache[cache_key]
        try:
            self._get(f'{cache_key[0]}?select={cache_key[1]}&limit=1')
            supported = True
        except CloudSyncError as exc:
            text = str(exc or '').lower()
            if (
                ('column' in text and cache_key[1].lower() in text and 'does not exist' in text)
                or 'could not find the' in text
            ):
                supported = False
            else:
                raise
        self._column_support_cache[cache_key] = supported
        return supported

    def _observation_select_columns(self) -> str:
        """The observation read columns, with identity provenance unless absent.

        The cloud's `taxon_identity_*` columns come from sporely-web migration
        20260922120000. Selecting a column the server lacks fails the whole
        read, so `_read_observation_rows` drops them after the first such
        failure; without them `selected_sporely_taxon_id` alone still
        describes a bound identity.
        """
        columns = [_OBSERVATION_SELECT_COLUMNS]
        if not getattr(self, '_observation_identity_columns_unsupported', False):
            columns.extend(_OBSERVATION_IDENTITY_SELECT_COLUMNS)
        # Private location provenance (sporely-web migration 20261012105630),
        # read from the owner base table only, likewise dropped when absent.
        # Cloud-only bundle members ride in the same group: the migration's
        # CHECK constraint references them, so a target with the pair has them.
        if not getattr(self, '_observation_location_provenance_unsupported', False):
            columns.extend(LOCATION_PROVENANCE_READ_FIELDS)
        if not getattr(self, '_sync_key_column_unsupported', False):
            columns.append('sync_key')
        return _join_select_columns(*columns)

    def _read_observation_rows(self, read, path_for):
        """``read(path_for(select))``, retried without optional columns.

        No extra probe request: the normal read carries the columns, and only
        a server that rejects one optional group (identity provenance,
        location provenance, or ``sync_key`` on a server that is not ready)
        costs one retry per group, once per client.
        """
        return self._read_with_optional_columns(
            read, path_for, self._observation_select_columns,
            (
                ('_observation_identity_columns_unsupported', _MISSING_IDENTITY_COLUMN_PATTERN),
                ('_observation_location_provenance_unsupported', _MISSING_LOCATION_PROVENANCE_COLUMN_PATTERN),
                ('_sync_key_column_unsupported', _MISSING_SYNC_KEY_COLUMN_PATTERN),
            ),
        )

    def _observation_image_select_columns(self) -> str:
        """Image read columns, with ``ingest_method`` and ``sync_key`` unless absent."""
        columns = [_OBSERVATION_IMAGE_SELECT_COLUMNS]
        if not getattr(self, '_observation_image_ingest_method_unsupported', False):
            columns.append(INGEST_METHOD_FIELD)
        if not getattr(self, '_sync_key_column_unsupported', False):
            columns.append('sync_key')
        # S4: what pins the row a photo write expects (row_version, else updated_at).
        columns.append('updated_at')
        if not getattr(self, '_observation_image_row_version_unsupported', False):
            columns.append('row_version')
        return _join_select_columns(*columns)

    def _read_with_optional_columns(self, read, path_for, select_columns, optional_groups):
        """``read(path_for(select_columns()))``, dropping each absent optional group once."""
        while True:
            try:
                return read(path_for(select_columns()))
            except CloudSyncError as exc:
                # The error text echoes the request path (and so the select
                # list), so match the server's own phrasing about one of THESE
                # columns, not any "does not exist" sharing the message.
                text = str(exc or '').lower()
                for flag, pattern in optional_groups:
                    if not getattr(self, flag, False) and pattern.search(text):
                        setattr(self, flag, True)
                        break
                else:
                    raise

    def _read_observation_image_rows(self, read, path_for):
        """``read(path_for(select))``, retried without ``ingest_method`` / ``sync_key``.

        A server without the key schema ("cloud not ready") still serves
        pull; rows then carry no key.
        """
        return self._read_with_optional_columns(
            read, path_for, self._observation_image_select_columns,
            (
                ('_observation_image_ingest_method_unsupported', _MISSING_INGEST_METHOD_COLUMN_PATTERN),
                ('_sync_key_column_unsupported', _MISSING_SYNC_KEY_COLUMN_PATTERN),
                ('_observation_image_row_version_unsupported', _MISSING_ROW_VERSION_COLUMN_PATTERN),
            ),
        )

    def _spore_measurement_select_columns(self) -> str:
        """Measurement read columns, with ``sync_key`` and ``row_version``
        (what pins a measurement write, S4b) unless the server lacks them."""
        columns = [_SPORE_MEASUREMENT_SELECT_COLUMNS]
        if not getattr(self, '_sync_key_column_unsupported', False):
            columns.append('sync_key')
        if not getattr(self, '_spore_measurement_row_version_unsupported', False):
            columns.append('row_version')
        return _join_select_columns(*columns)

    def _read_spore_measurement_rows(self, read, path_for):
        """``read(path_for(select))``, retried without ``sync_key`` / ``row_version``."""
        return self._read_with_optional_columns(
            read, path_for, self._spore_measurement_select_columns,
            (('_sync_key_column_unsupported', _MISSING_SYNC_KEY_COLUMN_PATTERN),
             ('_spore_measurement_row_version_unsupported', _MISSING_ROW_VERSION_COLUMN_PATTERN)),
        )

    def _observation_supports_media_keys(self) -> bool:
        return self._has_column('observations', 'image_key') or self._has_column('observations', 'thumb_key')

    def _observation_images_support_ai_crop(self) -> bool:
        return self._has_column('observation_images', 'ai_crop_x1') or self._has_column('observation_images', 'ai_crop_source_w')

    def _observation_images_support_ai_crop_custom(self) -> bool:
        return self._has_column('observation_images', 'ai_crop_is_custom')

    def _observation_images_support_metadata_purpose(self) -> bool:
        """Whether the server has the owner-sync metadata-parent capability.

        sporely-web migration 20260925120000 adds
        `observation_images.metadata_purpose` together with the public-RPC
        predicates that keep owner-sync parents out of every public surface,
        so the column's presence is the signal that owner-sync parents are
        safe to create. See `_owner_sync_parents_supported`.
        """
        cached = getattr(self, '_metadata_purpose_supported', None)
        if cached is not None:
            return cached
        try:
            self._get(
                f'observation_images?user_id=eq.{self.user_id}'
                f'&select=metadata_purpose&limit=1'
            )
            supported = True
        except CloudSyncError as exc:
            text = str(exc or '').lower()
            if not (
                re.search(r"column \S*metadata_purpose does not exist", text)
                or re.search(r"could not find the '?metadata_purpose'? column", text)
            ):
                raise
            supported = False
        self._metadata_purpose_supported = supported
        return supported

    def fetch_image_metadata_purpose(self, cloud_image_id: str) -> str | None:
        """The stored `metadata_purpose` of one owned image row, or None."""
        rows = self._get(
            f'observation_images?id=eq.{cloud_image_id}&user_id=eq.{self.user_id}'
            f'&select=id,metadata_purpose'
        )
        return str((rows or [{}])[0].get('metadata_purpose') or '') or None if rows else None

    def _observation_images_support_upload_metadata(self) -> bool:
        return self._has_column('observation_images', 'upload_mode') or self._has_column('observation_images', 'stored_bytes')

    def _observation_images_support_storage_exif_safe(self) -> bool:
        return self._has_column('observation_images', 'storage_exif_safe')

    def _observation_images_support_original_storage_path(self) -> bool:
        return self._has_column('observation_images', 'original_storage_path')

    def _observation_images_support_sample_source(self) -> bool:
        """`sample_source` is added by the sporely-web Stage 2A migration.

        Older cloud deployments only have `sample_type`. When missing here,
        push drops `sample_source` from the payload so PostgREST doesn't
        return a schema-cache error, and legacy `sample_type='Spore_print'`
        stays on the payload so the value doesn't get silently dropped
        during the transition.
        """
        return self._has_column('observation_images', 'sample_source')

    def _measurement_supports_media_keys(self) -> bool:
        return self._has_column('spore_measurements', 'image_key') or self._has_column('spore_measurements', 'thumb_key')

    def _set_observation_media_keys(self, obs_cloud_id: str, storage_key: str, sort_order) -> None:
        if not obs_cloud_id:
            return
        if sort_order not in (None, 0, '0'):
            return
        if not self._observation_supports_media_keys():
            return
        normalized_key = _normalize_cloud_media_key(storage_key)
        if not normalized_key:
            return
        payload: dict[str, str] = {}
        if self._has_column('observations', 'image_key'):
            payload['image_key'] = normalized_key
        if self._has_column('observations', 'thumb_key'):
            payload['thumb_key'] = media_variant_key(normalized_key, 'thumb')
        if payload:
            self._patch(f'observations?id=eq.{obs_cloud_id}', payload, write='observation.cover_keys')

    def _restore_missing_observation_media_keys(self, obs_cloud_id: str, storage_key: str, sort_order) -> None:
        """Set the parent's cover keys only when it has none at all (the
        footprint of a crash before its media-key PATCH). A cover the
        observation has, even a partial one, is never touched, and the PATCH
        matches only while every cover column is still NULL, so a cover set
        concurrently is not overwritten."""
        if not obs_cloud_id or sort_order not in (None, 0, '0'):
            return
        if not self._observation_supports_media_keys():
            return
        normalized_key = _normalize_cloud_media_key(storage_key)
        if not normalized_key:
            return
        wanted = {'image_key': normalized_key, 'thumb_key': media_variant_key(normalized_key, 'thumb')}
        columns = [c for c in wanted if self._has_column('observations', c)]
        rows = self._get(
            f'observations?id=eq.{obs_cloud_id}&user_id=eq.{self.user_id}'
            f'&select={",".join(columns)}&limit=1'
        ) or []
        if not rows or any((rows[0] or {}).get(c) for c in columns):
            return
        still_null = ''.join(f'&{c}=is.null' for c in columns)
        self._patch(
            f'observations?id=eq.{obs_cloud_id}&user_id=eq.{self.user_id}{still_null}',
            {c: wanted[c] for c in columns},
            write='observation.cover_keys_restore', returning=True,
        )

    def _cloud_image_storage_key(self, cloud_image_id: str) -> str:
        normalized_id = str(cloud_image_id or '').strip()
        if not normalized_id:
            return ''
        if normalized_id in self._cloud_image_storage_key_cache:
            return self._cloud_image_storage_key_cache[normalized_id]
        rows = self._get(f'observation_images?id=eq.{normalized_id}&select=storage_path&limit=1')
        storage_key = _normalize_cloud_media_key((rows[0] or {}).get('storage_path') if rows else '')
        self._cloud_image_storage_key_cache[normalized_id] = storage_key
        return storage_key

    # ── Auth ────────────────────────────────────────────────────────────

    @classmethod
    def login(cls, email: str, password: str) -> 'SporelyCloudClient':
        resp = _request_with_transient_retry(
            requests.request,
            'POST',
            f'{SUPABASE_URL}/auth/v1/token?grant_type=password',
            json={'email': email, 'password': password},
            headers={'apikey': SUPABASE_KEY, 'Content-Type': 'application/json'},
            timeout=_SUPABASE_AUTH_TIMEOUT,
        )
        if not resp.ok:
            raise CloudSyncError(f'Login failed (status={resp.status_code}): {resp.text}')
        d = resp.json()
        return cls(
            access_token=d['access_token'],
            user_id=d['user']['id'],
            refresh_token=d.get('refresh_token'),
        )

    @classmethod
    def refresh_login(cls, refresh_token: str) -> 'SporelyCloudClient':
        token = str(refresh_token or '').strip()
        if not token:
            raise CloudSyncError('Missing refresh token')
        resp = _request_with_transient_retry(
            requests.request,
            'POST',
            f'{SUPABASE_URL}/auth/v1/token?grant_type=refresh_token',
            json={'refresh_token': token},
            headers={'apikey': SUPABASE_KEY, 'Content-Type': 'application/json'},
            timeout=_SUPABASE_AUTH_TIMEOUT,
        )
        if not resp.ok:
            body_text = str(getattr(resp, 'text', '') or '')
            body_lower = body_text.lower()
            status_code = int(getattr(resp, 'status_code', 0) or 0)
            # Supabase returns 400 with an ``invalid_grant`` (or similar)
            # body only when it can prove the refresh token itself is dead:
            # revoked, rotated, expired, or reused past the detection
            # window.  Any *other* non-ok status is treated as a generic
            # CloudSyncError so a rotation race or transient blip does not
            # look terminal to callers.
            if status_code == 400 and any(
                hint in body_lower for hint in _CLOUD_REAUTH_REQUIRED_HINTS
            ):
                raise CloudReauthRequiredError(
                    f'Refresh failed (status={status_code}): {body_text}'
                )
            raise CloudSyncError(f'Refresh failed (status={status_code}): {body_text}')
        d = resp.json()
        return cls(
            access_token=d['access_token'],
            user_id=d['user']['id'],
            refresh_token=d.get('refresh_token') or token,
        )

    @classmethod
    def from_stored_credentials(cls) -> 'SporelyCloudClient | None':
        session_generation = _current_cloud_session_generation()
        settings = get_app_settings()
        # Delegate to OAuthSporelyCloudClient when the stored session uses OAuth.
        if cls is SporelyCloudClient and str(settings.get('cloud_auth_method') or '').strip() == 'oauth':
            return OAuthSporelyCloudClient.from_stored_credentials()
        token = settings.get('cloud_access_token')
        user_id = settings.get('cloud_user_id')
        refresh_token = settings.get('cloud_refresh_token')
        token_text = str(token or '').strip()
        user_id_text = _normalize_cloud_user_id(user_id)
        refresh_text = str(refresh_token or '').strip() or None
        if token_text and user_id_text:
            token_user_id = _decode_jwt_subject(token_text)
            client = cls(
                access_token=token_text,
                user_id=token_user_id or user_id_text,
                refresh_token=refresh_text,
            )
            client._from_stored_session = True
            expiry_seconds = _decode_jwt_expiry(token_text)
            # Only refresh proactively when we can *prove* the token is
            # near expiry AND we have a refresh token to spend.  If the
            # JWT is undecodable, keep the historical fast path and rely
            # on a first-request 401 to trigger the locked refresh.
            if (
                expiry_seconds is not None
                and _jwt_expires_soon(token_text)
                and refresh_text
            ):
                try:
                    client._refresh_session_if_possible()
                    return client
                except CloudTemporarilyUnavailableError:
                    # Transient — return the client anyway.  A first API
                    # call will retry the refresh through the same lock.
                    return client
                except CloudReauthRequiredError:
                    # Session is genuinely dead — return None so the caller
                    # surfaces reauth_required.  Password fallback removed.
                    return None
            else:
                return client
        if refresh_text:
            # Under the refresh lock, so two loaders never spend the same
            # refresh token: one that waited finds the session written
            # meanwhile and loads it instead.
            with _CLOUD_REFRESH_LOCK:
                if _current_cloud_session_generation() == session_generation:
                    try:
                        client = _persist_loaded_session(
                            cls.refresh_login(str(refresh_text)), session_generation
                        )
                        if client is not None:
                            client._from_stored_session = True
                        return client
                    except CloudTemporarilyUnavailableError:
                        raise
                    except CloudSyncError:
                        return None
            return cls.from_stored_credentials()  # load what is stored now
        return None

    def fetch_current_user_id(self) -> str:
        """Return the authenticated Supabase user id for the current session."""
        user_info = self.fetch_current_user_info()
        user_id = _normalize_cloud_user_id(user_info.get('id') if isinstance(user_info, dict) else None)
        if user_id:
            if user_id != self.user_id:
                self.user_id = user_id
            return user_id
        raise CloudSyncError('Could not fetch current cloud user.')

    def fetch_current_user_info(self) -> dict:
        """Return the authenticated Supabase user record."""
        resp = self._request_with_refresh('GET', f'{SUPABASE_URL}/auth/v1/user', timeout=_SUPABASE_AUTH_TIMEOUT)
        if resp.ok:
            try:
                data = resp.json()
            except Exception:
                data = {}
            user_id = _normalize_cloud_user_id(data.get('id') if isinstance(data, dict) else None)
            if user_id:
                if user_id != self.user_id:
                    self.user_id = user_id
                    self._media_worker = None    # its tickets bind the account
                return data if isinstance(data, dict) else {'id': user_id}
        if not self._response_indicates_auth_error(resp):
            token_user_id = _decode_jwt_subject(self.access_token)
            if token_user_id:
                if token_user_id != self.user_id:
                    self.user_id = token_user_id
                    self._media_worker = None    # its tickets bind the account
                return {'id': token_user_id}
        raise CloudSyncError(f'Could not fetch current cloud user: {resp.text if resp is not None else ""}')

    def list_owned_observation_ids(self, cloud_ids) -> set[str]:
        """Return which of ``cloud_ids`` are observations owned by this account."""
        ids = sorted({str(value).strip() for value in cloud_ids or () if str(value or '').strip().isdigit()})
        if not ids:
            return set()
        rows = self._get(
            f'observations?select=id&user_id=eq.{self.user_id}&id=in.({",".join(ids)})&limit={len(ids)}'
        )
        return {str((row or {}).get('id')).strip() for row in rows or [] if (row or {}).get('id') is not None}

    def fetch_profile(self) -> dict:
        rows = self._get(
            f'profiles?id=eq.{self.user_id}&select=id,username,display_name,bio,avatar_url&limit=1'
        )
        return dict(rows[0] or {}) if rows else {}

    def fetch_cloud_plan_profile(self) -> dict:
        rows = self._get(
            f'profiles?id=eq.{self.user_id}&select='
            'id,cloud_plan,is_pro,full_res_storage_enabled,storage_quota_bytes,'
            'total_storage_bytes,storage_used_bytes,image_count,is_banned&limit=1'
        )
        return normalize_cloud_plan_profile(rows[0] if rows else {})

    def update_profile(
        self,
        *,
        username: str | None = None,
        display_name: str | None = None,
        bio: str | None = None,
        avatar_url: str | None = None,
    ) -> None:
        payload: dict[str, object] = {}
        if username is not None:
            normalized = str(username or '').strip().lstrip('@')
            payload['username'] = normalized or None
        if display_name is not None:
            normalized = str(display_name or '').strip()
            payload['display_name'] = normalized or None
        if bio is not None:
            normalized = str(bio or '').strip()
            payload['bio'] = normalized or None
        if avatar_url is not None:
            normalized = str(avatar_url or '').strip()
            payload['avatar_url'] = normalized or None
        if not payload:
            return
        self._patch(f'profiles?id=eq.{self.user_id}', payload, write='account.profile')

    def upload_profile_avatar(self, jpeg_bytes: bytes) -> str:
        content = bytes(jpeg_bytes or b'')
        if not content:
            raise CloudSyncError('Missing avatar image data.')
        path = f'{self.user_id}/avatar.jpg'
        url = f'{SUPABASE_URL}/storage/v1/object/avatars/{path}'
        headers = {
            'Content-Type': 'image/jpeg',
            'x-upsert': 'true',
        }
        resp = self._send_write('account.profile_avatar', 'POST', url, data=content, headers=headers,
                                timeout=_SUPABASE_PROFILE_UPLOAD_TIMEOUT)
        if not resp.ok and int(getattr(resp, 'status_code', 0) or 0) in {400, 409} \
                and 'exist' in str(getattr(resp, 'text', '') or '').lower():
            # A definite refusal of the create because the object exists:
            # replace it (any other answer is reported, never followed up).
            resp = self._send_write('account.profile_avatar', 'PUT', url, data=content, headers=headers,
                                    timeout=_SUPABASE_PROFILE_UPLOAD_TIMEOUT)
        if not resp.ok:
            raise CloudSyncError(f'Avatar upload failed: {resp.text}')
        public_url = f'{SUPABASE_URL}/storage/v1/object/public/avatars/{path}'
        self.update_profile(avatar_url=public_url)
        return public_url

    def save_credentials(
        self,
        email: str | None = None,
        password: str | None = None,
        remember_password: bool | None = None,
    ) -> None:
        updates = {
            'cloud_access_token': self.access_token,
            'cloud_user_id': self.user_id,
            'cloud_refresh_token': self.refresh_token,
        }
        _clear_session_scoped_caches()
        if email is not None:
            updates['cloud_user_email'] = str(email or '').strip()
        _write_cloud_session_settings(updates)
        # From now on this client is the stored session: a sign-out ends it.
        self._from_stored_session = True
        # Only change the saved password when the caller explicitly asked us to.
        # Auto-login/refresh paths should preserve whatever the user chose earlier.
        if remember_password is True and email and password:
            save_cloud_password(str(email or '').strip(), password)
        elif remember_password is False:
            clear_saved_cloud_password()

    @staticmethod
    def clear_session() -> None:
        """Forget only the cloud tokens so the saved password can survive re-login."""
        _clear_session_scoped_caches()
        _write_cloud_session_settings({
            'cloud_access_token': None,
            'cloud_user_id': None,
            'cloud_refresh_token': None,
            'cloud_auth_method': None,
        })

    @staticmethod
    def clear_credentials() -> None:
        _clear_session_scoped_caches()
        clear_saved_cloud_password()
        _write_cloud_session_settings({
            'cloud_access_token': None,
            'cloud_user_id': None,
            'cloud_refresh_token': None,
            'cloud_user_email': None,
            'cloud_auth_method': None,
        })

    # ── REST helpers ─────────────────────────────────────────────────────

    def _get(self, path: str) -> list:
        resp = self._request_with_refresh('GET', f'{SUPABASE_URL}/rest/v1/{path}', timeout=_SUPABASE_REST_TIMEOUT)
        if not resp.ok:
            raise CloudSyncError(f'GET {path}: {resp.text}')
        return resp.json()


    def get_read_only(self, path: str) -> list:
        """Perform one REST GET without token refresh or credential writes."""
        resp = self._request_with_refresh(
            'GET',
            f'{SUPABASE_URL}/rest/v1/{path}',
            timeout=_SUPABASE_REST_TIMEOUT,
            refresh_on_auth_error=False,
        )
        if not resp.ok:
            status = int(getattr(resp, 'status_code', 0) or 0)
            if status in {401, 403} or self._response_indicates_auth_error(resp):
                raise CloudReauthRequiredError(
                    'Read-only cloud audit authentication expired; sign in again before retrying.'
                )
            raise CloudSyncError(f'GET {path}: {resp.text}')
        return resp.json()

    def _send_write(self, write: str | None, method: str, url: str, *, json_body=None, data=None,
                    headers: dict | None = None, timeout=None, raw: bool = False, op=None):
        """The client's only write: one request under a ticket of the
        inventoried write path ``write`` (``sync_writer.LEGACY_PATHS``), or
        of the persisted child operation ``op`` (``sync_writer.ChildOp``),
        sent once. An unsuccessful answer that proves nothing (a gateway's
        429 or 5xx without a SQLSTATE) is a temporary failure the next sync
        retries from its own read; nothing here resends. ``raw`` returns every
        answer to a caller that classifies it itself (the D3 wire)."""
        if op is not None:
            ticket = child_op_ticket(op, account=self.user_id, method=method, url=url, json_body=json_body)
        else:
            ticket = legacy_ticket(write, account=self.user_id, method=method, url=url,
                                   json_body=json_body, data=data)
        resp = send_once(
            self._s.request, ticket, method, url, account=lambda: self.user_id, json_body=json_body,
            data=data, headers=headers, timeout=timeout or _SUPABASE_REST_TIMEOUT,
            refresh=self._refresh_session_if_possible,
        )
        if raw or getattr(resp, 'ok', False):
            return resp
        if _write_answer_proves_nothing(resp):
            raise WriteNoAnswerError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from CloudSyncError(
                f'{method} {url} status={getattr(resp, "status_code", "")}: {getattr(resp, "text", "")}'
            )
        return resp

    def _post(self, path: str, payload: dict, *, write: str | None = None, op=None) -> list:
        if str(path) == 'observations':
            # D0 §10 point 2: an observation INSERT is sent once, never
            # repeated by the shared helper's transport retry.
            return post_observation_once(self, payload)
        self._check_upload_refusal()
        if write is None and op is None:
            raise WriteTicketError(f'POST {path}: a write names its write path')
        resp = self._send_write(
            write, 'POST', f'{SUPABASE_URL}/rest/v1/{path}', json_body=payload,
            headers={'Prefer': 'return=representation'}, op=op,
        )
        if not resp.ok:
            self._raise_write_rejection(f'POST {path}', resp)
        try:
            return resp.json()
        except Exception as exc:
            # Accepted but unreadable: the row may exist; its key decides.
            raise WriteNoAnswerError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from exc

    def _rpc(self, function_name: str, payload: dict | None = None, *, write: str | None = None):
        """A read RPC (retried like any read), or a write RPC, which names
        its inventoried write path and is sent once."""
        rpc_name = str(function_name or '').strip()
        if not rpc_name:
            raise CloudSyncError('Missing RPC function name')
        url = f'{SUPABASE_URL}/rest/v1/rpc/{rpc_name}'
        if rpc_name in _UPLOAD_REFUSAL_READ_RPCS:
            resp = self._request_with_refresh('POST', url, json=dict(payload or {}), timeout=_SUPABASE_REST_TIMEOUT)
        else:
            # Every RPC not known to be a read is a write.
            self._check_upload_refusal()
            if write is None:
                raise WriteTicketError(f'RPC {rpc_name}: a write RPC names its write path')
            resp = self._send_write(write, 'POST', url, json_body=dict(payload or {}))
        if not resp.ok:
            self._raise_write_rejection(f'RPC {rpc_name}', resp)
        if not resp.content:
            return None
        return resp.json()

    def sync_reference_work(self, payload: dict, expected_row_version: int):
        return self._rpc('sync_reference_work', {
            'p_payload': payload,
            'p_expected_row_version': expected_row_version,
        }, write='account.reference_library')

    def sync_reference_taxon_treatment(self, payload: dict, expected_row_version: int):
        return self._rpc('sync_reference_taxon_treatment', {
            'p_payload': payload,
            'p_expected_row_version': expected_row_version,
        }, write='account.reference_library')

    def sync_reference_measurement_set(self, payload: dict, expected_row_version: int):
        return self._rpc('sync_reference_measurement_set', {
            'p_payload': payload,
            'p_expected_row_version': expected_row_version,
            'p_client_capabilities': _reference_client_capabilities(),
        }, write='account.reference_library')

    def sync_observation_reference_use(
        self, payload: dict, expected_row_version: int, snapshot_mode: str = 'current'
    ):
        return self._rpc('sync_observation_reference_use', {
            'p_payload': payload,
            'p_expected_row_version': expected_row_version,
            'p_snapshot_mode': snapshot_mode,
            'p_client_capabilities': _reference_client_capabilities(),
        }, write='observation.reference_use')

    def record_reference_client_capabilities(self, capabilities: dict) -> object:
        """Report this device's reference capability (Stage M)."""
        return self._rpc('record_reference_client_capabilities', {
            'p_client_capabilities': capabilities,
        }, write='account.reference_capabilities')

    def list_reference_client_devices(self) -> list[dict]:
        """The owner's device capability records (owner SELECT only)."""
        return self._get_paginated(
            f'reference_client_devices?user_id=eq.{self.user_id}'
            '&select=device_id,reference_snapshot_versions,last_seen_at'
            '&order=device_id.asc'
        )

    def _list_reference_library_feed(
        self,
        entity: str,
        fields: str,
        *,
        page_size: int = _REFERENCE_FEED_PAGE_SIZE,
        max_rows: int | None = None,
        max_response_bytes: int | None = None,
    ) -> list[dict]:
        """One complete owner pull through ``list_reference_library_feed``.

        Stage M (sporely-web 20261002120000): capable clients read the owner
        feed through this RPC instead of the v1-only table GETs. Every pull
        starts without a cursor; ``next_cursor`` is used only to page within
        this pull and is never persisted or seeded from a stored cursor. Rows
        are projected to ``fields`` so reconciliation sees exactly what the
        former table select returned. Any page failure raises: a partial feed
        is never returned.
        """
        capabilities = _reference_client_capabilities()
        wanted = tuple(field.strip() for field in fields.split(',') if field.strip())
        rows: list[dict] = []
        seen_ids: set[str] = set()
        response_bytes = 0
        cursor: tuple[str, str] | None = None
        while True:
            response = self._rpc('list_reference_library_feed', {
                'p_entity': entity,
                'p_client_capabilities': capabilities,
                'p_after_updated_at': cursor[0] if cursor else None,
                'p_after_id': cursor[1] if cursor else None,
                'p_limit': page_size,
            })
            if not isinstance(response, dict):
                raise CloudSyncError(f'reference feed {entity}: malformed response')
            status = response.get('status')
            if status == 'rate_limited':
                raise CloudTemporarilyUnavailableError(
                    f'reference feed {entity}: rate limited'
                )
            if status != 'ok' or response.get('entity') != entity:
                raise CloudSyncError(f'reference feed {entity}: unexpected status {status!r}')
            page = response.get('rows')
            if not isinstance(page, list) or len(page) > page_size:
                raise CloudSyncError(f'reference feed {entity}: malformed rows')
            if cursor is None:
                withheld = response.get('withheld_count')
                self.__dict__.setdefault('reference_feed_withheld_counts', {})[entity] = (
                    withheld if isinstance(withheld, int) and not isinstance(withheld, bool) else 0
                )
            response_bytes += len(json.dumps(
                page, ensure_ascii=False, separators=(',', ':'),
            ).encode('utf-8'))
            if max_response_bytes is not None and response_bytes > max_response_bytes:
                raise CloudSyncError(
                    f'reference feed {entity}: response exceeds {max_response_bytes} bytes'
                )
            for row in page:
                if not isinstance(row, dict):
                    raise CloudSyncError(f'reference feed {entity}: row is not an object')
                missing = [field for field in wanted if field not in row]
                if missing:
                    raise CloudSyncError(
                        f'reference feed {entity}: row lacks {", ".join(missing)}'
                    )
                row_id = str(row.get('id') or '')
                if row_id in seen_ids:
                    raise CloudSyncError(f'reference feed {entity}: duplicate row {row_id}')
                seen_ids.add(row_id)
                rows.append({field: row[field] for field in wanted})
            if max_rows is not None and len(rows) > max_rows:
                raise CloudSyncError(f'reference feed {entity}: response exceeds {max_rows} rows')
            next_cursor = response.get('next_cursor')
            if next_cursor is None:
                return rows
            if (
                not isinstance(next_cursor, dict)
                or not str(next_cursor.get('updated_at') or '').strip()
                or not str(next_cursor.get('id') or '').strip()
                or not page
            ):
                raise CloudSyncError(f'reference feed {entity}: malformed cursor')
            advanced = (str(next_cursor['updated_at']), str(next_cursor['id']))
            if advanced == cursor:
                raise CloudSyncError(f'reference feed {entity}: cursor did not advance')
            cursor = advanced

    def list_reference_works(self) -> list[dict]:
        fields = (
            'user_id,id,type,citation_key,authors_json,editors_json,title,'
            'container_title,year,edition,publisher,place,volume,issue,pages,doi,'
            'isbn,url,language,short_label,citation_override,revision,row_version,'
            'created_at,updated_at,deleted_at'
        )
        return self._get_paginated(
            f'reference_works?user_id=eq.{self.user_id}&select={fields}'
            '&order=updated_at.asc,id.asc'
        )

    def list_reference_taxon_treatments(self) -> list[dict]:
        fields = (
            'user_id,id,reference_work_id,taxon_id,name_as_published,page_from,'
            'page_to,locator_text,treatment_notes,revision,row_version,created_at,'
            'updated_at,deleted_at'
        )
        return self._get_paginated(
            f'reference_taxon_treatments?user_id=eq.{self.user_id}&select={fields}'
            '&order=updated_at.asc,id.asc'
        )

    def list_reference_measurement_sets(self) -> list[dict]:
        fields = (
            'user_id,id,taxon_treatment_id,character,raw_text,data_kind,length_min,'
            'length_core_min,length_core_max,length_max,width_min,width_core_min,'
            'width_core_max,width_max,q_min,q_max,q_mean,length_mean,width_mean,'
            'sample_size,specimen_count,mount_medium,stain,preparation,'
            'measurement_method,notes,raw_points_json,supersedes_id,revision,'
            'measurement_details_json,q_core_min,q_core_max,'
            'row_version,created_at,updated_at,deleted_at'
        )
        return self._list_reference_library_feed('measurement_set', fields)

    def list_observation_reference_uses(self) -> list[dict]:
        fields = (
            'user_id,id,observation_id,reference_measurement_set_id,role,note,'
            'selected_at,reference_revision,snapshot_json,row_version,created_at,'
            'updated_at,deleted_at'
        )
        return self._list_reference_library_feed('observation_use', fields)

    def search_public_curated_reference_sets(
        self,
        sporely_taxon_id: int,
        limit: int = 20,
        after_published_at: str | None = None,
        after_id: str | None = None,
    ) -> list[dict]:
        rows = self._rpc('search_public_curated_reference_sets', {
            'p_sporely_taxon_id': sporely_taxon_id,
            'p_limit': limit,
            'p_after_published_at': after_published_at,
            'p_after_id': after_id,
        })
        return rows if isinstance(rows, list) else []

    def search_public_reference_contributions_v2(
        self,
        sporely_taxon_id: int,
        limit: int = 25,
        after_shared_at: str | None = None,
        after_id: str | None = None,
    ) -> list[dict]:
        rows = self._rpc('search_public_reference_contributions_v2', {
            'p_sporely_taxon_id': sporely_taxon_id,
            'p_limit': limit,
            'p_after_shared_at': after_shared_at,
            'p_after_id': after_id,
            'p_accept_snapshot_versions': _reference_accept_snapshot_versions(),
        })
        return rows if isinstance(rows, list) else []

    def get_public_reference_contribution_v2(
        self, contribution_id: str, revision: int | None = None,
    ) -> list[dict]:
        # _v2 (sporely-web 20261001091940): served shared rows carry
        # relationship_roles; today's unversioned read serves tombstones only.
        rows = self._rpc('get_public_reference_contribution_v2', {
            'p_contribution_id': contribution_id,
            'p_revision': revision,
            'p_accept_snapshot_versions': _reference_accept_snapshot_versions(),
        })
        return rows if isinstance(rows, list) else []

    def share_reference_contribution(
        self, source_measurement_set_id: str, sporely_taxon_id: int,
        expected_work_revision: int, expected_treatment_revision: int,
        expected_measurement_set_revision: int,
    ) -> object:
        return self._rpc('share_reference_contribution', {
            'p_source_measurement_set_id': source_measurement_set_id,
            'p_sporely_taxon_id': sporely_taxon_id,
            'p_expected_work_revision': expected_work_revision,
            'p_expected_treatment_revision': expected_treatment_revision,
            'p_expected_measurement_set_revision': expected_measurement_set_revision,
        }, write='account.reference_library')

    def list_my_reference_sharing(self) -> object:
        """The owner's reference sets with their sharing status.

        ``{status: 'ok', sets: [...]}`` or a rate-limited result
        (sporely-web 20261001113007_share_references_by_default).
        """
        return self._rpc('list_my_reference_sharing', {})

    def stop_sharing_reference_set(self, source_measurement_set_id: str) -> object:
        """Owner stop: the set is no longer shown publicly anywhere."""
        return self._rpc('stop_sharing_reference_set', {
            'p_source_measurement_set_id': source_measurement_set_id,
        }, write='account.reference_library')

    def share_reference_set_again(self, source_measurement_set_id: str) -> object:
        """Owner undo of a stop. Never lifts a moderation hide."""
        return self._rpc('share_reference_set_again', {
            'p_source_measurement_set_id': source_measurement_set_id,
        }, write='account.reference_library')

    def withdraw_reference_contribution(self, contribution_id: str) -> object:
        return self._rpc('withdraw_reference_contribution', {
            'p_contribution_id': contribution_id,
        }, write='account.reference_library')

    def get_public_curated_reference_set(
        self, curated_measurement_set_id: str, bundle_revision: int,
    ) -> list[dict]:
        rows = self._rpc('get_public_curated_reference_set', {
            'p_curated_measurement_set_id': curated_measurement_set_id,
            'p_bundle_revision': bundle_revision,
        })
        return rows if isinstance(rows, list) else []

    def submit_private_reference_for_curation(
        self,
        source_measurement_set_id: str,
        expected_work_revision: int,
        expected_treatment_revision: int,
        expected_measurement_set_revision: int,
        attestation_version: str,
        rights_confirmed: bool,
        curation_consent_confirmed: bool,
    ) -> object:
        return self._rpc('submit_private_reference_for_curation', {
            'p_source_measurement_set_id': source_measurement_set_id,
            'p_expected_work_revision': expected_work_revision,
            'p_expected_treatment_revision': expected_treatment_revision,
            'p_expected_measurement_set_revision': expected_measurement_set_revision,
            'p_attestation_version': attestation_version,
            'p_rights_confirmed': rights_confirmed,
            'p_curation_consent_confirmed': curation_consent_confirmed,
        }, write='account.reference_library')

    def sync_reference_curated_fork(self, payload: dict, expected_row_version: int):
        return self._rpc('sync_reference_curated_fork', {
            'p_payload': payload,
            'p_expected_row_version': expected_row_version,
        }, write='account.reference_library')

    def list_reference_curated_forks(self) -> list[dict]:
        fields = (
            'id,user_id,curated_measurement_set_id,bundle_revision,sporely_taxon_id,'
            'reference_work_id,taxon_treatment_id,reference_measurement_set_id,'
            'source_sha256,source_envelope_json,row_version,created_at,updated_at'
        )
        return self._list_reference_library_feed(
            'curated_fork',
            fields,
            page_size=10,
            max_rows=10_000,
            max_response_bytes=64 * 1024 * 1024,
        )

    def _patch(self, path: str, payload: dict, *, write: str | None = None,
               returning: bool = False, op=None) -> list[dict] | None:
        """PATCH under a ticket of ``write`` (or of the child operation
        ``op``). With ``returning`` the rows PostgREST reports as updated are
        returned: a ``path`` that carries a precondition filter
        (``...&row_version=eq.N``) matched nothing when the list is empty,
        which is an ordinary 200, never an error, so such a caller must
        inspect it."""
        self._check_upload_refusal()
        if write is None and op is None:
            raise WriteTicketError(f'PATCH {path}: a write names its write path')
        resp = self._send_write(
            write, 'PATCH', f'{SUPABASE_URL}/rest/v1/{path}', json_body=payload,
            headers={'Prefer': 'return=representation' if returning else 'return=minimal'}, op=op,
        )
        if not resp.ok:
            self._raise_write_rejection(f'PATCH {path}', resp)
        if not returning:
            return None
        # Only a decoded list proves which rows matched; an unreadable answer
        # proves nothing (the PATCH may have landed).
        try:
            rows = resp.json()
        except Exception as exc:
            raise WriteNoAnswerError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from exc
        if not isinstance(rows, list):
            raise WriteNoAnswerError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE)
        return rows

    def _delete(self, path: str, *, write: str | None = None) -> None:
        self._check_upload_refusal()
        if write is None:
            raise WriteTicketError(f'DELETE {path}: a write names its write path')
        resp = self._send_write(
            write, 'DELETE', f'{SUPABASE_URL}/rest/v1/{path}', headers={'Prefer': 'return=minimal'},
        )
        if not resp.ok:
            self._raise_write_rejection(f'DELETE {path}', resp)

    def _storage_remove(self, storage_paths: list[str]) -> None:
        cleaned = []
        for path in (storage_paths or []):
            path_str = _normalize_cloud_media_key(path)
            if not path_str:
                continue
            cleaned.append(path_str)

        if not cleaned:
            return
        try:
            # The authenticated Worker owns dual-bucket targeting and logical
            # quota accounting. Direct S3 deletion is legacy-bucket-only and
            # must not be used for lifecycle cleanup, even in an explicitly
            # enabled local admin runtime.
            self._get_media_worker().delete_objects(cleaned)
            _increment_sync_summary(_cloud_sync_current_summary(), 'storage_quota_delta_rpc_calls')
        except Exception as exc:
            raise CloudSyncError(f'Media delete failed: {exc}') from exc

    # ── Observation push ─────────────────────────────────────────────────

    def get_observation(self, cloud_id: str) -> dict | None:
        cloud_value = str(cloud_id or '').strip()
        if not cloud_value:
            return None
        rows = self._read_observation_rows(
            self._get,
            lambda select: f'observations?id=eq.{cloud_value}&user_id=eq.{self.user_id}&select={select}',
        )
        return rows[0] if rows else None

    def list_remote_observations(self) -> list[dict]:
        return self._read_observation_rows(
            self._get_paginated,
            lambda select: (
                f'observations?user_id=eq.{self.user_id}'
                f'&order=created_at.asc,id.asc&select={select}'
            ),
        )

    def count_remote_privacy_slots(self) -> int:
        resp = self._request_with_refresh(
            'GET',
            (
                f'{SUPABASE_URL}/rest/v1/observations?user_id=eq.{self.user_id}'
                # Server trigger 20260626110000: non-draft, and not public or
                # fuzzed/region/hidden (NULL visibility counts as public).
                '&and=(or(is_draft.is.null,is_draft.eq.false),'
                'or(visibility.neq.public,location_precision.in.(fuzzed,region,hidden)))'
                '&select=id&limit=1'
            ),
            headers={'Prefer': 'count=exact'},
            timeout=_SUPABASE_REST_TIMEOUT,
        )
        if not resp.ok:
            raise CloudSyncError(f'GET observations count failed: {resp.text}')
        total = _parse_postgrest_content_range_total(getattr(resp, 'headers', {}).get('Content-Range'))
        if total is None:
            raise CloudSyncError('Could not determine privacy slot count from cloud response.')
        return total

    def find_remote_calibration(self, calibration_uuid: str) -> dict | None:
        calibration_id = _normalize_calibration_uuid(calibration_uuid)
        if not calibration_id:
            return None
        rows = self._get(
            f'calibrations?user_id=eq.{self.user_id}&calibration_uuid=eq.{calibration_id}&select={_CALIBRATION_SELECT_COLUMNS}'
        )
        return rows[0] if rows else None

    def list_remote_calibrations(self) -> list[dict]:
        return self._get_paginated(
            f'calibrations?user_id=eq.{self.user_id}'
            f'&order=created_at.asc,id.asc&select={_CALIBRATION_SELECT_COLUMNS}'
        )

    def push_calibration_reference_image(
        self,
        calibration: dict,
        *,
        cloud_row_id: str | None = None,
        remote_row: dict | None = None,
    ) -> str | None:
        """Upload a derivative calibration reference image and patch the cloud row.

        Returns a warning string when the image is missing or could not be uploaded.
        """
        record = dict(calibration or {})
        calibration_uuid = _normalize_calibration_uuid(record.get('calibration_uuid'))
        label = _calibration_display_name(record)
        ref_image_start = _cloud_sync_perf_counter()

        def _log_slow_reference_image(*, had_storage_path: bool, upload_attempted: bool, outcome: str) -> None:
            elapsed = _cloud_sync_perf_counter() - ref_image_start
            if elapsed < _CLOUD_SYNC_SLOW_STEP_SECONDS:
                return
            print(
                f"[cloud_sync] calibration reference image: slow "
                f"calibration {calibration_uuid or '?'} ({label}) "
                f"had_storage_path={had_storage_path} "
                f"upload_attempted={upload_attempted} outcome={outcome} "
                f"took {elapsed * 1000:.0f}ms",
                flush=True,
            )

        remote = dict(remote_row or {})
        if not remote and calibration_uuid:
            remote = dict(self.find_remote_calibration(calibration_uuid) or {})

        existing_storage_path = _normalize_cloud_media_key(remote.get('image_storage_path'))
        if existing_storage_path:
            # Fast no-op once the cloud row already references an image.
            return None

        target_cloud_row_id = str(cloud_row_id or remote.get('id') or '').strip()
        if not target_cloud_row_id:
            return (
                f'calibration {calibration_uuid or "?"}: skipped reference image upload for {label} '
                f'because the cloud row id is unavailable'
            )

        local_path = _select_representative_calibration_image_path(record)
        if local_path is None:
            return (
                f'calibration {calibration_uuid or "?"}: skipped reference image upload for {label} '
                f'because no readable local calibration image was found'
            )

        try:
            image_bytes, content_type, extension = _calibration_reference_image_bytes(local_path)
        except Exception as exc:
            _log_slow_reference_image(had_storage_path=False, upload_attempted=False, outcome='prepare_failed')
            return (
                f'calibration {calibration_uuid or "?"}: skipped reference image upload for {label} '
                f'because the image could not be prepared ({exc})'
            )

        storage_key = _calibration_reference_storage_key(
            self.user_id,
            calibration_uuid or str(remote.get('calibration_uuid') or '').strip() or target_cloud_row_id,
            extension,
        )
        cache_control = 'public, max-age=31536000, immutable'
        try:
            cloud_plan = 'free'
            try:
                cloud_plan = str(self.fetch_cloud_plan_profile().get('cloud_plan') or cloud_plan).strip() or cloud_plan
            except Exception:
                pass
            self._get_media_worker().put_bytes(
                image_bytes,
                storage_key,
                content_type=content_type,
                cache_control=cache_control,
                upload_meta={
                    'upload_mode': 'full',
                    'quality_profile': 'standard',
                    'encoding_quality': '',
                    'encoding_format': content_type,
                    'source_width': '',
                    'source_height': '',
                    'stored_width': '',
                    'stored_height': '',
                    'stored_bytes': str(len(image_bytes)),
                },
                options={
                    'uploadMode': 'full',
                    'uploadVariant': 'full',
                    'cloudPlan': cloud_plan,
                    'qualityProfile': 'standard',
                    'encodingFormat': content_type,
                },
                timeout=120, write='account.calibration_image',
            )
            _increment_sync_summary(_cloud_sync_current_summary(), 'storage_quota_delta_rpc_calls')
        except Exception as exc:
            _log_slow_reference_image(had_storage_path=False, upload_attempted=True, outcome='r2_upload_failed')
            return (
                f'calibration {calibration_uuid or "?"}: skipped reference image upload for {label} '
                f'because R2 upload failed ({exc})'
            )

        try:
            self._patch(
                f'calibrations?user_id=eq.{self.user_id}&id=eq.{target_cloud_row_id}',
                {'image_storage_path': _normalize_cloud_media_key(storage_key)}, write='account.calibration',
            )
        except Exception as exc:
            _log_slow_reference_image(had_storage_path=False, upload_attempted=True, outcome='patch_failed')
            return (
                f'calibration {calibration_uuid or "?"}: uploaded reference image for {label} '
                f'but could not update the cloud row ({exc})'
            )

        _increment_sync_summary(_cloud_sync_current_summary(), 'calibration_reference_images_uploaded')
        _log_slow_reference_image(had_storage_path=False, upload_attempted=True, outcome='uploaded')
        return None

    def push_calibration_metadata(self, calibration: dict) -> str:
        """Upsert calibration metadata row. Returns cloud row id."""
        payload = _calibration_sync_payload(calibration)
        calibration_uuid = str(payload.get('calibration_uuid') or '').strip()
        if not calibration_uuid:
            raise CloudSyncError('Missing calibration UUID')
        if not payload.get('objective_key'):
            raise CloudSyncError('Missing objective key')
        if payload.get('calibration_date') is None:
            raise CloudSyncError('Missing calibration date')
        if payload.get('microns_per_pixel') is None:
            raise CloudSyncError('Missing microns per pixel')

        payload['user_id'] = self.user_id
        payload['calibration_uuid'] = calibration_uuid

        existing_row = self.find_remote_calibration(calibration_uuid)
        if existing_row:
            if _calibration_payloads_match(payload, existing_row):
                return str(existing_row.get('id') or '').strip() or calibration_uuid
            raise CloudSyncError(
                'Skipped cloud update because the same UUID has different metadata'
            )

        try:
            rows = self._post('calibrations', payload, write='account.calibration')
        except CloudSyncError:
            existing_row = self.find_remote_calibration(calibration_uuid)
            if existing_row and _calibration_payloads_match(payload, existing_row):
                return str(existing_row.get('id') or '').strip() or calibration_uuid
            raise

        return str(rows[0]['id'])

    def push_observation(
        self,
        obs: dict,
        remote_obs: dict | None = None,
        *,
        sync_summary: dict[str, int] | None = None,
        baseline_obs: dict | None = None,
    ) -> str:
        """Create the observation in the cloud (or adopt its own keyed row).
        Returns the cloud id. A linked observation is refused: its fields
        are saved only with ``save_observation`` (D3).
        """
        summary = sync_summary or _cloud_sync_current_summary()
        # Never widen location precision beyond the cloud/baseline value
        # without an explicit, confirmed local choice (full-row pushes too).
        guard_refs = [remote_obs, baseline_obs]
        if remote_obs is None and baseline_obs is None:
            guard_refs.append(_snapshot_baseline_for_cloud_id(obs.get('cloud_id')))
        obs = _guard_local_location_precision(obs, *guard_refs)
        payload = _observation_push_payload(obs, local=True)
        payload['user_id'] = self.user_id
        # desktop_id is retired as an identity; sync_key is sent only by the create.

        existing_id = self._resolve_existing_observation_for_push(obs, remote_obs=remote_obs)
        if existing_id:
            # D3: a linked observation's own fields are written only by the
            # version-checked save_observation (save_linked_observation, the
            # resolution executor); this method only creates.
            raise CloudSyncError(
                f"observation {obs.get('id')}: linked to cloud {existing_id}; "
                f'its fields are saved with save_observation'
            )
        return self._create_observation(obs, payload, summary)

    def _create_observation(self, obs: dict, payload: dict, summary: dict | None) -> str:
        """State L0 (key, no ``cloud_id``): create, adopt or recover the row.

        The create marker (D0 §10) is frozen and persisted before the one
        INSERT is sent; the INSERT is never repeated automatically. After an
        ambiguous answer, and on every later sync while the marker is
        outstanding, the row is looked up by ``sync_key`` and judged against
        the marker (``_recover_create``). A ``23505`` on
        ``observations_user_sync_key_uidx`` answers this INSERT definitely
        (it did not run), so the keyed row is someone else's create (an older
        build, a copied database, a recreate): it is adopted by
        ``adopt_observation_by_sync_key`` against the local row, as before
        the marker. Any other refusal propagates as a plain error.
        """
        sync_key = local_sync_key(obs)
        if not sync_key:
            raise CloudSyncError(
                f"observation {obs.get('id')}: no committed sync key; "
                f'refusing to create a cloud row'
            )
        local_id = int(obs['id'])
        link_generation = _safe_int(obs.get('sync_link_generation'))
        pending = load_create_marker(local_id)
        if pending is not None:
            if marker_is_current(pending, sync_key=sync_key, link_generation=link_generation):
                return self._recover_create(obs, pending, summary)
            if not delete_stale_create_marker(local_id):
                # The marker belongs to the row as it is now; this push read
                # it before (a resolution's undone link restored it): never
                # delete it, never INSERT. The next sync judges it.
                raise LinkInstallRefusedError(local_id, '', 'create_marker')
        recovered, possible_duplicate = recover_legacy_observation(self, obs)
        if recovered is not None:
            recovered_id = str(recovered.get('id') or '').strip()
            _commit_linked_observation(self, obs, recovered_id, recovered)
            print(
                f"[cloud_sync] legacy recovery: obs {obs.get('id')} linked to cloud "
                f'{recovered_id} (no cloud write)',
                flush=True,
            )
            _increment_sync_summary(summary, 'observations_adopted')
            return recovered_id
        if possible_duplicate:
            _increment_sync_summary(summary, 'observations_possible_duplicate')
        # New observation: never invent a region_id.
        payload.pop('region_id', None)
        payload['sync_key'] = sync_key
        if needs_identity_phase(obs):
            # D0 §10: when the identity needs its own operation (phase 2,
            # a versioned save against this INSERT's row), phase 1 carries
            # neither the identity unit nor the assessment, so a refused
            # phase 2 leaves no half of an identity in the cloud.
            for column in ('genus', 'species', 'common_name', 'species_guess',
                           'red_list_category', 'red_list_categories_json'):
                payload[column] = None
        sync_fault_point('before_request', table='observations')
        payload = _create_payload_with_pair(self, payload, obs)
        reviews_at_freeze = _reviews_at(local_id)
        marker = freeze_create_marker(
            obs, payload, sync_key=sync_key,
            edit_seq=_safe_int(obs.get('sync_edit_seq')), link_generation=link_generation,
        )
        if not persist_create_marker(local_id, marker):
            raise LinkInstallRefusedError(local_id, '', 'create_marker')
        sync_fault_point('after_create_marker', table='observations')
        if any(_is_fresh(reviews_at_freeze, unit, read) for unit, read in _reviews_at(local_id).items()):
            # The review rule at the INSERT (round 10): a review opened since
            # the payload was frozen (a stale editor's save) stops it before
            # anything is sent. The INSERT never ran: its marker ends, and the
            # next push freezes the row as it is then.
            delete_own_create_marker(local_id, marker.get('frozen_at'))
            raise LinkInstallRefusedError(local_id, '', 'review')
        try:
            rows = _post_new_observation(self, marker['phase1'], obs, local_id=local_id, marker=marker)
        except CreateTransportError as exc:
            print(
                f"[cloud_sync] obs {local_id}: the INSERT got no definite answer ({exc}); "
                f'looking it up by sync key (never resent)',
                flush=True,
            )
            return self._recover_create(obs, load_create_marker(local_id), summary)
        except (CloudWriteRejectedError, CloudUploadRefusedError, CloudTemporarilyUnavailableError,
                CloudReauthRequiredError) as exc:
            # A definite answer: this INSERT did not run. Any other refusal
            # ends its marker. A 23505 proves a keyed copy exists: the marker
            # stays until the link to that copy ends it (in the link's own
            # transaction), so neither a copy that differs (an adoption
            # review) nor a failed lookup ever lets a sync send the INSERT
            # again (a copy deleted elsewhere is never recreated; the next
            # sync judges the copy against the marker, a missing copy is
            # uncertain).
            if not is_sync_key_unique_violation(exc, 'observations'):
                delete_own_create_marker(local_id, marker.get('frozen_at'))
                raise
            # The marker now records that its INSERT did not run: the keyed
            # copy is judged against the local row (the pre-marker rule),
            # also by a later sync after a failed lookup.
            mark_create_keyed_copy(local_id)
            return self._adopt_keyed_copy(obs, sync_key, summary)
        sync_fault_point('after_insert', table='observations')
        consume_confirmed_location_precision(obs.get('id'))
        _increment_sync_summary(summary, 'observations_patched')
        cloud_id = rows[0]['id']
        # The INSERT's representation is the create's acknowledgement: the
        # first baseline, and phase 2's expected version (D3). The marker
        # ends when push_all installs the link with it.
        remember_created_row(self, cloud_id, rows[0])
        return cloud_id

    def _adopt_keyed_copy(self, obs: dict, sync_key: str, summary: dict | None) -> str:
        """Adopt this database's own keyed copy after a 23505 (the marker's
        INSERT did not run): compared with the local row; a difference is an
        adoption review (``ObservationAdoptionConflictError``)."""
        if _observation_under_review(int(obs['id'])):
            # Under review only copies identical in every field and child link.
            rows = _read_observations(self, f'sync_key=eq.{sync_key}', limit=2)
            if len(rows) == 1 and not _unlinked_copies_identical(self, int(obs['id']), str(rows[0].get('id'))):
                raise ObservationAdoptionConflictError(
                    f"observation {obs.get('id')}: its cloud copy differs; needs review",
                    cloud_id=str(rows[0].get('id')), remote=dict(rows[0]),
                )
        cloud_id, remote = adopt_observation_by_sync_key(
            self, obs, sync_key,
            # Under review only identical copies link (no unfinished
            # identity step is presumed).
            allow_interrupted_identity=not _observation_under_review(int(obs['id'])),
        )
        print(
            f"[cloud_sync] obs {obs.get('id')}: create already landed; adopted "
            f'cloud {cloud_id} by sync key (no PATCH)',
            flush=True,
        )
        consume_confirmed_location_precision(obs.get('id'))
        _increment_sync_summary(summary, 'observations_adopted')
        # Linked with no cloud write. An unfinished identity step is not
        # sent here: the row is committed dirty instead, and the next
        # push sends it only after its three-way check against the
        # fetched row, committed as the baseline in the same transaction.
        _commit_linked_observation(self, obs, cloud_id, remote)
        return cloud_id

    def _recover_create(self, obs: dict, pending: dict | None, summary: dict | None) -> str:
        """Judge a create whose INSERT outcome is unknown (D0 §10 point 3).

        Looks the row up by owner and ``sync_key`` (a failed lookup raises
        and decides nothing) and compares it with the frozen marker, never
        with the current local row. Never writes to the cloud row.
        """
        local_id = int(obs['id'])
        sync_key = local_sync_key(obs)
        marker = (pending or {}).get('marker')
        frozen_owner = str(((marker or {}).get('phase1') or {}).get('user_id') or '')
        if frozen_owner and frozen_owner != str(self.user_id):
            # Frozen under another account: never judged, recreated or
            # reported uncertain under this one.
            raise CloudSyncError(
                f'observation {local_id}: its pending create belongs to another cloud account; '
                f'sign in to that account to finish it'
            )
        rows = _read_observations(self, f'sync_key=eq.{sync_key}', limit=2)
        if not rows:
            if (pending or {}).get('state') != observation_sync_state.CREATE_KEYED_COPY:
                # (A 23505's marker stays keyed_copy: a copy that reappears
                # is still judged against the local row.)
                mark_create_uncertain(local_id)
            reason = (
                'The upload of this observation may not have reached the cloud, and the '
                'cloud has no copy of it. Choose "Upload again" in the sync log to create it.'
            )
            _set_observation_sync_blocked(
                local_id, f'obs {local_id}: create uncertain (no cloud row with its sync key)',
                reason, error_code='create_uncertain',
            )
            raise CreateUncertainError(
                f'obs {local_id}: create uncertain: its INSERT got no answer and the cloud has '
                f'no row with its sync key; it is not uploaded again until you choose to'
            )
        if len(rows) != 1:
            raise CloudSyncError(
                f'observation {local_id}: {len(rows)} same-owner rows carry its sync key; left for retry'
            )
        if (pending or {}).get('state') == observation_sync_state.CREATE_KEYED_COPY:
            # A 23505 proved the marker's INSERT did not run: the keyed copy
            # is judged against the local row, as the 23505 itself did.
            return self._adopt_keyed_copy(obs, sync_key, summary)
        remote = dict(rows[0] or {})
        cloud_id = str(remote.get('id') or '').strip()
        if not cloud_id:
            raise CloudSyncError(f'observation {local_id}: the keyed cloud row has no id')
        if (pending or {}).get('state') == 'uncertain':
            # The INSERT landed after all: no longer uncertain.
            clear_create_uncertain(local_id)
        decision, fields = classify_found_row(marker, remote)
        converged = False
        if decision != CREATE_REVIEW and _observation_under_review(local_id):
            # Under an adoption review only the user's resolution decides:
            # the found copy is linked only when both sides hold the same.
            decision = CREATE_REVIEW
        if decision == CREATE_REVIEW and observation_create_content_matches(
            obs, remote, location_pair=create_location_pair(self, obs),
        ) and (not _observation_under_review(local_id) or _unlinked_copies_identical(self, local_id, cloud_id)):
            # The found row differs from what was sent, but the local row
            # now holds exactly the found values (both sides made the same
            # edit): the sides converged, nothing is left to decide. The
            # marker's phase 2 never left this desktop (it is handed over
            # only with a link), so no id needs settling.
            decision, converged = ADOPT, True
        if decision == CREATE_REVIEW:
            raise ObservationAdoptionConflictError(
                f'observation {local_id}: its cloud copy {cloud_id} (same sync key) differs '
                f'from what this desktop sent ({", ".join(fields) or "unknown"}); needs review',
                cloud_id=cloud_id,
                remote=remote,
            )
        attempt = None if converged else phase_two_attempt(
            marker, cloud_id, remote, settle_first=decision == SETTLE_PHASE_TWO,
        )
        _commit_linked_observation(
            self, obs, cloud_id, remote,
            settle=decision == ADOPT,
            settle_through=_safe_int(obs.get('sync_edit_seq')) if converged else _safe_int(marker.get('edit_seq')),
            create_attempt=attempt,
            # A judgement that adopts ends an earlier review of this create.
            review=frozenset() if decision == ADOPT else UNSET,
        )
        frozen_precision = (marker.get('phase1') or {}).get('location_precision')
        if converged or _confirmed_location_precision(local_id) == frozen_precision:
            # Only the confirmation the INSERT carried; a later one stays.
            consume_confirmed_location_precision(local_id)
        print(
            f'[cloud_sync] obs {local_id}: create recovered; adopted cloud {cloud_id} '
            f'by sync key ({decision}; no PATCH)',
            flush=True,
        )
        _increment_sync_summary(summary, 'observations_adopted')
        return cloud_id

    def _build_storage_path(self, obs_cloud_id: str, img_cloud_id: str, local_path: str) -> str:
        # Fallback key for uploads that name an existing cloud row. Never embed
        # the local filename (camera names such as IMG_20260915_134721 carry
        # capture time). The suffix is a hash of stable non-time identities so
        # a retry for the same row rewrites the same object.
        extension = _stable_storage_key_extension(local_path)
        digest = _stable_storage_key_digest(self.user_id, obs_cloud_id, img_cloud_id)
        return f'{self.user_id}/{obs_cloud_id}/{img_cloud_id}_{digest}{extension}'

    def _build_original_storage_path(self, obs_cloud_id: str, img_cloud_id: str, local_path: str) -> str:
        source_path = Path(str(local_path or '').strip())
        safe_name = _sanitize_original_storage_filename(source_path)
        normalized_image_id = str(img_cloud_id or '').strip()
        if not normalized_image_id:
            digest_source = f'{self.user_id}/{str(obs_cloud_id or "").strip()}/{safe_name}'
            normalized_image_id = hashlib.sha1(digest_source.encode('utf-8')).hexdigest()[:16]
        return _normalize_cloud_media_key(
            f'{self.user_id}/{str(obs_cloud_id or "").strip()}/originals/{normalized_image_id}/{safe_name}'
        )

    def push_image_metadata(
        self, img: dict, obs_cloud_id: str, storage_path: str, *,
        remote_row: dict | None = None, attached: bool = False,
    ) -> str:
        """Create the photo's cloud row, or reconcile its linked row
        (``reconcile_child.push_linked_photo``: one decision per row, at most
        one version-conditional PATCH). Returns the cloud UUID."""
        payload = {col: img.get(col) for col in _IMG_PUSH_COLS}
        captured_at = _normalize_image_captured_at_for_cloud(
            img.get('captured_at'), local=True
        )
        if captured_at is None:
            # A local NULL must not erase an authoritative cloud capture
            # instant. New inserts still naturally receive cloud NULL.
            payload.pop('captured_at', None)
        else:
            payload['captured_at'] = captured_at
        calibration_uuid = _image_calibration_uuid(img)
        if calibration_uuid:
            payload['calibration_uuid'] = calibration_uuid
        else:
            payload.pop('calibration_uuid', None)
        payload['observation_id']    = obs_cloud_id
        payload['user_id']           = self.user_id
        # desktop_id is retired as an identity; sync_key is sent only by the create.
        # A local image reaching the push path is active (local tombstones are
        # filtered by the caller). Clear a stale remote soft-delete so its
        # measurements become visible again through public RPCs.
        payload['deleted_at']        = None
        payload['original_filename'] = (
            str(img.get('original_filename') or '').strip()
            or Path(img.get('filepath') or '').name
            or None
        )
        # storage_path handling.
        #
        # `_normalize_cloud_media_key('')` returns `''`, not `None`. The
        # cloud RLS WITH CHECK is:
        #   (storage_path LIKE '<uid>/%') OR (storage_path IS NULL AND image_type = 'microscope')
        #
        # Two failure modes to avoid:
        #   1. Sending storage_path='' — neither NULL nor uid-prefixed, so
        #      the policy rejects every PATCH with 42501.
        #   2. Sending storage_path=NULL for a non-microscope row —
        #      violates the NULL-only-if-microscope leg, also 42501.
        #
        # When the caller has no key (metadata-only PATCH), omit the field
        # entirely so PostgREST leaves the existing cloud value untouched:
        # NULL for a metadata-only microscope anchor, or the real R2 key
        # for an uploaded row. Only include storage_path when the caller
        # explicitly needs to write one.
        normalized_storage_path = _normalize_cloud_media_key(storage_path)
        if normalized_storage_path:
            payload['storage_path'] = normalized_storage_path
        else:
            payload.pop('storage_path', None)
        if payload.get('gps_source') is not None:
            payload['gps_source'] = bool(payload['gps_source'])
        # Sample condition + source normalization for the push payload.
        # Handles the legacy row shape where `sample_type='Spore_print'`
        # from a pre-split desktop still exists locally, and applies the
        # null-safe merge against the current cloud row so an unrelated
        # metadata push does not wipe `sample_source` when the local column
        # is empty.
        _apply_image_sample_fields_to_push_payload(
            payload,
            img,
            client=self,
            obs_cloud_id=obs_cloud_id,
        )
        if not self._observation_images_support_ai_crop():
            for key in (
                'ai_crop_x1', 'ai_crop_y1', 'ai_crop_x2', 'ai_crop_y2',
                'ai_crop_source_w', 'ai_crop_source_h',
            ):
                payload.pop(key, None)
        if not self._observation_images_support_ai_crop_custom():
            payload.pop('ai_crop_is_custom', None)
        if self._observation_images_support_upload_metadata():
            # Upload metadata describes the uploaded bytes. Only the upload
            # path knows it (the local images table has no such columns), so
            # send a value only when the caller supplied one: a metadata
            # PATCH must never NULL out what the uploader recorded.
            for key in _IMG_UPLOAD_META_COLS:
                if img.get(key) is not None:
                    payload[key] = img.get(key)
        if self._observation_images_support_storage_exif_safe():
            payload['storage_exif_safe'] = True

        existing_id = self._resolve_existing_image_for_push(img, obs_cloud_id, remote_row=remote_row)
        if existing_id and (str((remote_row or {}).get('id') or '').strip() != str(existing_id) or str(
                (remote_row or {}).get('observation_id') or obs_cloud_id).strip() != str(obs_cloud_id).strip()):
            # Every existing-row PATCH is shaped against the live cloud row:
            # a caller without it (Refresh, recovery) gets it fetched here.
            rows = self._get(
                f'observation_images?id=eq.{existing_id}&user_id=eq.{self.user_id}&select=*&limit=1'
            )
            remote_row = dict(rows[0]) if rows else None
        if existing_id:
            if remote_row is None or str(remote_row.get('id') or '').strip() != str(existing_id):
                raise CloudSyncError(
                    f'image {img.get("id")}: no cloud row to compare for {existing_id}; '
                    'refusing a blind metadata PATCH'
                )
            _preserve_unedited_remote_image_values(
                payload, img, remote_row,
                captured_at_pull_injected=_captured_at_is_pull_injected(img),
            )
        restore_source_id = _explicit_image_restore_source(img['id'])
        sent_body: dict = {}
        if existing_id:
            # One decision for this row; a reviewed or held row raises
            # ChildOpHeld (the review is recorded on the row).
            # The resolution's authority only for a photo its user chose
            # (S4 bridge until S5's token); every other photo is automatic.
            chosen = bool(getattr(self, '_explicit_conflict_resolution', False)) and in_resolution_scope() \
                and _safe_int(img.get('id')) in local_metadata_chosen_ids()
            cloud_id, sent_body = push_linked_photo(
                self, img, obs_cloud_id, payload, remote_row,
                authority=RESOLUTION if chosen else AUTOMATIC, chosen_local=chosen, attached=attached,
            )
        else:
            # State L0: POST with the committed key, or link this database's
            # own copy without a write (recorded for the caller, which then
            # reuses its reserved storage_path and never deletes it).
            cloud_id, adopted = create_child_row(
                self,
                'observation_images',
                img,
                payload,
                parent_cloud_id=obs_cloud_id,
                content_matches=lambda remote: _image_create_content_matches(self, img, remote),
                summary=_cloud_sync_current_summary(),
            )
            if adopted is not None:
                # Linked without a write to the adopted row.
                remember_adopted_child(self, 'observation_images', cloud_id, adopted)
                normalized_key = _normalize_cloud_media_key(adopted.get('storage_path'))
                if normalized_key:
                    self._cloud_image_storage_key_cache[str(cloud_id)] = normalized_key
                if normalized_key and not is_legacy_link(adopted):
                    # A crash between this create and the parent's media-key
                    # PATCH leaves the parent without a cover. A legacy link
                    # receives no write at all.
                    self._restore_missing_observation_media_keys(
                        obs_cloud_id, normalized_key, img.get('sort_order'),
                    )
                if restore_source_id:
                    _clear_explicit_image_restore_source(img['id'])
                return cloud_id
        if cloud_id and restore_source_id:
            _clear_explicit_image_restore_source(img['id'])
        normalized_key = _normalize_cloud_media_key(payload.get('storage_path'))
        if cloud_id and normalized_key:
            self._cloud_image_storage_key_cache[str(cloud_id)] = normalized_key
            if not existing_id or {'storage_path', 'sort_order'} & set(sent_body):
                # A key this push created or attached, or a photo it moved
                # to the front: the parent's cover follows it. A linked row
                # this push did not write gets no cover write.
                self._set_observation_media_keys(obs_cloud_id, normalized_key, img.get('sort_order'))
        return cloud_id

    def set_image_original_storage_path(self, cloud_image_id: str, original_storage_path: str) -> None:
        normalized_id = str(cloud_image_id or '').strip()
        normalized_key = _normalize_cloud_media_key(original_storage_path)
        if not normalized_id or not normalized_key:
            return
        if not self._observation_images_support_original_storage_path():
            return
        self._patch(
            f'observation_images?id=eq.{normalized_id}&user_id=eq.{self.user_id}',
            {'original_storage_path': normalized_key}, write='photo.storage_keys',
        )

    def set_image_storage_path(
        self,
        cloud_image_id: str,
        storage_path: str,
        *,
        upload_meta: dict | None = None,
    ) -> None:
        """Attach a confirmed derivative object key to one owned image row.

        This is the post-upload confirmation write: the bytes behind
        ``storage_path`` must already exist. For binding a key BEFORE bytes
        are sent (the metadata-anchor → byte-backed promotion), use
        :meth:`reserve_image_storage_path_for_promotion` /
        :meth:`release_image_storage_path_reservation` instead — those are
        conditional and rollback-safe; this method is not.
        """
        normalized_id = str(cloud_image_id or '').strip()
        normalized_key = _normalize_cloud_media_key(storage_path)
        if not normalized_id or not normalized_key:
            raise CloudSyncError('Missing cloud image id or storage path')
        payload = {'storage_path': normalized_key}
        if self._observation_images_support_upload_metadata():
            for key in _IMG_UPLOAD_META_COLS:
                if key in (upload_meta or {}):
                    payload[key] = (upload_meta or {}).get(key)
        self._patch(
            f'observation_images?id=eq.{normalized_id}&user_id=eq.{self.user_id}',
            payload, write='photo.storage_keys',
        )

    def reserve_image_storage_path_for_promotion(
        self,
        cloud_image_id: str,
        storage_path: str,
    ) -> bool:
        """Pre-upload key reservation for the anchor → byte-backed promotion.

        Binds the intended Worker key to one EXISTING owned
        ``observation_images`` row so the Worker's storage_path check can
        pass for the byte upload that follows. Owner-scoped and conditional
        on ``storage_path IS NULL``: a row that is already byte-backed (or
        was reserved by a concurrent writer) is never overwritten. Returns
        True when exactly this bare-anchor row was reserved, False when no
        row matched the conditions.

        This is NOT the post-upload confirmation — bytes do not exist yet
        when this runs. See :meth:`set_image_storage_path` for attaching a
        confirmed key, and :meth:`release_image_storage_path_reservation`
        for the failure rollback.
        """
        normalized_id = str(cloud_image_id or '').strip()
        normalized_key = _normalize_cloud_media_key(storage_path)
        if not normalized_id or not normalized_key:
            raise CloudSyncError('Missing cloud image id or storage path for reservation')
        path = (
            f'observation_images?id=eq.{normalized_id}'
            f'&user_id=eq.{self.user_id}'
            f'&storage_path=is.null'
        )
        rows = self._patch(path, {'storage_path': normalized_key}, write='photo.key_reservation', returning=True)
        return bool(rows)

    def release_image_storage_path_reservation(
        self,
        cloud_image_id: str,
        reserved_key: str,
    ) -> bool:
        """Rollback of :meth:`reserve_image_storage_path_for_promotion`.

        Restores ``storage_path`` to NULL only when the row still carries
        the exact key reserved by this attempt, so a concurrently confirmed
        upload (or another writer's key) is never wiped back to a bare
        anchor. Never deletes the row. Returns True when the reservation
        was released, False when the row no longer carried the key.
        """
        normalized_id = str(cloud_image_id or '').strip()
        normalized_key = _normalize_cloud_media_key(reserved_key)
        if not normalized_id or not normalized_key:
            raise CloudSyncError('Missing cloud image id or reserved key for release')
        path = (
            f'observation_images?id=eq.{normalized_id}'
            f'&user_id=eq.{self.user_id}'
            f'&storage_path=eq.{_encode_postgrest_filter_value(normalized_key)}'
        )
        rows = self._patch(path, {'storage_path': None}, write='photo.key_reservation', returning=True)
        return bool(rows)

    def upload_image_file(
        self,
        local_path: str,
        obs_cloud_id: str,
        img_cloud_id: str,
        storage_path: str | None = None,
        upload_meta: dict | None = None,
        result_meta: dict | None = None,
        *,
        observation_id: int | None = None,
        image_id: int | None = None,
        recovery_authorized: bool = False,
    ) -> str | None:
        """Upload file to Cloudflare R2. Returns the relative media key or None if missing."""
        path = Path(local_path)
        if not path.exists():
            return None

        # Stage 1: byte-storage gate at the client boundary. Fails closed on
        # missing identity — callers on the normal path MUST pass both
        # ``observation_id`` and ``image_id`` so the gate can consult
        # ``cloud_image_bytes_desired``. A caller that omits either identity
        # kwarg is treated as a silent-bypass attempt and refused with the
        # same error the desired-state check would raise. Recovery flows
        # opt in explicitly via ``recovery_authorized=True`` and are the
        # sole intentional exception; when authorized, missing ids are
        # tolerated for auditability of the recovery adapter (which does
        # pass ids in practice).
        gate_obs = _safe_int(observation_id)
        gate_image = _safe_int(image_id)
        if not recovery_authorized:
            if gate_obs <= 0 or gate_image <= 0:
                raise CloudImageBytesNotDesiredError(
                    "cloud image bytes require observation_id and image_id "
                    "on the normal upload path; recovery_authorized=True is "
                    f"the only intentional exception (obs={observation_id!r} "
                    f"image={image_id!r})"
                )
            if not cloud_image_bytes_desired(gate_obs, gate_image):
                raise CloudImageBytesNotDesiredError(
                    f"cloud image bytes not desired: obs={gate_obs} image={gate_image}"
                )

        storage_path = _normalize_cloud_media_key(
            storage_path or self._build_storage_path(obs_cloud_id, img_cloud_id, local_path)
        )
        cache_control = 'public, max-age=31536000, immutable'
        meta = dict(upload_meta or {})
        print(
            '[cloud_sync] Uploading cloud image request '
            f'obs={_safe_int(meta.get("observation_id")) or obs_cloud_id or "?"} '
            f'image={_safe_int(meta.get("image_id")) or img_cloud_id or "?"} '
            f'storage_path={storage_path}'
        )

        with tempfile.TemporaryDirectory(prefix='sporely_cloud_upload_') as temp_dir_name:
            temp_dir = Path(temp_dir_name)
            worker_base_url = media_worker_base_url()
            try:
                prepared_path, source_width, source_height, stored_width, stored_height, encoding_format, encoding_quality = _prepare_cloud_image_upload_file(
                    str(path),
                    temp_dir,
                    _safe_int(img_cloud_id, default=0) or 0,
                    meta,
                )
            except Exception as exc:
                if is_image_too_large_for_plan_error(exc):
                    raise CloudSyncError(
                        _format_cloud_image_too_large_error(
                            path,
                            meta,
                            exc,
                            upload_variant='full',
                            storage_key=storage_path,
                            content_type='image/webp',
                            prepared_path_suffix='.webp',
                            worker_base_url=worker_base_url,
                        )
                    ) from exc
                raise
            mime = _content_type_for_path(prepared_path)
            prepared_path_suffix = prepared_path.suffix.lower() or '.webp'
            upload_policy = _cloud_upload_policy_from_meta(meta)
            quality_profile = str(upload_policy.get('qualityProfile') or 'standard').strip().lower() or 'standard'
            upload_mode = str(upload_policy.get('uploadMode') or 'full').strip().lower() or 'full'
            cloud_plan = str(upload_policy.get('cloudPlan') or ('pro' if quality_profile == 'high' else 'free'))
            stored_bytes = prepared_path.stat().st_size
            common_metadata = {
                'user_id': self.user_id,
                'uploaded_at': datetime.now(timezone.utc).isoformat(),
                'uploaded_by': self.user_id,
                'upload_mode': upload_mode,
                'upload_variant': 'full',
                'cloud_plan': cloud_plan,
                'quality_profile': quality_profile,
                'encoding_quality': '' if encoding_quality is None else str(encoding_quality),
                'encoding_format': encoding_format,
                'source_width': str(source_width),
                'source_height': str(source_height),
                'stored_width': str(stored_width),
                'stored_height': str(stored_height),
                'stored_bytes': str(stored_bytes),
            }
            if result_meta is not None:
                result_meta.update({
                    'upload_mode': upload_mode,
                    'source_width': source_width,
                    'source_height': source_height,
                    'stored_width': stored_width,
                    'stored_height': stored_height,
                    'stored_bytes': stored_bytes,
                })

            try:
                worker = self._get_media_worker()
                worker_base_url = str(getattr(worker, 'base_url', worker_base_url) or worker_base_url).strip().rstrip('/')
                upload_response = worker.put_file(
                    prepared_path,
                    storage_path,
                    content_type=mime,
                    cache_control=cache_control,
                    timeout=120,
                    upload_meta=common_metadata,
                    options={
                        'imageId': img_cloud_id,
                        'uploadMode': upload_mode,
                        'uploadVariant': 'full',
                        'cloudPlan': cloud_plan,
                        'qualityProfile': quality_profile,
                        'encodingQuality': encoding_quality,
                        'encodingFormat': encoding_format,
                        'sourceWidth': source_width,
                        'sourceHeight': source_height,
                        'storedWidth': stored_width,
                        'storedHeight': stored_height,
                    }, write='media.upload',
                )
                _increment_sync_summary(_cloud_sync_current_summary(), 'storage_quota_delta_rpc_calls')
                confirmed_key = _normalize_cloud_media_key(str((upload_response or {}).get('key') or storage_path))
                if not confirmed_key:
                    raise CloudSyncError('Worker upload did not return a storage key')
                storage_path = confirmed_key
            except Exception as exc:
                if is_image_too_large_for_plan_error(exc):
                    raise CloudSyncError(
                        _format_cloud_image_too_large_error(
                            path,
                            meta,
                            exc,
                            upload_variant='full',
                            storage_key=storage_path,
                            content_type=mime,
                            prepared_path_suffix=prepared_path_suffix,
                            worker_base_url=worker_base_url,
                        )
                    ) from exc
                if is_webp_support_required_for_cloud_media_upload_error(exc):
                    raise CloudSyncError(WEBP_REQUIRED_FOR_CLOUD_MEDIA_UPLOAD_MESSAGE) from exc
                raise CloudSyncError(f'Media upload failed: {exc}') from exc
            # Bytes stored; the image row has not yet confirmed them.
            sync_fault_point('after_upload', table='observation_images')

            # Generate the single cloud thumbnail variant used by web and desktop.
            try:
                with Image.open(prepared_path) as img:
                    img = ImageOps.exif_transpose(img)
                    if img.mode in ('RGBA', 'LA'):
                        background = Image.new('RGB', img.size, (255, 255, 255))
                        if img.mode == 'RGBA':
                            background.paste(img, mask=img.split()[3])
                        else:
                            background.paste(img, mask=img.split()[1])
                        img = background
                    elif img.mode != 'RGB':
                        img = img.convert('RGB')

                    orig_w, orig_h = img.size
                    scale = min(1.0, _CLOUD_THUMB_MAX_EDGE / max(orig_w, orig_h))
                    target_w = max(1, int(orig_w * scale))
                    target_h = max(1, int(orig_h * scale))

                    variant_path = media_variant_key(storage_path, 'thumb')
                    thumb_worker_base_url = media_worker_base_url()
                    thumb_prepared_suffix = Path(variant_path).suffix.lower() or '.webp'
                    thumb_mime = mime
                    img_resized = img.resize((target_w, target_h), Image.Resampling.LANCZOS)
                    buffer = io.BytesIO()
                    thumb_format, thumb_mime, thumb_options = _cloud_thumb_save_format(prepared_path)
                    img_resized.save(buffer, format=thumb_format, **thumb_options)
                    thumb_quality = thumb_options.get('quality')
                    thumb_metadata = {
                        'user_id': self.user_id,
                        'uploaded_at': common_metadata['uploaded_at'],
                        'uploaded_by': self.user_id,
                        'upload_mode': upload_mode,
                        'upload_variant': 'thumb',
                        'cloud_plan': cloud_plan,
                        'quality_profile': quality_profile,
                        'encoding_quality': '' if thumb_quality is None else str(thumb_quality),
                        'encoding_format': thumb_mime,
                        'source_width': str(source_width),
                        'source_height': str(source_height),
                        'stored_width': str(target_w),
                        'stored_height': str(target_h),
                        'stored_bytes': str(len(buffer.getvalue())),
                    }
                    thumb_worker_base_url = media_worker_base_url()
                    thumb_prepared_suffix = Path(variant_path).suffix.lower() or '.webp'
                    worker = self._get_media_worker()
                    thumb_worker_base_url = str(getattr(worker, 'base_url', media_worker_base_url()) or media_worker_base_url()).strip().rstrip('/')
                    thumb_response = worker.put_bytes(
                        buffer.getvalue(),
                        variant_path,
                        content_type=thumb_mime,
                        cache_control=cache_control,
                        timeout=60,
                        upload_meta=thumb_metadata,
                        options={
                            'imageId': img_cloud_id,
                            'uploadMode': upload_mode,
                            'uploadVariant': 'thumb',
                            'cloudPlan': cloud_plan,
                            'qualityProfile': quality_profile,
                            'encodingQuality': thumb_quality,
                            'encodingFormat': thumb_mime,
                            'sourceWidth': source_width,
                            'sourceHeight': source_height,
                            'storedWidth': target_w,
                            'storedHeight': target_h,
                        }, write='media.upload',
                    )
                    _increment_sync_summary(_cloud_sync_current_summary(), 'storage_quota_delta_rpc_calls')
                    confirmed_thumb_key = _normalize_cloud_media_key(str((thumb_response or {}).get('key') or variant_path))
                    if confirmed_thumb_key != _normalize_cloud_media_key(variant_path):
                        raise CloudSyncError('Worker thumbnail upload returned an unexpected storage key')
            except Exception as e:
                if is_image_too_large_for_plan_error(e):
                    raise CloudSyncError(
                        _format_cloud_image_too_large_error(
                            path,
                            meta,
                            e,
                            upload_variant='thumb',
                            storage_key=variant_path,
                            content_type=thumb_mime,
                            prepared_path_suffix=thumb_prepared_suffix,
                            worker_base_url=thumb_worker_base_url,
                        )
                    ) from e
                raise CloudSyncError(f'Media thumbnail upload failed: {e}') from e

        _increment_sync_summary(_cloud_sync_current_summary(), 'images_uploaded')
        return storage_path

    def upload_original_image_file(
        self,
        local_path: str,
        obs_cloud_id: str,
        img_cloud_id: str,
        storage_path: str | None = None,
        upload_meta: dict | None = None,
        *,
        observation_id: int | None = None,
        image_id: int | None = None,
        recovery_authorized: bool = False,
    ) -> str | None:
        """Upload a full-resolution original file to cloud storage as WebP."""
        path = Path(local_path)
        if not path.exists():
            return None

        # Stage 1: byte-storage gate at the client boundary. Fails closed on
        # missing identity — identical rules to ``upload_image_file``.
        # Identity in ``upload_meta`` alone is diagnostic labelling and
        # does not satisfy the identity requirement. Recovery flows opt in
        # via ``recovery_authorized=True``.
        gate_obs = _safe_int(observation_id)
        gate_image = _safe_int(image_id)
        if not recovery_authorized:
            if gate_obs <= 0 or gate_image <= 0:
                raise CloudImageBytesNotDesiredError(
                    "cloud original bytes require observation_id and image_id "
                    "on the normal upload path; recovery_authorized=True is "
                    f"the only intentional exception (obs={observation_id!r} "
                    f"image={image_id!r})"
                )
            if not cloud_image_bytes_desired(gate_obs, gate_image):
                raise CloudImageBytesNotDesiredError(
                    f"cloud original bytes not desired: obs={gate_obs} image={gate_image}"
                )

        storage_path = _normalize_cloud_media_key(
            storage_path or self._build_original_storage_path(obs_cloud_id, img_cloud_id, local_path)
        )
        if not storage_path:
            return None

        cache_control = 'public, max-age=31536000, immutable'
        meta = dict(upload_meta or {})
        print(
            '[cloud_sync] Uploading cloud original image request '
            f'obs={_safe_int(meta.get("observation_id")) or obs_cloud_id or "?"} '
            f'image={_safe_int(meta.get("image_id")) or img_cloud_id or "?"} '
            f'storage_path={storage_path}'
        )
        with tempfile.TemporaryDirectory(prefix='sporely_cloud_upload_') as temp_dir_name:
            temp_dir = Path(temp_dir_name)
            worker_base_url = media_worker_base_url()
            try:
                prepared_path, source_width, source_height, stored_width, stored_height, encoding_format, encoding_quality = _prepare_cloud_image_upload_file(
                    str(path),
                    temp_dir,
                    _safe_int(img_cloud_id, default=0) or 0,
                    meta,
                )
            except Exception as exc:
                if is_image_too_large_for_plan_error(exc):
                    raise CloudSyncError(
                        _format_cloud_image_too_large_error(
                            path,
                            meta,
                            exc,
                            upload_variant='original',
                            storage_key=storage_path,
                            content_type='image/webp',
                            prepared_path_suffix='.webp',
                            worker_base_url=worker_base_url,
                        )
                    ) from exc
                if is_webp_support_required_for_cloud_media_upload_error(exc):
                    raise CloudSyncError(WEBP_REQUIRED_FOR_CLOUD_MEDIA_UPLOAD_MESSAGE) from exc
                raise

            content_type = _content_type_for_path(prepared_path)
            prepared_path_suffix = prepared_path.suffix.lower() or '.webp'
            upload_policy = _cloud_upload_policy_from_meta(meta)
            quality_profile = str(upload_policy.get('qualityProfile') or 'standard').strip().lower() or 'standard'
            cloud_plan = str(upload_policy.get('cloudPlan') or ('pro' if quality_profile == 'high' else 'free'))
            stored_bytes = prepared_path.stat().st_size
            common_metadata = {
                'user_id': self.user_id,
                'uploaded_at': datetime.now(timezone.utc).isoformat(),
                'uploaded_by': self.user_id,
                'upload_mode': 'full',
                'upload_variant': 'original',
                'cloud_plan': cloud_plan,
                'quality_profile': quality_profile,
                'encoding_quality': '' if encoding_quality is None else str(encoding_quality),
                'encoding_format': encoding_format,
                'source_width': str(source_width),
                'source_height': str(source_height),
                'stored_width': str(stored_width),
                'stored_height': str(stored_height),
                'stored_bytes': str(stored_bytes),
                'source_role': str(meta.get('source_role') or '').strip(),
                'source_kind': str(meta.get('source_kind') or '').strip(),
            }

            try:
                worker = self._get_media_worker()
                worker_base_url = str(getattr(worker, 'base_url', worker_base_url) or worker_base_url).strip().rstrip('/')
                upload_response = worker.put_file(
                    prepared_path,
                    storage_path,
                    content_type=content_type,
                    cache_control=cache_control,
                    timeout=120,
                    upload_meta=common_metadata,
                    options={
                        'imageId': img_cloud_id,
                        'uploadMode': 'full',
                        'uploadVariant': 'original',
                        'cloudPlan': cloud_plan,
                        'qualityProfile': quality_profile,
                        'encodingQuality': encoding_quality,
                        'encodingFormat': encoding_format,
                        'sourceWidth': source_width,
                        'sourceHeight': source_height,
                        'storedWidth': stored_width,
                        'storedHeight': stored_height,
                    }, write='media.upload_original',
                )
                _increment_sync_summary(_cloud_sync_current_summary(), 'storage_quota_delta_rpc_calls')
                confirmed_key = _normalize_cloud_media_key(str((upload_response or {}).get('key') or storage_path))
                if not confirmed_key:
                    raise CloudSyncError('Worker upload did not return a storage key')
                storage_path = confirmed_key
            except Exception as exc:
                if is_image_too_large_for_plan_error(exc):
                    raise CloudSyncError(
                        _format_cloud_image_too_large_error(
                            path,
                            meta,
                            exc,
                            upload_variant='original',
                            storage_key=storage_path,
                            content_type=content_type,
                            prepared_path_suffix=prepared_path_suffix,
                            worker_base_url=worker_base_url,
                        )
                    ) from exc
                if is_webp_support_required_for_cloud_media_upload_error(exc):
                    raise CloudSyncError(WEBP_REQUIRED_FOR_CLOUD_MEDIA_UPLOAD_MESSAGE) from exc
                raise CloudSyncError(f'Original media upload failed: {exc}') from exc

        return storage_path

    def _download_public_media_file(self, storage_path: str, dest_path: str | Path, *, timeout: int = 120) -> Path:
        storage_key = _normalize_cloud_media_key(storage_path)
        if not storage_key:
            raise CloudSyncError('Missing storage path')
        public_url = self._get_media_worker().public_url(storage_key)
        if not public_url:
            raise CloudSyncError('Missing public media URL')
        destination = Path(dest_path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        session = requests.Session()
        response = session.get(public_url, stream=True, timeout=timeout)
        try:
            if not response.ok:
                raise CloudSyncError(f'Public media download failed ({response.status_code})')
            content_type = str(response.headers.get('content-type') or '').strip().lower()
            if content_type and not content_type.startswith('image/') and content_type != 'application/octet-stream':
                raise CloudSyncError(f'Public media download returned non-image content ({content_type})')
            with destination.open('wb') as handle:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        handle.write(chunk)
            return destination
        finally:
            try:
                response.close()
            except Exception:
                pass

    # ── Pull new web observations ─────────────────────────────────────────

    def pull_web_observations(self, after_iso: str | None = None) -> list[dict]:
        """Fetch the owner's cloud observations from every client, oldest first.

        Integer local ids are never cloud identities, so this read does not
        filter on ``desktop_id``; the cloud inbox drops the rows this database
        already holds (``remote_observations_not_on_this_desktop``).
        """
        def _path(select: str) -> str:
            qs = (
                f'observations?user_id=eq.{self.user_id}'
                f'&order=created_at.asc,id.asc&select={select}'
            )
            if after_iso:
                qs += f'&created_at=gt.{_encode_postgrest_filter_value(after_iso)}'
            return qs

        return self._read_observation_rows(self._get_paginated, _path)

    def pull_image_metadata(self, obs_cloud_id: str, include_deleted_for_sync: bool = False) -> list[dict]:
        cloud_value = str(obs_cloud_id or '').strip()
        if not cloud_value:
            return []

        path = f'observation_images?observation_id=eq.{cloud_value}&user_id=eq.{self.user_id}'
        if not include_deleted_for_sync:
            path += '&deleted_at=is.null'

        rows = self._read_observation_image_rows(
            self._get, lambda select: f'{path}&select={select}',
        )
        image_rows = [dict(row or {}) for row in (rows or [])]
        if include_deleted_for_sync:
            return image_rows
        return [
            row
            for row in image_rows
            if not str(row.get('deleted_at') or '').strip()
        ]

    def get_observation_child_inventory(self, obs_cloud_id) -> dict | None:
        """One observation's row with every photo and measurement row of it
        (tombstones included, each with its ``row_version``), read in one
        snapshot by the D6 RPC (sporely-web ``20261218120000``).

        ``None`` when the observation is not this account's (or the account
        is being erased): never an empty inventory. A refused set is returned
        as ``{"observation": ..., "complete": False, "reason": ...}`` with no
        child lists (``foreign_child``, ``too_large``): no coherent read; the
        caller leaves its work pending. Read-only."""
        answer = self._rpc('get_observation_child_inventory', {'p_observation_id': int(obs_cloud_id)})
        if answer is None:
            return None
        if not isinstance(answer, dict) or not isinstance(answer.get('observation'), dict):
            raise CloudSyncError(f'child inventory of observation {obs_cloud_id}: malformed answer')
        if answer.get('complete') is not True:
            return {'observation': dict(answer['observation']), 'complete': False,
                    'reason': str(answer.get('reason') or 'incomplete')}
        images, measurements = answer.get('images'), answer.get('measurements')
        if not isinstance(images, list) or not isinstance(measurements, list):
            raise CloudSyncError(f'child inventory of observation {obs_cloud_id}: malformed answer')
        return {'observation': dict(answer['observation']), 'complete': True,
                'images': [dict(row) for row in images], 'measurements': [dict(row) for row in measurements]}

    def child_versions_ready(self) -> bool:
        """Whether the server has D6 option B (child ``row_version`` and the
        inventory RPC, one migration): the one capability check child sync
        requires. ``False`` only when the server proves the RPC missing; any
        other failure raises. A positive answer is cached."""
        if getattr(self, '_child_versions_ready', False):
            return True
        try:
            self.get_observation_child_inventory(0)       # no observation 0: NULL
        except CloudSyncError as exc:
            # PostgREST's PGRST202 names the schema cache, so the read
            # transport retries it as transient; its text is on the cause.
            _code, texts = _collect_sync_error_details(exc)
            if _MISSING_CHILD_INVENTORY_RPC_PATTERN.search(' '.join(texts).lower()):
                return False
            raise
        self._child_versions_ready = True
        return True

    def pull_observation_identifications(self, obs_cloud_id: str) -> list[dict]:
        cloud_value = str(obs_cloud_id or '').strip()
        if not cloud_value:
            return []
        try:
            return [
                dict(row or {})
                for row in self._get(
                    f'observation_identifications?observation_id=eq.{cloud_value}&user_id=eq.{self.user_id}&order=created_at.desc,id.desc&select={_OBSERVATION_IDENTIFICATION_SELECT_COLUMNS}'
                )
            ]
        except Exception as exc:
            message = str(exc or '').lower()
            if 'observation_identifications' in message and (
                'could not find the table' in message
                or 'does not exist' in message
            ):
                return []
            if 'schema cache' in message or 'pgrst002' in message or 'pgrst003' in message:
                raise CloudTemporarilyUnavailableError(_CLOUD_TEMPORARILY_UNAVAILABLE_MESSAGE) from exc
            raise

    def pull_measurements_for_images(self, image_cloud_ids: list[str]) -> list[dict]:
        profiler = _cloud_sync_current_profiler()
        image_ids = [str(image_id or '').strip() for image_id in (image_cloud_ids or []) if str(image_id or '').strip()]
        all_rows: list[dict] = []
        success = False
        batch_size = _CLOUD_SYNC_IN_BATCH_SIZE
        request_count = 0
        fetch_start = _cloud_sync_perf_counter()
        try:
            if not image_ids:
                success = True
                return []
            batch_total = (len(image_ids) + batch_size - 1) // batch_size
            print(
                f'[cloud_sync] measurement fetch: start image_ids={len(image_ids)} '
                f'batch_size={batch_size} batches={batch_total}',
                flush=True,
            )
            for batch_index, i in enumerate(range(0, len(image_ids), batch_size)):
                chunk = image_ids[i:i + batch_size]
                ids_str = ','.join(chunk)
                batch_start = _cloud_sync_perf_counter()
                rows = self._read_spore_measurement_rows(
                    self._get_paginated,
                    lambda select, ids_str=ids_str: (
                        f'spore_measurements?image_id=in.({ids_str})'
                        f'&user_id=eq.{self.user_id}'
                        f'&order=measured_at.asc,id.asc'
                        f'&select={select}'
                    ),
                )
                request_count += 1
                all_rows.extend(rows)
                batch_elapsed = _cloud_sync_perf_counter() - batch_start
                if batch_elapsed >= _CLOUD_SYNC_SLOW_STEP_SECONDS:
                    print(
                        f'[cloud_sync] measurement fetch: slow batch '
                        f'{batch_index + 1}/{batch_total} ids={len(chunk)} '
                        f'rows={len(rows)} duration={batch_elapsed * 1000:.0f}ms',
                        flush=True,
                    )
            success = True
            return all_rows
        finally:
            print(
                f'[cloud_sync] measurement fetch: complete requests={request_count} '
                f'rows={len(all_rows)} '
                f'duration={(_cloud_sync_perf_counter() - fetch_start) * 1000:.0f}ms',
                flush=True,
            )
            if profiler is not None:
                try:
                    profiler.record_pull_measurements_for_images(len(all_rows) if success else 0)
                except Exception:
                    pass

    def pull_bulk_image_metadata(self, obs_cloud_ids: list[str]) -> list[dict]:
        profiler = _cloud_sync_current_profiler()
        all_images: list[dict] = []
        success = False
        try:
            if not obs_cloud_ids:
                success = True
                return []
            for i in range(0, len(obs_cloud_ids), _CLOUD_SYNC_IN_BATCH_SIZE):
                chunk = obs_cloud_ids[i:i + _CLOUD_SYNC_IN_BATCH_SIZE]
                ids_str = ','.join(chunk)
                # Deterministic id.asc order + real pagination — without paging
                # the response is silently truncated at db-max-rows=1000, which
                # drops entire observations at the tail of a large batch and
                # leaves them with an empty images list.
                rows = self._read_observation_image_rows(
                    self._get_paginated,
                    lambda select, ids_str=ids_str: (
                        f'observation_images?observation_id=in.({ids_str})'
                        f'&user_id=eq.{self.user_id}'
                        f'&order=id.asc'
                        f'&select={select}'
                    ),
                )
                all_images.extend(rows)
            success = True
            return all_images
        finally:
            if profiler is not None:
                try:
                    profiler.record_pull_bulk_image_metadata(len(all_images) if success else 0)
                except Exception:
                    pass

    def list_image_changes_since(self, cursor_ts: str, cursor_id: str) -> list[dict]:
        """Cheap probe: observation_images rows updated since cursor (updated_at-based).

        Uses the server-maintained updated_at column (added via migration:
        every INSERT, metadata UPDATE, soft-delete, and restore advances it;
        clients cannot spoof it). Ordered by (updated_at, id) to allow exact
        tie-breaking with no timestamp loss.
        """
        if not cursor_ts:
            return []
        rows = self._get_paginated(
            f'observation_images?user_id=eq.{self.user_id}'
            f'&updated_at=gte.{_encode_postgrest_filter_value(cursor_ts)}'
            f'&select=id,observation_id,updated_at'
            f'&order=updated_at.asc,id.asc'
        )
        result = []
        for row in rows:
            ts = str(row.get('updated_at') or '')
            rid = str(row.get('id', ''))
            # Strict client-side filter: keep rows strictly after the cursor
            # position, handling identical-ts tie-breaking by numeric id.
            if ts > cursor_ts or (
                ts == cursor_ts
                and _child_change_cursor_id_key(rid) > _child_change_cursor_id_key(cursor_id)
            ):
                result.append(row)
        return result

    def list_measurement_changes_since(self, cursor_ts: str, cursor_id: str) -> list[dict]:
        """Cheap probe: spore_measurements rows updated since cursor."""
        if not cursor_ts:
            return []
        rows = self._get_paginated(
            f'spore_measurements?user_id=eq.{self.user_id}'
            f'&measured_at=gte.{_encode_postgrest_filter_value(cursor_ts)}'
            f'&select=id,image_id,measured_at'
            f'&order=measured_at.asc,id.asc'
        )
        result = []
        for row in rows:
            ts = str(row.get('measured_at') or '')
            if (ts, _child_change_cursor_id_key(row.get('id', ''))) > (
                cursor_ts, _child_change_cursor_id_key(cursor_id)
            ):
                result.append(row)
        if not result:
            return result
        # Map image_id -> observation_id
        image_ids = list({str(r['image_id']) for r in result if r.get('image_id')})
        obs_map: dict[str, str] = {}
        batch_size = 100
        for i in range(0, len(image_ids), batch_size):
            chunk = image_ids[i:i + batch_size]
            ids_str = ','.join(chunk)
            img_rows = self._get(
                f'observation_images?id=in.({ids_str})'
                f'&user_id=eq.{self.user_id}'
                f'&select=id,observation_id'
            )
            for img in (img_rows or []):
                obs_map[str(img.get('id', ''))] = str(img.get('observation_id', ''))
        for row in result:
            row['observation_id'] = obs_map.get(str(row.get('image_id', '')))
        return result

    def search_community_spore_datasets(
        self,
        genus: str,
        species: str,
        limit: int = 50,
    ) -> list[dict]:
        payload = {
            'p_genus': str(genus or '').strip(),
            'p_species': str(species or '').strip(),
            'p_limit': int(limit or 50),
        }
        rows = self._rpc('search_community_spore_datasets', payload)
        return rows if isinstance(rows, list) else []

    def get_community_spore_dataset(self, observation_id: int) -> dict | None:
        rows = self._rpc(
            'get_community_spore_dataset',
            {'p_observation_id': int(observation_id)},
        )
        if isinstance(rows, list):
            return rows[0] if rows else None
        return rows if isinstance(rows, dict) else None

    def community_spore_taxon_summary(self, genus: str, species: str) -> dict | None:
        rows = self._rpc(
            'community_spore_taxon_summary',
            {
                'p_genus': str(genus or '').strip(),
                'p_species': str(species or '').strip(),
            },
        )
        if isinstance(rows, list):
            return rows[0] if rows else None
        return rows if isinstance(rows, dict) else None

    def search_public_reference_values(
        self,
        genus: str,
        species: str,
        limit: int = 50,
    ) -> list[dict]:
        payload = {
            'p_genus': str(genus or '').strip(),
            'p_species': str(species or '').strip(),
            'p_limit': int(limit or 50),
        }
        rows = self._rpc('search_public_reference_values', payload)
        return rows if isinstance(rows, list) else []

    def soft_delete_image(self, cloud_image_id: str, deleted_at: str | None) -> None:
        """Mark one cloud image row as deleted without removing storage objects."""
        normalized_id = str(cloud_image_id or '').strip()
        if not normalized_id:
            raise CloudSyncError('Missing cloud image id')
        deleted_at_text = str(deleted_at or '').strip() or datetime.now(timezone.utc).isoformat()
        rows = self._get(
            f'observation_images?id=eq.{normalized_id}&user_id=eq.{self.user_id}'
            f'&select=id,deleted_at,observation_id&limit=1'
        )
        if not rows:
            raise CloudSyncError(f'Cloud image {normalized_id} not found')
        # The photo is deleted only under the observation it was queued for
        # (a photo the web moved since is not this removal's to delete).
        queued = get_image_tombstones_by_deleted_cloud_id([normalized_id]).get(normalized_id) or {}
        parent = str(queued.get('deleted_observation_cloud_id') or '').strip()
        current_parent = str((rows[0] or {}).get('observation_id') or '').strip()
        if parent and current_parent and current_parent != parent:
            raise CloudSyncError(
                f'Cloud image {normalized_id} moved to another observation; its removal is not sent'
            )
        self._patch(
            f'observation_images?id=eq.{normalized_id}&user_id=eq.{self.user_id}'
            + (f'&observation_id=eq.{parent}' if parent else ''),
            {'deleted_at': deleted_at_text}, write='photo.tombstone',
        )

    def push_measurement(
        self,
        meas: dict,
        cloud_image_id: str,
        *,
        remote_measurement_cache: dict[str, dict] | None = None,
        sync_summary: dict[str, int] | None = None,
        chosen_local: bool = False,
    ) -> str:
        """Create or update one spore measurement row. Returns cloud UUID.

        Linked (L2): the row is verified by its ``cloud_id`` under
        ``cloud_image_id`` and PATCHed by id only when it differs; it is never
        re-parented, and never re-created when its cloud copy is gone
        (:class:`ChildAdoptionConflictError`). Unlinked (L0): created with its
        committed ``sync_key`` under a committed parent image, or linked to
        this database's own copy without a write (``create_child_row``). The
        payload never carries an identity: ``sync_key`` only on the create.
        """
        summary = sync_summary or _cloud_sync_current_summary()
        storage_key = ''
        include_media_keys = False
        if self._measurement_supports_media_keys():
            storage_key = self._cloud_image_storage_key(cloud_image_id)
            include_media_keys = bool(storage_key)

        payload = _measurement_sync_payload(
            meas,
            local=True,
            cloud_image_id=cloud_image_id,
            image_storage_key=storage_key,
            include_media_keys=include_media_keys,
        )
        payload['user_id'] = self.user_id

        def content_matches(remote_row: dict) -> bool:
            return _measurement_payloads_match(
                meas,
                remote_row,
                cloud_image_id=cloud_image_id,
                image_storage_key=storage_key,
                include_media_keys=include_media_keys,
            )

        local_measurement_id = int(meas.get('id') or 0)
        local_cloud_id = str(meas.get('cloud_id') or '').strip()
        if not local_cloud_id:
            cloud_id, adopted = create_child_row(
                self,
                'spore_measurements',
                meas,
                payload,
                parent_cloud_id=cloud_image_id,
                content_matches=content_matches,
                summary=summary,
            )
            if adopted is None:
                _increment_sync_summary(summary, 'measurements_patched')
            return cloud_id

        remote_row = None
        if remote_measurement_cache is not None:
            remote_row = remote_measurement_cache.get(f'cloud:{local_cloud_id}')
        if remote_row is None:
            rows = self._read_spore_measurement_rows(
                self._get,
                lambda select: (
                    f'spore_measurements?id=eq.{local_cloud_id}&user_id=eq.{self.user_id}'
                    f'&select={select}&limit=1'
                ),
            )
            remote_row = dict(rows[0] or {}) if rows else None
        if remote_row is None:
            raise ChildAdoptionConflictError(
                f'measurement {local_measurement_id}: linked cloud measurement '
                f'{local_cloud_id} was not found; refusing to patch it blindly or '
                f'create a new row',
                table='spore_measurements', cloud_id=local_cloud_id, reason='missing',
            )
        remote_image_id = str(remote_row.get('image_id') or '').strip()
        if remote_image_id != str(cloud_image_id or '').strip():
            raise ChildAdoptionConflictError(
                f'measurement {local_measurement_id}: linked cloud measurement '
                f'{local_cloud_id} sits under image {remote_image_id or "none"}, not '
                f'{cloud_image_id}; never re-parented',
                table='spore_measurements', cloud_id=local_cloud_id, reason='parent',
            )
        # S4b: one decision for the row against its own baseline, then at
        # most one version-conditional PATCH under an operation record.
        _cloud_id, sent = push_linked_measurement(
            self, meas, cloud_image_id, payload, remote_row, authority=AUTOMATIC, chosen_local=chosen_local,
        )
        if sent:
            print(f'[cloud_sync] Measurement {local_measurement_id} push fields: {", ".join(sorted(sent))}')
            _increment_sync_summary(summary, 'measurements_patched')
        else:
            _increment_sync_summary(summary, 'measurements_skipped_noop')
        return local_cloud_id

    def delete_cloud_measurements_for_image(self, cloud_image_id: str) -> None:
        """Delete all cloud spore_measurements rows for one image."""
        self._delete(f'spore_measurements?image_id=eq.{cloud_image_id}&user_id=eq.{self.user_id}', write='measurement.delete_for_photo')

    def delete_cloud_observation(self, obs_cloud_id: str) -> None:
        """Delete one cloud observation and its associated cloud image rows/files."""
        cloud_id = str(obs_cloud_id or '').strip()
        if not cloud_id:
            raise CloudSyncError('Missing cloud observation id')
        total_start = _cloud_sync_perf_counter() if _CLOUD_DEBUG_TIMING else None
        meta_start = _cloud_sync_perf_counter() if _CLOUD_DEBUG_TIMING else None
        image_rows = self.pull_image_metadata(cloud_id, include_deleted_for_sync=True) or []
        mosaic_rows = self._get(
            f'spore_measurement_mosaics?observation_id=eq.{cloud_id}'
            f'&user_id=eq.{self.user_id}&select=storage_key'
        ) or []
        _cloud_timing_log(
            'pull image metadata',
            meta_start,
            detail=f'cloud_id={cloud_id} rows={len(image_rows)}',
        )
        storage_paths: set[str] = set()
        for row in image_rows:
            full_path = _normalize_cloud_media_key((row or {}).get('storage_path'))
            if full_path:
                storage_paths.add(full_path)
                for variant in ('thumb', 'small', 'medium'):
                    storage_paths.add(media_variant_key(full_path, variant))
            original_path = _normalize_cloud_media_key((row or {}).get('original_storage_path'))
            if original_path:
                storage_paths.add(original_path)
        for row in mosaic_rows:
            mosaic_path = _normalize_cloud_media_key((row or {}).get('storage_key'))
            if mosaic_path:
                storage_paths.add(mosaic_path)

        if storage_paths:
            storage_start = _cloud_sync_perf_counter() if _CLOUD_DEBUG_TIMING else None
            # Preserve the canonical identities until every configured bucket
            # has accepted the idempotent delete. A partial Worker failure
            # aborts before DB rows are removed so the whole operation remains
            # discoverable and retryable.
            self._storage_remove(sorted(storage_paths))
            _cloud_timing_log(
                'storage remove',
                storage_start,
                detail=f'cloud_id={cloud_id} paths={len(storage_paths)}',
            )
        images_delete_start = _cloud_sync_perf_counter() if _CLOUD_DEBUG_TIMING else None
        self._delete(f'observation_images?observation_id=eq.{cloud_id}', write='observation.delete')
        _cloud_timing_log(
            'delete observation_images rows',
            images_delete_start,
            detail=f'cloud_id={cloud_id}',
        )
        sync_fault_point('between_deletes', table='observations')
        observation_delete_start = _cloud_sync_perf_counter() if _CLOUD_DEBUG_TIMING else None
        self._delete(f'observations?id=eq.{cloud_id}', write='observation.delete')
        _cloud_timing_log(
            'delete observation row',
            observation_delete_start,
            detail=f'cloud_id={cloud_id}',
        )
        _cloud_timing_log('TOTAL delete_cloud_observation', total_start, detail=f'cloud_id={cloud_id}')

    def download_image_file(self, storage_path: str, dest_path: str | Path) -> Path:
        """Download one cloud image from Cloudflare R2 into a local path."""
        profiler = _cloud_sync_current_profiler()
        start = _cloud_sync_perf_counter()
        downloaded_path: Path | None = None
        try:
            storage_key = _normalize_cloud_media_key(storage_path)
            if not storage_key:
                raise CloudSyncError('Missing storage path')
            try:
                # Desktop supplies only the canonical object key and bearer
                # token. The Worker owns legacy/private bucket discovery.
                downloaded_path = Path(
                    self._get_media_worker().download_to_file(
                        storage_key, dest_path, timeout=120)
                )
                return downloaded_path
            except Exception as worker_exc:
                detail = str(worker_exc or '').strip() or worker_exc.__class__.__name__
                if 'nosuchkey' in detail.lower():
                    raise CloudSyncError(
                        f'Cloud image file is missing from storage ({storage_key})'
                    ) from worker_exc
                raise CloudSyncError(f'Download failed: {detail}') from worker_exc
        except CloudSyncError:
            raise
        except Exception as exc:
            detail = str(exc or '').strip()
            if 'nosuchkey' in detail.lower():
                raise CloudSyncError(
                    f'Cloud image file is missing from storage ({storage_key})'
                ) from exc
            raise CloudSyncError(f'Download failed: {detail or exc.__class__.__name__}') from exc
        finally:
            if profiler is not None:
                try:
                    bytes_downloaded = 0
                    if downloaded_path is not None:
                        try:
                            bytes_downloaded = int(Path(downloaded_path).stat().st_size)
                        except Exception:
                            bytes_downloaded = 0
                    profiler.record_download_image_file(
                        max(0.0, (_cloud_sync_perf_counter() - start) * 1000.0),
                        bytes_downloaded,
                    )
                except Exception:
                    pass
            try:
                if downloaded_path is not None and Path(downloaded_path).exists():
                    _increment_sync_summary(_cloud_sync_current_summary(), 'remote_media_downloads')
            except Exception:
                pass


class OAuthSporelyCloudClient(SporelyCloudClient):
    """SporelyCloudClient that refreshes via the Supabase OAuth endpoint.

    Constructed from an OAuthTokenResult (Stage 4). Uses
    SporelyDesktopOAuthClient.refresh() instead of the password-session
    /auth/v1/token?grant_type=refresh_token path.
    Never reads or writes desktop passwords.
    """

    def __init__(
        self,
        access_token: str,
        user_id: str,
        refresh_token: str | None = None,
        user_email: str | None = None,
    ):
        super().__init__(access_token, user_id, refresh_token)
        self.user_email = str(user_email or '').strip() or None

    @classmethod
    def from_oauth_session(cls, result) -> 'OAuthSporelyCloudClient':
        """Construct from a freshly-obtained OAuthTokenResult.

        result.user_id / result.user_email are trusted when present;
        JWT sub is used as authoritative fallback.
        Never persists passwords, authorization codes, or PKCE state.
        Call save_credentials() on the returned client to persist the session.
        """
        access_token = str(result.access_token or '').strip()
        if not access_token:
            raise CloudSyncError("OAuth session is missing an access token.")
        user_id = ''
        # JWT sub is authoritative; fall back to server-provided user_id.
        jwt_user_id = _decode_jwt_subject(access_token)
        if jwt_user_id:
            user_id = jwt_user_id
        elif result.user_id:
            user_id = _normalize_cloud_user_id(result.user_id)
        if not user_id:
            raise CloudSyncError("OAuth session is missing user identity.")
        # An empty refresh_token means the server did not rotate it.
        # A freshly-obtained session with no refresh token simply stores None.
        refresh_token = str(result.refresh_token or '').strip() or None
        return cls(
            access_token=access_token,
            user_id=user_id,
            refresh_token=refresh_token,
            user_email=getattr(result, 'user_email', None),
        )

    @classmethod
    def refresh_login(cls, refresh_token: str) -> 'OAuthSporelyCloudClient':
        """Refresh via the Supabase OAuth endpoint (not the password path).

        OAuthError (revoked/invalid token) -> CloudReauthRequiredError.
        RuntimeError (network/infra failure) -> CloudTemporarilyUnavailableError.
        Empty returned refresh_token -> preserve the supplied token (non-rotating server).
        """
        from utils.sporely_cloud_auth import SporelyDesktopOAuthClient, OAuthError
        token = str(refresh_token or '').strip()
        if not token:
            raise CloudSyncError('Missing refresh token')
        try:
            result = SporelyDesktopOAuthClient().refresh(token)
        except OAuthError as exc:
            raise CloudReauthRequiredError(
                "OAuth refresh token is invalid or has been revoked. (invalid_grant)"
            ) from exc
        except RuntimeError as exc:
            raise CloudTemporarilyUnavailableError(
                f"OAuth token refresh temporarily failed: {exc}"
            ) from exc
        user_id = _decode_jwt_subject(result.access_token) or _normalize_cloud_user_id(result.user_id)
        # Preserve the existing refresh token when the server does not rotate it.
        new_refresh = str(result.refresh_token or '').strip() or token
        return cls(
            access_token=result.access_token,
            user_id=user_id,
            refresh_token=new_refresh,
            user_email=getattr(result, 'user_email', None),
        )

    def save_credentials(
        self,
        email: str | None = None,
        password: str | None = None,
        remember_password: bool | None = None,
    ) -> None:
        """Persist OAuth session tokens; never reads or writes passwords."""
        updates: dict[str, object] = {
            'cloud_access_token': self.access_token,
            'cloud_user_id': self.user_id,
            'cloud_refresh_token': self.refresh_token,
            'cloud_auth_method': 'oauth',
        }
        if email is not None:
            updates['cloud_user_email'] = str(email or '').strip()
        _write_cloud_session_settings(updates)
        # From now on this client is the stored session: a sign-out ends it.
        self._from_stored_session = True

    @classmethod
    def from_stored_credentials(cls) -> 'OAuthSporelyCloudClient | None':
        """Load an OAuth session from settings.

        Unlike the base class, does NOT fall through to password login.
        CloudReauthRequiredError propagates so callers can surface the
        reauth_required status instead of silently returning None.
        """
        session_generation = _current_cloud_session_generation()
        settings = get_app_settings()
        token = settings.get('cloud_access_token')
        user_id = settings.get('cloud_user_id')
        refresh_token = settings.get('cloud_refresh_token')
        user_email = settings.get('cloud_user_email')
        token_text = str(token or '').strip()
        user_id_text = _normalize_cloud_user_id(user_id)
        refresh_text = str(refresh_token or '').strip() or None
        if token_text and user_id_text:
            token_user_id = _decode_jwt_subject(token_text)
            client = cls(
                access_token=token_text,
                user_id=token_user_id or user_id_text,
                refresh_token=refresh_text,
                user_email=user_email,
            )
            client._from_stored_session = True
            expiry_seconds = _decode_jwt_expiry(token_text)
            if (
                expiry_seconds is not None
                and _jwt_expires_soon(token_text)
                and refresh_text
            ):
                try:
                    client._refresh_session_if_possible()
                    return client
                except CloudTemporarilyUnavailableError:
                    return client  # transient — caller retries on first request
                except CloudReauthRequiredError:
                    raise  # OAuth: propagate; do not fall through to password
            else:
                return client
        if refresh_text:
            # Under the refresh lock, so two loaders never spend the same
            # refresh token: one that waited finds the session written
            # meanwhile and loads it instead.
            with _CLOUD_REFRESH_LOCK:
                if _current_cloud_session_generation() == session_generation:
                    try:
                        client = _persist_loaded_session(
                            cls.refresh_login(refresh_text), session_generation
                        )
                        if client is not None:
                            client._from_stored_session = True
                        return client
                    except CloudTemporarilyUnavailableError:
                        raise
                    except CloudReauthRequiredError:
                        raise  # propagate; caller surfaces reauth_required status
                    except CloudSyncError:
                        return None
            return cls.from_stored_credentials()  # load what is stored now
        return None

    @classmethod
    def login(cls, *args, **kwargs) -> 'OAuthSporelyCloudClient':
        raise CloudSyncError(
            "OAuth sessions do not support password login. "
            "Use SporelyDesktopOAuthClient.authorize() to obtain a new session."
        )


class SporelyReadOnlyCloudClient(SporelyCloudClient):
    """Fixed-token conflict-review client.

    Every network call this subclass makes is read-only.  It cannot refresh a
    session, persist credentials, log in, log out, or write anything back to
    Sporely Cloud.  On authentication failure it raises
    :class:`CloudReauthRequiredError` (or ``CloudSyncError`` from a specific
    caller path) and the caller decides how to prompt the user — the client
    itself never touches settings.

    Prefer this class over monkey-patching a plain ``SporelyCloudClient``:
    the ``_request_with_refresh`` override guarantees ``refresh_on_auth_error``
    is always ``False`` even for future call sites (e.g. new REST helpers),
    and ``download_image_file_read_only`` gives conflict-comparison callers a
    named, obvious entry point.
    """

    def _refresh_session_if_possible(self) -> bool:  # type: ignore[override]
        return False

    def save_credentials(self) -> None:  # type: ignore[override]
        return None

    def clear_session(self) -> None:  # type: ignore[override]
        raise CloudSyncError('Read-only conflict-review client cannot clear session')

    def clear_credentials(self) -> None:  # type: ignore[override]
        raise CloudSyncError('Read-only conflict-review client cannot clear credentials')

    def login(self, *args, **kwargs):  # type: ignore[override]
        raise CloudSyncError('Read-only conflict-review client cannot log in')

    @classmethod
    def refresh_login(cls, *args, **kwargs):  # type: ignore[override]
        raise CloudSyncError('Read-only conflict-review client cannot refresh a session')

    def _request_with_refresh(
        self, method: str, url: str, *, refresh_on_auth_error: bool = True, **kwargs
    ):  # type: ignore[override]
        # Force refresh_on_auth_error=False for every request originating from
        # this client, regardless of what the caller asked.  Also strip the
        # refresh callback so an errant refactor cannot re-introduce a refresh
        # path through this instance.
        _require_read_request(method, url)
        if str(method).upper() == 'POST':
            kwargs.setdefault('allow_redirects', False)   # a read RPC is never re-sent elsewhere
        return _request_with_transient_retry(
            self._s.request,
            method,
            url,
            refresh_on_auth_error=False,
            refresh_callback=None,
            **kwargs,
        )

    def _get(self, path):  # type: ignore[override]
        return self.get_read_only(path)

    def _send_write(self, write, method, url, **_kwargs):  # type: ignore[override]
        raise CloudSyncError(f'Read-only conflict-review client cannot write ({write}: {method})')

    def _get_media_worker(self):  # type: ignore[override]
        worker = super()._get_media_worker()
        worker.before_write = _refuse_media_write('Read-only conflict-review client')
        return worker

    def download_image_file_read_only(self, storage_path: str, dest_path):
        """Named read-only entry point for the conflict thumbnail worker.

        Uses the same authenticated Worker primitive as
        ``download_image_file`` without touching session state. Because this
        instance's ``_request_with_refresh``
        is refresh-disabled, any future addition to the download path that
        routes through it will remain read-only.
        """
        return self.download_image_file(storage_path, dest_path)


def _refuse_media_write(who: str):
    def refuse():
        raise CloudSyncError(f'{who} cannot write media')
    return refuse


def _worker_base_url_from_request_url(request_url: str | None) -> str:
    text = str(request_url or "").strip()
    if not text:
        return ""
    try:
        parsed = urlparse(text)
    except Exception:
        return ""
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}"
    return ""


def _format_cloud_image_too_large_error(
    local_path: str | Path,
    upload_meta: dict | None = None,
    inner_error: Exception | str | None = None,
    *,
    upload_variant: str | None = None,
    storage_key: str | None = None,
    content_type: str | None = None,
    prepared_path_suffix: str | None = None,
    worker_base_url: str | None = None,
) -> str:
    meta = dict(upload_meta or {})
    path = Path(str(local_path or "").strip())
    upload_policy = _cloud_upload_policy_from_meta(meta)

    details: list[str] = []
    worker_payload: dict[str, object] = {}
    worker_request_url = ""
    worker_request_method = ""
    worker_response_status = 0
    worker_response_text = ""
    worker_request_headers: dict[str, str] = {}
    if isinstance(inner_error, dict):
        worker_payload = dict(inner_error)
    elif inner_error is not None:
        for attr in ('payload', 'response_payload', 'response', 'body'):
            try:
                candidate = getattr(inner_error, attr)
            except Exception:
                candidate = None
            if isinstance(candidate, dict):
                worker_payload = dict(candidate)
                break
        try:
            worker_request_url = str(getattr(inner_error, 'request_url', '') or '').strip()
        except Exception:
            worker_request_url = ""
        try:
            worker_request_method = str(getattr(inner_error, 'request_method', '') or '').strip().upper()
        except Exception:
            worker_request_method = ""
        try:
            worker_response_status = _safe_int(
                getattr(inner_error, 'response_status', None)
                or getattr(inner_error, 'response_status_code', None)
                or getattr(inner_error, 'status_code', None)
            )
        except Exception:
            worker_response_status = 0
        try:
            worker_response_text = str(getattr(inner_error, 'response_text', '') or getattr(inner_error, 'text', '') or '').strip()
        except Exception:
            worker_response_text = ""
        try:
            headers = getattr(inner_error, 'request_headers', None)
        except Exception:
            headers = None
        if isinstance(headers, dict):
            worker_request_headers = {
                str(name): str(value).strip()
                for name, value in headers.items()
                if str(name or "").strip() and str(value or "").strip()
            }

    worker_details = worker_payload.get('details')
    worker_detail_map = worker_details if isinstance(worker_details, dict) else {}
    worker_code = str(
        worker_payload.get('error')
        or worker_payload.get('code')
        or worker_detail_map.get('error')
        or worker_detail_map.get('code')
        or ''
    ).strip()
    worker_message = str(
        worker_payload.get('message')
        or worker_detail_map.get('message')
        or worker_detail_map.get('detail')
        or ''
    ).strip()
    worker_reason = str(worker_payload.get('reason') or worker_detail_map.get('reason') or '').strip()
    if worker_payload and not worker_detail_map:
        details.append("Worker details: missing")

    observation_label = str(meta.get('observation_label') or '').strip()
    observation_id = str(meta.get('observation_id') or '').strip()
    if observation_label and observation_id:
        details.append(f"Observation: {observation_label} (ID {observation_id})")
    elif observation_label:
        details.append(f"Observation: {observation_label}")
    elif observation_id:
        details.append(f"Observation ID: {observation_id}")

    image_label = str(meta.get('image_label') or '').strip()
    image_id = str(meta.get('image_id') or '').strip()
    if image_label and image_id:
        details.append(f"Image: {image_label} (ID {image_id})")
    elif image_label:
        details.append(f"Image: {image_label}")
    elif image_id:
        details.append(f"Image ID: {image_id}")

    source_path = str(meta.get('source_path') or '').strip()
    source_filename = str(meta.get('source_filename') or '').strip()
    if source_path:
        details.append(f"Original file: {source_path}")
    elif source_filename:
        details.append(f"Original file: {source_filename}")

    source_bytes = _safe_int(meta.get('source_bytes'))
    if source_bytes <= 0 and source_path:
        try:
            source_bytes = int(Path(source_path).stat().st_size)
        except Exception:
            source_bytes = 0
    if source_bytes <= 0:
        try:
            source_bytes = int(path.stat().st_size)
        except Exception:
            source_bytes = 0
    if source_bytes > 0:
        details.append(f"Original size: {_format_size(source_bytes)}")

    source_width = _safe_int(meta.get('source_width'))
    source_height = _safe_int(meta.get('source_height'))
    if source_width <= 0 or source_height <= 0:
        try:
            with Image.open(path) as img:
                img = ImageOps.exif_transpose(img)
                source_width = int(img.width or 0)
                source_height = int(img.height or 0)
        except Exception:
            source_width = source_width or 0
            source_height = source_height or 0
    if source_width > 0 and source_height > 0:
        details.append(f"Original dimensions: {source_width} × {source_height} px")

    prepared_bytes = _safe_int(meta.get('stored_bytes'))
    if prepared_bytes <= 0:
        prepared_bytes = _safe_int(worker_detail_map.get('bodyBytes') or worker_detail_map.get('body_bytes'))
    if prepared_bytes <= 0:
        prepared_bytes = _safe_int(worker_detail_map.get('storedBytes') or worker_detail_map.get('stored_bytes'))
    if prepared_bytes <= 0:
        try:
            prepared_bytes = int(path.stat().st_size)
        except Exception:
            prepared_bytes = 0
    if prepared_bytes > 0:
        details.append(f"Prepared upload size: {_format_size(prepared_bytes)}")

    prepared_width = _safe_int(meta.get('stored_width'))
    prepared_height = _safe_int(meta.get('stored_height'))
    if (prepared_width <= 0 or prepared_height <= 0) and worker_detail_map:
        prepared_width = prepared_width or _safe_int(
            worker_detail_map.get('storedWidth')
            or worker_detail_map.get('stored_width')
        )
        prepared_height = prepared_height or _safe_int(
            worker_detail_map.get('storedHeight')
            or worker_detail_map.get('stored_height')
        )
    if prepared_width > 0 and prepared_height > 0:
        details.append(f"Prepared dimensions: {prepared_width} × {prepared_height} px")

    prepared_suffix = str(
        prepared_path_suffix
        or meta.get('prepared_path_suffix')
        or meta.get('preparedPathSuffix')
        or ''
    ).strip().lower()
    if not prepared_suffix:
        prepared_suffix = path.suffix.lower() or ''
    if not prepared_suffix and content_type:
        lowered_content_type = str(content_type or '').strip().lower()
        if lowered_content_type == 'image/webp':
            prepared_suffix = '.webp'
        elif lowered_content_type in {'image/jpeg', 'image/jpg'}:
            prepared_suffix = '.jpg'
        elif lowered_content_type == 'image/png':
            prepared_suffix = '.png'
        elif lowered_content_type == 'image/avif':
            prepared_suffix = '.avif'
        elif lowered_content_type == 'image/tiff':
            prepared_suffix = '.tif'
    if prepared_suffix:
        details.append(f"Prepared path suffix: {prepared_suffix}")

    encoding_format = str(meta.get('encoding_format') or meta.get('encodingFormat') or '').strip().lower()
    if not encoding_format and worker_detail_map:
        encoding_format = str(
            worker_detail_map.get('encodingFormat')
            or worker_detail_map.get('encoding_format')
            or ''
        ).strip().lower()
    if encoding_format:
        details.append(f"Encoding format: {encoding_format}")

    byte_cap = _safe_int(
        meta.get('full_image_byte_cap')
        or meta.get('fullImageByteCap')
        or upload_policy.get('fullImageByteCap')
        or upload_policy.get('full_image_byte_cap')
    )
    if byte_cap > 0:
        details.append(f"Plan cap: {_format_size(byte_cap)}")

    local_upload_variant = str(
        upload_variant
        or meta.get('upload_variant')
        or meta.get('uploadVariant')
        or worker_request_headers.get('X-Sporely-Upload-Variant')
        or worker_detail_map.get('uploadVariant')
        or worker_detail_map.get('upload_variant')
        or ''
    ).strip().lower()
    if local_upload_variant:
        details.append(f"Local upload variant: {local_upload_variant}")

    upload_mode = str(
        meta.get('upload_mode')
        or meta.get('uploadMode')
        or worker_request_headers.get('X-Sporely-Upload-Mode')
        or worker_detail_map.get('uploadMode')
        or worker_detail_map.get('upload_mode')
        or ''
    ).strip().lower()
    quality_profile = str(meta.get('quality_profile') or meta.get('qualityProfile') or '').strip().lower()
    if not quality_profile and worker_detail_map:
        quality_profile = str(
            worker_detail_map.get('qualityProfile')
            or worker_detail_map.get('quality_profile')
            or ''
        ).strip().lower()
    if upload_mode or quality_profile:
        details.append(
            f"Local upload mode: {upload_mode or 'unknown'} / {quality_profile or 'standard'}"
        )

    local_content_type = str(
        content_type
        or meta.get('content_type')
        or meta.get('contentType')
        or worker_request_headers.get('Content-Type')
        or worker_detail_map.get('contentType')
        or worker_detail_map.get('content_type')
        or ''
    ).strip().lower()
    if local_content_type:
        details.append(f"Content type: {local_content_type}")

    if worker_base_url:
        worker_base = str(worker_base_url or '').strip().rstrip('/')
    else:
        worker_base = _worker_base_url_from_request_url(worker_request_url)
        if not worker_base and worker_payload:
            worker_base = media_worker_base_url()
    if worker_base:
        details.append(f"Worker base URL: {worker_base}")

    storage_key_text = str(storage_key or meta.get('storage_path') or meta.get('storageKey') or '').strip()
    if storage_key_text:
        details.append(f"Storage key: {storage_key_text}")

    desktop_cloud_plan = str(meta.get('cloud_plan') or meta.get('cloudPlan') or '').strip().lower()
    desktop_quality_profile = str(meta.get('quality_profile') or meta.get('qualityProfile') or '').strip().lower()
    if desktop_cloud_plan or desktop_quality_profile:
        details.append(
            f"Desktop cloud plan: {desktop_cloud_plan or 'unknown'} / {desktop_quality_profile or 'standard'}"
        )

    worker_cloud_plan = ""
    worker_quality_profile = ""
    worker_plan_cap = 0
    worker_body_bytes = 0
    worker_stored_width = 0
    worker_stored_height = 0
    worker_stored_pixels = 0
    worker_stored_pixel_cap = 0
    worker_resize_max_edge = 0
    worker_upload_mode = ""
    worker_upload_variant = ""
    worker_encoding_format = ""
    worker_content_type = ""
    reason = ""

    if worker_payload:
        worker_cloud_plan = str(
            worker_detail_map.get('cloudPlan')
            or worker_detail_map.get('cloud_plan')
            or worker_payload.get('cloudPlan')
            or worker_payload.get('cloud_plan')
            or ''
        ).strip().lower()
        worker_quality_profile = str(
            worker_detail_map.get('qualityProfile')
            or worker_detail_map.get('quality_profile')
            or worker_payload.get('qualityProfile')
            or worker_payload.get('quality_profile')
            or ''
        ).strip().lower()
        worker_plan_cap = _safe_int(
            worker_detail_map.get('planByteCap')
            or worker_detail_map.get('plan_byte_cap')
            or worker_payload.get('planByteCap')
            or worker_payload.get('plan_byte_cap')
        )
        worker_body_bytes = _safe_int(
            worker_detail_map.get('bodyBytes')
            or worker_detail_map.get('body_bytes')
            or worker_payload.get('bodyBytes')
            or worker_payload.get('body_bytes')
        )
        worker_stored_width = _safe_int(
            worker_detail_map.get('storedWidth')
            or worker_detail_map.get('stored_width')
        )
        worker_stored_height = _safe_int(
            worker_detail_map.get('storedHeight')
            or worker_detail_map.get('stored_height')
        )
        worker_stored_pixels = _safe_int(
            worker_detail_map.get('storedPixels')
            or worker_detail_map.get('stored_pixels')
        )
        worker_stored_pixel_cap = _safe_int(
            worker_detail_map.get('storedPixelCap')
            or worker_detail_map.get('stored_pixel_cap')
        )
        worker_resize_max_edge = _safe_int(
            worker_detail_map.get('resizeMaxEdge')
            or worker_detail_map.get('resize_max_edge')
        )
        worker_upload_mode = str(
            worker_detail_map.get('uploadMode')
            or worker_detail_map.get('upload_mode')
            or worker_request_headers.get('X-Sporely-Upload-Mode')
            or ''
        ).strip().lower()
        worker_upload_variant = str(
            worker_detail_map.get('uploadVariant')
            or worker_detail_map.get('upload_variant')
            or worker_request_headers.get('X-Sporely-Upload-Variant')
            or ''
        ).strip().lower()
        worker_encoding_format = str(
            worker_detail_map.get('encodingFormat')
            or worker_detail_map.get('encoding_format')
            or worker_request_headers.get('X-Sporely-Encoding-Format')
            or ''
        ).strip().lower()
        worker_content_type = str(
            worker_detail_map.get('contentType')
            or worker_detail_map.get('content_type')
            or worker_request_headers.get('Content-Type')
            or ''
        ).strip().lower()

        if worker_code:
            details.append(f"Worker error code: {worker_code}")
        if worker_message:
            details.append(f"Worker message: {worker_message}")
        if worker_reason:
            details.append(f"Worker reason: {worker_reason}")
        if worker_cloud_plan or worker_quality_profile:
            details.append(
                f"Worker cloud plan: {worker_cloud_plan or 'unknown'} / {worker_quality_profile or 'standard'}"
            )
        if worker_plan_cap > 0:
            details.append(f"Worker plan cap: {_format_size(worker_plan_cap)}")
        if worker_body_bytes > 0:
            details.append(f"Worker body size: {_format_size(worker_body_bytes)}")
        if worker_stored_width > 0 and worker_stored_height > 0:
            details.append(f"Worker stored dimensions: {worker_stored_width} × {worker_stored_height} px")
        if worker_stored_pixels > 0:
            details.append(f"Worker stored pixels: {worker_stored_pixels:,}")
        if worker_stored_pixel_cap > 0:
            details.append(f"Worker stored pixel cap: {worker_stored_pixel_cap:,}")
        if worker_resize_max_edge > 0:
            details.append(f"Worker resize max edge: {worker_resize_max_edge}px")
        if worker_upload_mode or worker_upload_variant:
            details.append(
                f"Worker upload mode: {worker_upload_mode or 'unknown'} / {worker_upload_variant or 'unknown'}"
            )
            if worker_encoding_format or worker_content_type:
                details.append(
                    f"Worker encoding/content type: {worker_encoding_format or 'unknown'} / {worker_content_type or 'unknown'}"
                )

    if not reason:
        reason = infer_image_too_large_for_plan_reason(
            {
                'error': worker_code or 'image_too_large_for_plan',
                'message': worker_message,
                'reason': worker_reason,
                'details': {
                    'bodyBytes': worker_body_bytes,
                    'planByteCap': worker_plan_cap,
                    'storedWidth': worker_stored_width,
                    'storedHeight': worker_stored_height,
                    'storedPixels': worker_stored_pixels,
                    'storedPixelCap': worker_stored_pixel_cap,
                    'resizeMaxEdge': worker_resize_max_edge,
                    'preparedBytes': prepared_bytes,
                    'planCap': byte_cap,
                    'preparedWidth': prepared_width,
                    'preparedHeight': prepared_height,
                },
            }
        )

    if inner_error is not None:
        extra = str(inner_error or '').strip()
        if extra and not is_image_too_large_for_plan_error(extra):
            details.append(f"Details: {extra}")

    first_line = format_image_too_large_for_plan_reason(reason)
    if not details:
        return first_line
    return "\n".join([first_line, "", *details])


# ── High-level sync entry points ──────────────────────────────────────────────

@within_sync_binding
def push_all(
    client: SporelyCloudClient,
    progress_cb: ProgressCallback | None = None,
    sync_images: bool = True,
    prepare_images_cb: PreparedImagesCallback | None = None,
    progress_state: dict | None = None,
    remote_obs: list[dict] | None = None,
    sync_calibrations: bool = True,
    full_pull: bool = True,
    verify_stamped_measurements: bool = True,
) -> dict:
    """Push all unsynced / dirty observations (and optionally images) to cloud.

    Returns a summary dict with counts. Judged child rows (adoption
    baselines) belong to this push only: they are dropped on every exit,
    including an exception, so a later pull never stores one as a baseline.
    """
    # B2: the push's child writes are checked against the guard of the
    # observation being pushed (``child_write_allowed``).
    child_token = observation_sync_state.set_child_write_guard({'guard': None})
    try:
        return _push_all_once(
            client,
            progress_cb=progress_cb,
            sync_images=sync_images,
            prepare_images_cb=prepare_images_cb,
            progress_state=progress_state,
            remote_obs=remote_obs,
            sync_calibrations=sync_calibrations,
            full_pull=full_pull,
            verify_stamped_measurements=verify_stamped_measurements,
        )
    finally:
        observation_sync_state.reset_child_write_guard(child_token)
        forget_judged_child_rows(client)


def _send_held_widening(client, guard: SyncGuard, held_units: set[str], cloud_id: str, acknowledged_row: dict):
    """The second save of a sync whose first save held a widening (V8):
    only the held units, from the local row as it is now (the first save's
    acknowledgement may have applied cloud values to it), against that
    save's acknowledged row, now that this sync sent the children and the
    disclosure jobs ran. ``None`` when nothing is to be sent. A widening
    still held stays for a later sync."""
    local_id = int(guard.observation_id)
    local = ObservationDB.get_observation(local_id) or {}
    snapshot = _parse_cloud_observation_snapshot(_load_cloud_observation_snapshot(cloud_id))
    baseline_obs = _baseline_observation_compare_payload(snapshot.get('observation') or {})
    current_guard = dataclasses.replace(guard, baseline_revision=_current_baseline_revision(local_id))
    field_changes = _analyze_observation_field_changes(local, acknowledged_row, baseline_obs)
    if not field_changes.get('local_only_fields'):
        return None
    outcome = save_linked_observation(
        client, current_guard, local, acknowledged_row, field_changes, baseline_obs=baseline_obs,
        children_done=True, only_units=set(held_units),
    )
    if outcome.held_widening:
        print(f'[cloud_sync] obs {local_id}: widening still held ({outcome.held_widening})', flush=True)
    return outcome


def _plan_children_reviewed(local_id: int) -> bool:
    """A review that locks a child row of the observation against the legacy
    resolution's authority (S4 bridge until S5's token: the reviews it
    showed do not lock it; any review locks the gate's automatic plan)."""
    conn = get_connection()
    try:
        return bool(children_review_lock(conn.cursor(), int(local_id),
                                         RESOLUTION if in_resolution_scope() else AUTOMATIC))
    finally:
        conn.close()


def _child_guard_holder() -> dict:
    """The guard holder the running sync's child writers check (B2)."""
    return observation_sync_state._CHILD_WRITE_GUARD.get() or {}


def _with_child_write_guard(function):
    """Give a sync entry point its own child-write guard holder (B2)."""
    @functools.wraps(function)
    def wrapper(*args, **kwargs):
        token = observation_sync_state.set_child_write_guard({'guard': None})
        try:
            return function(*args, **kwargs)
        finally:
            observation_sync_state.reset_child_write_guard(token)
    return wrapper


def _report_save_outcome(errors: list[str], obs: dict, cloud_id, outcome) -> None:
    """Report a save that did not settle (D3): failures as errors, a quota
    refusal as the privacy block, pending outcomes in the log only."""
    if outcome is None or outcome.settled:
        return
    local_id = _safe_int(obs.get('id'))
    if outcome.status == 'review':
        errors.append(_format_review_needed_error(
            local_id, str(cloud_id or ''), ['push_blocked', *sorted(outcome.review_units)],
        ))
        return
    if outcome.status == 'failed':
        raw_error = f"obs {local_id}: {outcome.error or outcome.detail}"
        if outcome.error is not None and is_privacy_slot_limit_error(outcome.error):
            _set_observation_privacy_blocked(local_id, raw_error)
        errors.append(raw_error)
        return
    print(f"[cloud_sync] obs {local_id}: save pending ({outcome.status}: {outcome.detail})", flush=True)


def _narrow_visibility_under_review(client, guard: SyncGuard, local: dict, remote: dict | None,
                                    errors: list[str], *, held: str) -> bool:
    """The privacy exception of a push that stops for review (audit
    §7.1.6, D0 §8; finding P1, owner approval 2026-12-17): a strictly
    narrower visibility the user set still reaches the cloud, as a
    versioned save of ``visibility`` alone at the version the push
    classified. Nothing else is decided or baselined and the review stays
    open. A narrowing that does not land is reported with the audience
    found; ``held`` names what stays under review. Returns whether the
    owner's save pause held it (reported as the pause, not an error)."""
    if not remote:
        return False
    local_id = int(guard.observation_id)
    narrowing = save_visibility_narrowing(client, guard, local, dict(remote))
    if narrowing is None or narrowing.status == 'saved':
        return False
    if narrowing.status == 'pending' and narrowing.detail == 'save_budget_paused':
        return True
    detail = (
        f"obs {local_id}: privacy narrowing while blocked did not reach the cloud "
        f"({narrowing.status}: {narrowing.detail}); cloud visibility is "
        f"{narrowing.audience or 'unknown'}, {held} stays under review"
    )
    errors.append(detail)
    if local_id > 0:
        _set_observation_sync_error_detail_only(
            local_id, detail, error_code=f'privacy_narrowing_{narrowing.status}',
        )
    return False


def _push_all_once(
    client: SporelyCloudClient,
    progress_cb: ProgressCallback | None = None,
    sync_images: bool = True,
    prepare_images_cb: PreparedImagesCallback | None = None,
    progress_state: dict | None = None,
    remote_obs: list[dict] | None = None,
    sync_calibrations: bool = True,
    full_pull: bool = True,
    verify_stamped_measurements: bool = True,
) -> dict:
    """One push; see :func:`push_all`."""
    conn = get_connection()
    conn.row_factory = __import__('sqlite3').Row
    cursor = conn.cursor()

    # Observation preflight: the dirty scans below run before any per-observation
    # progress update, so on a no-change sync (0 dirty rows) they were a silent
    # gap that left the UI stuck on the last calibration label. Emit a neutral
    # message first and time each sub-step so a slow scan is named in the log.
    _set_progress_phase(progress_state, 'observation_preflight', phase_total=1)
    preflight_start = _cloud_sync_perf_counter()
    print("[cloud_sync] observation preflight: start", flush=True)
    _emit_progress(progress_cb, "Checking local observation changes…", progress_state)

    # Judged child rows belong to this push's baselines only.
    forget_judged_child_rows(client)
    interrupted = redirty_interrupted_child_creates()
    if interrupted:
        print(
            f"[cloud_sync] observation preflight: re-dirtied observations with an "
            f"interrupted image create: {interrupted}",
            flush=True,
        )
    # A local observation delete whose cloud delete did not complete (crash,
    # failure or no session) finishes before anything else is pushed.
    pending_delete_result = retry_pending_observation_deletes(client)

    media_scan_start = _cloud_sync_perf_counter()
    _mark_cloud_observations_dirty_for_media_changes()
    media_scan_elapsed = _cloud_sync_perf_counter() - media_scan_start
    print(
        f"[cloud_sync] observation preflight: media dirty scan complete "
        f"duration={media_scan_elapsed * 1000:.0f}ms",
        flush=True,
    )

    if sync_images:
        capture_time_dirty_start = _cloud_sync_perf_counter()
        capture_time_redirtied = _mark_cloud_observations_dirty_for_image_capture_time_changes()
        print(
            f"[cloud_sync] observation preflight: image capture-time dirty scan complete "
            f"re_dirtied={capture_time_redirtied} "
            f"duration={(_cloud_sync_perf_counter() - capture_time_dirty_start) * 1000:.0f}ms",
            flush=True,
        )
        pending_scan_start = _cloud_sync_perf_counter()
        pending_scan_due, pending_scan_reason = _cloud_pending_image_repair_scan_due()
        pending_scan_completed = False
        if pending_scan_due:
            pending_scan_completed = _mark_cloud_observations_dirty_for_pending_local_images(
                include_pending_local_media_uploads=True,
            )
            if pending_scan_completed:
                pending_scan_completed = _record_cloud_pending_image_repair_scan_complete()
        pending_scan_elapsed = _cloud_sync_perf_counter() - pending_scan_start
        redirtied = _sync_summary_value(
            _cloud_sync_current_summary(), 'observations_redirtied_pending_local_images'
        )
        if pending_scan_due:
            print(
                f"[cloud_sync] observation preflight: pending image dirty scan complete "
                f"re_dirtied={redirtied} completed={pending_scan_completed} "
                f"reason={pending_scan_reason} duration={pending_scan_elapsed * 1000:.0f}ms",
                flush=True,
            )
        else:
            print(
                f"[cloud_sync] observation preflight: pending image dirty scan skipped "
                f"reason={pending_scan_reason} duration={pending_scan_elapsed * 1000:.0f}ms",
                flush=True,
            )

    # Image deletion is metadata work, not image-byte preparation. Flush the
    # global queue before pruning to dirty observations so an unchecked image
    # is removed from cloud views even when its observation otherwise takes
    # the no-op fast path.
    tombstone_warnings = _push_pending_image_tombstones(client)

    calibration_result = {'pushed': 0, 'total': 0, 'errors': []}
    if sync_calibrations:
        calibration_result = push_calibrations(
            client,
            progress_cb=progress_cb,
            progress_state=progress_state,
        )

    dirty_scan_start = _cloud_sync_perf_counter()
    # An observation with owed jobs is visited by a sync that sends media
    # (S4b, V5: the next sync is not pruned while a pending job exists).
    owed_jobs = (
        " OR id IN (SELECT observation_id FROM observation_sync_pending_jobs)"
        if sync_images and cursor.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'observation_sync_pending_jobs'"
        ).fetchone() else ''
    )
    cursor.execute(
        f"SELECT * FROM observations WHERE cloud_id IS NULL OR sync_status = 'dirty'{owed_jobs} ORDER BY date DESC"
    )
    observations = [dict(r) for r in cursor.fetchall()]
    conn.close()
    dirty_scan_elapsed = _cloud_sync_perf_counter() - dirty_scan_start
    print(
        f"[cloud_sync] observation preflight: local dirty scan complete "
        f"count={len(observations)} duration={dirty_scan_elapsed * 1000:.0f}ms",
        flush=True,
    )
    print(
        f"[cloud_sync] observation preflight: complete "
        f"candidates={len(observations)} duration={(_cloud_sync_perf_counter() - preflight_start) * 1000:.0f}ms",
        flush=True,
    )

    total = len(observations)
    pushed = 0
    errors = (
        list(calibration_result.get('errors') or [])
        + list(tombstone_warnings or [])
        + list(pending_delete_result.get('errors') or [])
    )
    progress_state = progress_state if isinstance(progress_state, dict) else {}
    # Mark the preflight complete before switching to the per-observation
    # phase so the bar sits at the push_observations start value.
    _advance_progress(progress_state, 1)
    _set_progress_phase(progress_state, 'push_observations', phase_total=total)
    original_upload_summary = _new_original_upload_summary(is_full_resolution_original_sync_enabled())
    remote_lookup = {
        str(row.get('id') or '').strip(): row
        for row in (remote_obs or [])
        if str(row.get('id') or '').strip()
    }

    child_guard = _child_guard_holder()
    # D3: the owner-wide save budget (D0 §3.4). Once a save_budget 429 (or a
    # persisted pause) stops saves, every other pending row stays pending,
    # not failed, and the next sync after the pause resumes on its own.
    save_paused = False
    for i, obs in enumerate(observations):
        child_guard['guard'] = None
        _increment_sync_summary(_cloud_sync_current_summary(), 'observations_checked')
        _emit_progress(
            progress_cb,
            _format_cloud_sync_observation_status(
                obs,
                f"Syncing observation {i + 1}/{max(1, total)}…",
            ),
            progress_state,
        )
        try:
            raise_if_upload_refused(client)
            # B2: what this push read. Every local commit it derives from that
            # read (adoptions, the link, the baseline, the settled state) is
            # conditional on it; a user edit made meanwhile stays pending.
            guard = guard_from_row(obs)
            child_guard['guard'] = guard
            # Set by any part of this observation's work that failed: the
            # final commit then keeps the row held instead of settling it.
            work_failed: list[str] = []
            cloud_id = str(obs.get('cloud_id') or '').strip()
            had_existing_cloud = bool(cloud_id)
            if cloud_id and remote_lookup.get(cloud_id) is not None:
                # S4: an outstanding child write is settled from its record
                # before anything of the observation is read for a decision
                # or sent (its acknowledgement moves the photo's baseline).
                errors.extend(settle_child_ops(client, int(obs['id']), cloud_id))
            stored_snapshot = _load_cloud_observation_snapshot(cloud_id) if cloud_id else ''
            # The stored sync baseline, independent of whether the cloud has
            # diverged from it. Needed even on the no-cloud-change fast path:
            # an explicit identity clear (sync-integrity follow-up 4) is
            # triggered by a LOCAL identification change against this
            # baseline, not by any remote divergence.
            identity_baseline_obs = None
            if stored_snapshot:
                try:
                    identity_baseline_obs = _baseline_observation_compare_payload(
                        _parse_cloud_observation_snapshot(stored_snapshot).get('observation') or {}
                    )
                except Exception:
                    identity_baseline_obs = None
            remote = remote_lookup.get(cloud_id) if cloud_id else None
            if cloud_id and remote is None:
                _advance_progress(progress_state, 1)
                _emit_progress(
                    progress_cb,
                    _format_cloud_sync_observation_status(
                        obs,
                        f"Cloud copy was deleted for observation {i + 1}/{max(1, total)}",
                    ),
                    progress_state,
                )
                continue
            if cloud_id and remote is not None:
                # D3: one outstanding save per observation. An attempt left by
                # an earlier sync is resolved (resent or settled) before the
                # row is classified again; the row stays held until a later
                # sync reads it (D0 §3.6, §7.3).
                outstanding = load_outstanding_save_attempt(int(obs['id']))
                if outstanding is not None and drop_unsent_phase_two(int(obs['id']), outstanding, remote):
                    outstanding = None
                if outstanding is not None:
                    if save_pause_until() is not None:
                        save_paused = True
                        _advance_progress(progress_state, 1)
                        continue
                    resolved = resolve_outstanding(client, int(obs['id']), outstanding)
                    _report_save_outcome(errors, obs, cloud_id, resolved)
                    _advance_progress(progress_state, 1)
                    continue
            if cloud_id and _adoption_review_open(int(obs['id'])):
                # A resolution linked it to its keyed copy and did not finish:
                # nothing is sent or applied until the user's resolution ends
                # the review.
                errors.append(_format_review_needed_error(
                    int(obs['id']), cloud_id, ['push_blocked', 'adoption review'],
                ))
                _advance_progress(progress_state, 1)
                continue
            push_payload = dict(obs)
            field_changes = None
            if cloud_id and stored_snapshot and remote:
                if sync_images:
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            obs,
                            f"Checking cloud media for observation {i + 1}/{max(1, total)}…",
                        ),
                        progress_state,
                    )
                remote_images = client.pull_image_metadata(cloud_id) or []
                remote_measurements = _pull_remote_measurements_for_images(
                    client,
                    [str(row.get('id') or '').strip() for row in remote_images if str(row.get('id') or '').strip()],
                )
                remote_snapshot = _cloud_observation_snapshot(remote, remote_images, remote_measurements)
                field_changes = _analyze_observation_field_changes(obs, remote, identity_baseline_obs or {})
                if remote_snapshot != stored_snapshot:
                    snapshot_data = _parse_cloud_observation_snapshot(stored_snapshot)
                    baseline_obs = _baseline_observation_compare_payload(snapshot_data.get('observation') or {})
                    # D3: cloud-only units are applied from the save's
                    # acknowledged row, in the acknowledging transaction
                    # (audit §7.1.2), never adopted ahead of the write.
                    # Preflight: mirror pull_all's review-needed contract. If
                    # metadata, images, or measurements diverged on both
                    # sides, block the entire per-observation push pipeline so
                    # we never silently overwrite a remote change.
                    obs_local_id = _safe_int(obs.get('id'))
                    local_images_for_preflight = (
                        ImageDB.get_images_for_observation(obs_local_id)
                        if obs_local_id > 0
                        else []
                    )
                    local_measurements_by_cloud_id: dict[str, dict] = {}
                    if obs_local_id > 0:
                        try:
                            local_measurements_by_cloud_id, _ = _load_local_measurement_lookup(obs_local_id)
                        except Exception:
                            local_measurements_by_cloud_id = {}
                    conflict_report = _analyze_observation_push_conflicts(
                        # The local precision as every other classification
                        # sees it (never above the cloud's unconfirmed).
                        local_obs=_guard_local_location_precision(
                            dict(obs), remote, identity_baseline_obs or {}),
                        local_images=[dict(row or {}) for row in (local_images_for_preflight or [])],
                        local_measurements_by_cloud_id=local_measurements_by_cloud_id,
                        remote_obs=dict(remote or {}),
                        remote_images=[dict(row or {}) for row in (remote_images or [])],
                        remote_measurements=[dict(row or {}) for row in (remote_measurements or [])],
                        baseline_snapshot=snapshot_data,
                    )
                    if conflict_report.has_conflict:
                        review_reasons = _format_push_conflict_review_reasons(conflict_report)
                        errors.append(
                            _format_review_needed_error(
                                obs_local_id if obs_local_id > 0 else 0,
                                cloud_id,
                                ['push_blocked', *(review_reasons or [])],
                            )
                        )
                        if obs_local_id > 0:
                            # The units in conflict are reviewed (the review
                            # rule protects exactly them); media categories
                            # review the media.
                            # A photo or measurement in conflict is reviewed on
                            # its own row (S4); a photo the cloud removed keeps
                            # the collective media review.
                            review_units = set(_review_units_for_conflict_fields(conflict_report.conflict_fields))
                            review_units.update(
                                observation_sync_state.photo_unit(key[len('cloud:'):])
                                for key in conflict_report.image_conflict_keys if key.startswith('cloud:')
                            )
                            if 'remote_removed_media' in conflict_report.categories:
                                review_units.add('images')
                            local_measurement_cloud_ids = {
                                _safe_int(row.get('id')): str(cloud_measurement_id)
                                for cloud_measurement_id, row in local_measurements_by_cloud_id.items()
                            }
                            for measurement_id in conflict_report.measurement_conflict_ids:
                                cloud_measurement_id = local_measurement_cloud_ids.get(_safe_int(measurement_id))
                                review_units.add(
                                    observation_sync_state.measurement_unit(cloud_measurement_id)
                                    if cloud_measurement_id else 'measurements'
                                )
                            _record_observation_review(obs_local_id, review_units)
                        if 'observation' not in conflict_report.categories:
                            # Only children conflict (S4b): each is reviewed
                            # on its own row (a removed photo keeps the
                            # collective review); the observation's own
                            # fields and every other child row still go. The
                            # writer holds each reviewed row.
                            print(
                                f"[cloud_sync] child conflicts reviewed: obs={obs_local_id} "
                                f"categories={list(conflict_report.categories)} action=save_continues",
                                flush=True,
                            )
                        else:
                            # The privacy exception (audit §7.1.6, finding P1):
                            # a narrower visibility is not held back by the
                            # review of an observation field.
                            if _narrow_visibility_under_review(
                                client, guard, dict(obs), remote, errors, held='the conflict',
                            ):
                                save_paused = True
                            print(
                                f"[cloud_sync] conflict push blocked: obs={obs_local_id} "
                                f"categories={list(conflict_report.categories)} "
                                f"action=review_required",
                                flush=True,
                            )
                            _advance_progress(progress_state, 1)
                            _emit_progress(
                                progress_cb,
                                _format_cloud_sync_observation_status(
                                    obs,
                                    (
                                        f"Observation {i + 1}/{max(1, total)} needs review "
                                        f"before syncing"
                                    ),
                                ),
                                progress_state,
                            )
                            continue

            # If the preflight ran and reported no conflict (or the fast path
            # short-circuited above), the observation is safe to push. The
            # `update_observation_sync_state(..., clear_sync_error_state=True)`
            # below clears any prior review-pending marker as part of the
            # normal `dirty→synced` transition.

            # Sync-integrity follow-up 4, Case F: with no usable identity
            # baseline (no stored snapshot, or a stored snapshot that predates
            # identity joining change detection), a committed local
            # identification that CONTRADICTS the cloud's currently bound
            # identity — different genus/species, and the local row makes no
            # claim to any identity at all — must never partially push. The
            # ordinary field-level preflight above only runs when a baseline
            # exists, so without one nothing stops the local names from
            # PATCHing over the cloud row while its bound identity stays
            # untouched, leaving the exact stale/contradictory row Stage C
            # fixes on the other side (new names, old identity). This blocks
            # the WHOLE observation push before any cloud mutation, through
            # the same conflict-review mechanism the known-baseline preflight
            # uses (`_format_review_needed_error`,
            # `_record_observation_review`), rather than the
            # narrower "withhold identity only" handling below — that one
            # covers a local row that already CLAIMS an identity (proven or a
            # preserved external tuple) which disagrees with the cloud's, and
            # deliberately still lets independent ordinary fields (e.g. notes)
            # go out while the identity itself stays under review (see
            # tests/test_cloud_identity_fail_closed.py::
            # test_no_baseline_disagreement_stays_under_review_and_blocks_the_next_push).
            # A non-claiming local with contradicting names is a different,
            # narrower case: the contradiction IS the identification itself,
            # so nothing about this observation is safe to push.
            baseline_identity_unknown = (
                identity_baseline_obs is None
                or _baseline_identity_key(identity_baseline_obs) is _IDENTITY_BASELINE_UNKNOWN
            )
            if baseline_identity_unknown and cloud_id and remote:
                remote_claim_for_contradiction = _remote_identity_claim(remote)
                no_baseline_no_claim_vs_remote_identity = bool(
                    remote_claim_for_contradiction is not None
                    and remote_claim_for_contradiction.key
                    and not _local_identity_is_claim(push_payload)
                )
                if no_baseline_no_claim_vs_remote_identity and _identification_contradicts_remote(
                    push_payload, dict(remote or {}),
                ):
                    obs_local_id_for_block = _safe_int(obs.get('id'))
                    errors.append(_format_review_needed_error(
                        obs_local_id_for_block, cloud_id,
                        ['push_blocked', _format_observation_metadata_field_label(TAXON_IDENTITY_SYNC_FIELD)],
                    ))
                    if obs_local_id_for_block > 0:
                        _record_observation_review(obs_local_id_for_block)
                    # Privacy exception (Stage C review round 2, item 2; D0
                    # §8): a strictly MORE restrictive visibility change
                    # (narrowing, e.g. public -> private) may still reach the
                    # cloud while the observation is blocked for review, as
                    # a versioned save of the visibility alone at the
                    # classified version. It never carries any other field,
                    # never stores a baseline and never ends the review. A
                    # cloud change since the read (``conflict``) or a quota
                    # refusal stops it: the review shows the audience found,
                    # and the same edit is never resent automatically. A
                    # WIDENING change stays blocked like everything else.
                    if _narrow_visibility_under_review(
                        client, guard, push_payload, remote, errors, held='identification',
                    ):
                        save_paused = True
                    print(
                        f"[cloud_sync] conflict push blocked: obs={obs_local_id_for_block} "
                        f"categories=['taxon_identity_no_baseline_contradiction'] "
                        f"action=review_required",
                        flush=True,
                    )
                    _advance_progress(progress_state, 1)
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            obs,
                            f"Observation {i + 1}/{max(1, total)} needs review before syncing",
                        ),
                        progress_state,
                    )
                    continue
                if no_baseline_no_claim_vs_remote_identity:
                    # Compatible partial information (blank, or matching):
                    # not a contradiction, so adopt the cloud's fields and
                    # identity onto local FIRST, through the existing
                    # adoption path (identity_fail_closed=True is safe here —
                    # local makes no claim of its own), exactly as the pull
                    # side already does for this same "no stored snapshot"
                    # shape. Without this, pushing the still-blank/partial
                    # local payload would PATCH the cloud's canonical name
                    # down to blank/partial, which is the known production
                    # shape (a bound concept with no local genus/species)
                    # going the wrong direction.
                    # The visibility is never adopted here: a local narrowing
                    # would be lost (Codex finding 5, 2026-12-17). A
                    # difference stays for the no-baseline review below, with
                    # the privacy exception.
                    # A unit with a pending local edit (its live intent) is the
                    # user's, never adopted over (a reviewed one is dropped by
                    # the review rule). The identity this path adopts was
                    # judged compatible with the local claim just above.
                    pending_units = set(_live_intent_units(int(obs['id'])))
                    def _differs(column):
                        local_value = str(obs.get(column) or '').strip()
                        remote_value = str(remote.get(column) or '').strip()
                        if column in ('genus', 'species') and not local_value:
                            return False        # a blank name is unknown, not a claim
                        return local_value != remote_value
                    if 'identity' in pending_units and not any(
                            _differs(column) for column in ('genus', 'species', 'common_name')):
                        # Only blank (unknown) local names beside the cloud's:
                        # the compatible identity is adopted. A pending name
                        # the cloud does not hold (a common name cleared or
                        # recased, say) stays the user's.
                        pending_units.discard('identity')
                    adopt_fields = {
                        field for field in (set(SNAPSHOT_OBSERVATION_FIELDS) - {'visibility'})
                        | {TAXON_IDENTITY_SYNC_FIELD}
                        if not (_units_for_sync_fields([field]) & pending_units)
                    }
                    if adopt_fields and not commit_sync_result(guard, apply=lambda cursor: _apply_remote_observation_fields(
                        int(obs['id']), remote, identity_fail_closed=True, cursor=cursor,
                        fields=adopt_fields,
                    )):
                        raise _ObservationEditedDuringSync(int(obs['id']))
                    adopted_obs = ObservationDB.get_observation(int(obs['id'])) or {}
                    push_payload.update(adopted_obs)

            # No baseline: an identity disagreement is a review, never an
            # RPC overwrite (the pull side applies the same rule).
            identity_review_pending = bool(
                cloud_id and remote and not stored_snapshot and _classify_identity_sync_change(
                    push_payload, remote, {}, identification_locally_owned=False,
                    release_resolves_tuple=_installed_release_resolves_tuple,
                ) == 'conflict'
            )
            if identity_review_pending:
                _withhold_identity_from_push(push_payload)
                errors.append(_format_review_needed_error(
                    _safe_int(obs.get('id')), cloud_id,
                    [_format_observation_metadata_field_label(TAXON_IDENTITY_SYNC_FIELD)],
                ))
            save_outcome = None
            acknowledged_row = None
            created_row = None
            if cloud_id and remote is not None:
                # D3: one version-checked save_observation per observation,
                # with a persisted attempt; its acknowledged row is the
                # baseline (deletion items 12, 14, 15).
                if save_pause_until() is not None:
                    save_paused = True
                    _advance_progress(progress_state, 1)
                    continue
                save_outcome = save_linked_observation(
                    client, guard, push_payload, remote, field_changes,
                    baseline_obs=identity_baseline_obs,
                    withhold_identity=identity_review_pending,
                )
                if save_outcome.status == 'review':
                    errors.append(_format_review_needed_error(
                        _safe_int(obs.get('id')), cloud_id,
                        ['push_blocked', *sorted(save_outcome.review_units)],
                    ))
                    if save_outcome.classified_row is not None:
                        # Reviewed on the classification alone (nothing was
                        # sent): the privacy exception, at the version that
                        # classification read (audit §7.1.6, finding P1).
                        if _narrow_visibility_under_review(
                            client, guard, push_payload, save_outcome.classified_row, errors,
                            held='the conflict',
                        ):
                            save_paused = True
                    _advance_progress(progress_state, 1)
                    continue
                if not save_outcome.settled:
                    _report_save_outcome(errors, obs, cloud_id, save_outcome)
                    _advance_progress(progress_state, 1)
                    continue
                acknowledged_row = save_outcome.acknowledged_row
                adopted_base = None
            else:
                cloud_id = client.push_observation(push_payload, remote_obs=remote)
                # Set when the push linked an existing row without writing it.
                adopted_base = take_adopted_base(client, cloud_id)
                created_row = take_created_row(client, cloud_id)

            # B2: no synced stamp here. A new row's link is installed now,
            # guarded (an unlink or reset during the POST refuses it); the
            # row stays held until the final commit below settles it, after
            # the media and the baseline. A link made without a cloud write
            # was installed, with its baseline, by _commit_linked_observation.
            if not had_existing_cloud and adopted_base is None:
                # The create's own returned row is the first baseline (never a
                # read after the write), installed with the link; the create
                # marker ends in the same transaction and hands its phase 2
                # over as the row's attempt (D0 §10).
                create_marker = load_create_marker(int(obs['id'])) if created_row else None
                link = install_link(
                    int(obs['id']), cloud_id,
                    link_generation=guard.link_generation,
                    sync_key=local_sync_key(obs) or None,
                    edit_seq=guard.edit_seq,
                    baseline=(
                        _cloud_observation_snapshot(created_row, [], [])
                        if created_row else None
                    ),
                    create_attempt=phase_two_attempt(
                        (create_marker or {}).get('marker'), cloud_id, created_row, settle_first=False,
                    ) if created_row else None,
                )
                if not link.committed:
                    raise LinkInstallRefusedError(int(obs['id']), cloud_id, link.reason)
                acknowledged_row = created_row
            guard = dataclasses.replace(guard, cloud_id=str(cloud_id))
            if not had_existing_cloud and adopted_base is None and created_row:
                guard = dataclasses.replace(
                    guard, baseline_revision=_current_baseline_revision(int(obs['id'])),
                )
                phase_two = save_created_identity(client, guard, push_payload, created_row)
                if phase_two is not None:
                    if phase_two.settled:
                        acknowledged_row = phase_two.acknowledged_row or acknowledged_row
                    else:
                        work_failed.append('identity')
                        _report_save_outcome(errors, obs, cloud_id, phase_two)
                    guard = dataclasses.replace(
                        guard, baseline_revision=_current_baseline_revision(int(obs['id'])),
                    )
            if save_outcome is not None:
                # The acknowledgement stored the baseline: the final commit
                # follows it.
                guard = dataclasses.replace(
                    guard, baseline_revision=_current_baseline_revision(int(obs['id'])),
                )
            if adopted_base is not None:
                # The link commit stored the judged baseline: the final commit
                # follows it (its revision moved by this push's own write).
                guard = dataclasses.replace(
                    guard, baseline_revision=_current_baseline_revision(int(obs['id'])),
                )
            child_guard['guard'] = guard
            if identity_review_pending:
                # The other fields went out; the identity disagreement did
                # not, and must stay visible until the owner resolves it.
                _record_observation_review(int(obs['id']), {'identity'})

            _advance_progress(progress_state, 1)
            _emit_progress(
                progress_cb,
                _format_cloud_sync_observation_status(
                    obs,
                    f"Observation {i + 1}/{max(1, total)} synced",
                ),
                progress_state,
            )

            # Local observation id is used both inside the image-sync
            # branch and by the (independent) spore-summary sync below.
            # Hoist it so the summary path runs even when `sync_images`
            # is False.
            local_obs_id = _safe_int(obs.get('id'))

            # (The metadata-only stored-signature refresh used to happen HERE,
            # right after stamping the observation synced. That was too eager:
            # it wiped the image-signature drift BEFORE the metadata-only
            # image PATCH branch below could detect it, so image tag edits
            # never reached cloud on a Refresh. Moved to run AFTER the
            # metadata-only PATCH branch — see the trailing refresh block
            # below the `if not sync_images ...` guard.)

            images_synced = True
            # Set when this push acknowledged the local media signature; it
            # is acknowledged again after the post-push baseline, which may
            # copy cloud image edits into the local rows.
            media_signature_acknowledged = False
            child_adoption_conflicts: list[ChildAdoptionConflictError] = []
            # The review rule is per child row (S4b): every child write is
            # authorized by the writer under its row's review lock, the
            # collective child units and the privacy hold; a reviewed photo
            # or measurement no longer holds the others.
            if sync_images:

                def _push_measurements_for_current_observation() -> None:
                    if local_obs_id <= 0:
                        return
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            obs,
                            f"Syncing measurements for observation {i + 1}/{max(1, total)}…",
                        ),
                        progress_state,
                    )
                    try:
                        _push_measurements_for_observation(client, local_obs_id)
                    except ChildOpHeld as e:
                        # Measurements reviewed or held on their own rows (S4b):
                        # the rest of the observation went out; it stays pending.
                        errors.append(_format_review_needed_error(
                            local_obs_id, cloud_id, ['push_blocked', str(e)],
                        ) if e.reason in ('review', 'stale') else f'obs {obs["id"]}: {e}')
                        work_failed.append('measurements')
                    except Exception as e:
                        if is_cloud_auth_error(e) or is_cloud_temporary_unavailable_error(e):
                            raise
                        if _is_reviewable_child_adoption_conflict(e):
                            # Routed to conflict review by the loop's handler.
                            raise
                        failure_msg = (
                            f'obs {obs["id"]}: measurement push failed: '
                            f'{type(e).__name__}: {e}'
                        )
                        print(f'[cloud_sync] {failure_msg}')
                        errors.append(failure_msg)
                        work_failed.append('measurements')
                        mark_observation_dirty(local_obs_id)
                    else:
                        print(
                            f'[cloud_sync] Observation {obs["id"]}: measurements pushed '
                            f'(local_id={local_obs_id})'
                        )
                    # (The public spore mosaic is a job: run_jobs below, when
                    # owed. S4b, redesign §3.3 step 7.)


                # Upload completeness is NOT render-signature equality.
                #
                # The local media signature describes whether local *render
                # inputs* changed. It deliberately carries no cloud_id and no
                # storage intent, so it cannot prove that the cloud identity
                # or the bytes for the user's selected media actually exist.
                # An observation whose render inputs never changed but whose
                # selected images were never uploaded would take an image-prep
                # fast path forever (the stranded-media state). Establish
                # upload completeness separately, from the canonical per-image
                # storage-intent ledger plus cloud-link state, and let it veto
                # every image-prep fast path.
                #
                # Only for `sync_images=True` against an observation that
                # already exists in cloud. Refresh/background sync
                # (`sync_images=False`) never reaches this block.
                pending_cloud_image_ids: list[int] = []
                pending_image_uploads_complete = True
                if had_existing_cloud and local_obs_id > 0:
                    try:
                        # Intent seeding must run BEFORE desiredness is read:
                        # an unseeded ledger makes every row "uninitialized"
                        # (never pending), and an unseeded excluded set makes
                        # every row look desired. The initializer is
                        # incremental, idempotent and local-only; it is run
                        # again inside `_push_images_for_observation`.
                        # Seeding here is strictly conservative relative to
                        # that later call: the only rows it can decide
                        # differently are cloud-identified rows carrying an
                        # active tombstone, which are never pending anyway.
                        _ensure_cloud_image_storage_intent_initialized(local_obs_id)
                        pending_cloud_image_ids = _pending_cloud_pushable_image_ids(
                            local_obs_id
                        )
                    except Exception as exc:
                        # Fail closed. An unknown pending state must not buy a
                        # fast path; full image preparation is the pre-existing
                        # default whenever completeness cannot be established.
                        print(
                            f'[cloud_sync] Observation {obs["id"]}: could not establish '
                            f'cloud image upload completeness '
                            f'({type(exc).__name__}: {exc}); running full image prep',
                            flush=True,
                        )
                        pending_image_uploads_complete = False
                    else:
                        pending_image_uploads_complete = not pending_cloud_image_ids
                        if pending_cloud_image_ids:
                            print(
                                f'[cloud_sync] Observation {obs["id"]}: '
                                f'{len(pending_cloud_image_ids)} selected cloud image(s) '
                                f'still pending upload '
                                f'(image_ids={sorted(pending_cloud_image_ids)}); '
                                f'image-prep fast paths disabled',
                                flush=True,
                            )

                stored_local_media_signature = (
                    _load_local_cloud_media_signature(local_obs_id)
                    if had_existing_cloud and local_obs_id > 0
                    else ''
                )
                current_local_image_signature = ''
                if had_existing_cloud and local_obs_id > 0 and stored_local_media_signature:
                    current_local_image_signature = _local_cloud_image_media_signature(local_obs_id)
                image_render_unchanged = (
                    pending_image_uploads_complete
                    and had_existing_cloud
                    and local_obs_id > 0
                    and stored_local_media_signature
                    and current_local_image_signature
                    and _local_media_signatures_match(
                        stored_local_media_signature,
                        current_local_image_signature,
                        include_measurements=False,
                    )
                )
                tombstone_cleanup_only = (
                    pending_image_uploads_complete
                    and not image_render_unchanged
                    and had_existing_cloud
                    and local_obs_id > 0
                    and stored_local_media_signature
                    and current_local_image_signature
                    and _local_media_signatures_match_ignoring_tombstoned_images(
                        stored_local_media_signature,
                        current_local_image_signature,
                    )
                )
                prep_diagnostics = (
                    _local_media_prep_diagnostics(
                        local_obs_id,
                        stored_local_media_signature,
                        current_local_image_signature,
                    )
                    if had_existing_cloud
                    and local_obs_id > 0
                    and stored_local_media_signature
                    and current_local_image_signature
                    else None
                )
                metadata_only_image_sync = bool(
                    pending_image_uploads_complete
                    and prep_diagnostics
                    and not image_render_unchanged
                    and not tombstone_cleanup_only
                    and prep_diagnostics.get('only_metadata_fields_changed')
                    and not prep_diagnostics.get('has_local_image_cloud_id_null')
                )
                prep_decision = (
                    'skip prep'
                    if image_render_unchanged
                    else 'metadata-only image sync (tombstone_cleanup)'
                    if tombstone_cleanup_only
                    else 'metadata-only image sync'
                    if metadata_only_image_sync
                    else 'full image prep'
                )
                if prep_diagnostics is not None and (
                    _cloud_sync_debug_enabled() or metadata_only_image_sync
                ):
                    print(
                        (
                            f'[cloud_sync] Observation {obs["id"]}: image prep diagnostics '
                            f'image_render_signature_matched={prep_diagnostics["image_render_signature_matched"]} '
                            f'tombstone_aware_signature_matched={prep_diagnostics["tombstone_aware_signature_matched"]} '
                            f'measurement_only_matched={prep_diagnostics["measurement_only_matched"]} '
                            f'has_local_image_cloud_id_null={prep_diagnostics["has_local_image_cloud_id_null"]} '
                            f'image_file_signature_changed={prep_diagnostics["any_image_file_signature_changed"]} '
                            f'render_affecting_field_changed={prep_diagnostics["any_render_affecting_field_changed"]} '
                            f'only_metadata_fields_changed={prep_diagnostics["only_metadata_fields_changed"]} '
                            f'pending_cloud_image_uploads={len(pending_cloud_image_ids)} '
                            f'image_uploads_complete={pending_image_uploads_complete} '
                            f'decision={prep_decision} '
                            f'changed_keys={_format_local_media_prep_diagnostic_keys(prep_diagnostics["changed_keys"])}'
                        ),
                        flush=True,
                    )
                if image_render_unchanged:
                    measurement_only = bool(
                        stored_local_media_signature
                        and current_local_image_signature
                        and not _local_media_signatures_match(
                            stored_local_media_signature,
                            current_local_image_signature,
                        )
                    )
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            obs,
                            (
                                f"Image/render media unchanged; skipping image prep for "
                                f"observation {i + 1}/{max(1, total)} "
                                f"(reason={'measurement_only' if measurement_only else 'unchanged'}, "
                                f"no prepared upload candidates)"
                            ),
                        ),
                        progress_state,
                    )
                    _push_measurements_for_current_observation()
                elif tombstone_cleanup_only:
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            obs,
                            (
                                f"Image/render media unchanged after tombstone cleanup; "
                                f"skipping image prep for observation {i + 1}/{max(1, total)} "
                                f"(reason=tombstone_only, metadata-only image sync)"
                            ),
                        ),
                        progress_state,
                    )
                    original_upload_warnings = []
                    images_synced = _push_images_for_observation(
                        client,
                        obs,
                        cloud_id,
                        prepare_images_cb=None,
                        progress_cb=progress_cb,
                        progress_state=progress_state,
                        observation_index=i + 1,
                        observation_total=total,
                        summary_warnings=original_upload_warnings,
                        original_summary=original_upload_summary,
                        adoption_conflicts=child_adoption_conflicts,
                    )
                    if images_synced and local_obs_id > 0:
                        _push_measurements_for_current_observation()
                elif metadata_only_image_sync:
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            obs,
                            (
                                f"Image bytes unchanged; syncing image metadata only for "
                                f"observation {i + 1}/{max(1, total)} "
                                f"(reason=metadata_only, no prepared upload candidates)"
                            ),
                        ),
                        progress_state,
                    )
                    original_upload_warnings = []
                    images_synced = _push_images_for_observation(
                        client,
                        obs,
                        cloud_id,
                        prepare_images_cb=None,
                        progress_cb=progress_cb,
                        progress_state=progress_state,
                        observation_index=i + 1,
                        observation_total=total,
                        summary_warnings=original_upload_warnings,
                        original_summary=original_upload_summary,
                        adoption_conflicts=child_adoption_conflicts,
                    )
                    if images_synced and local_obs_id > 0:
                        _push_measurements_for_current_observation()
                else:
                    original_upload_warnings: list[str] = []
                    images_synced = _push_images_for_observation(
                        client,
                        obs,
                        cloud_id,
                        prepare_images_cb=prepare_images_cb,
                        progress_cb=progress_cb,
                        progress_state=progress_state,
                        observation_index=i + 1,
                        observation_total=total,
                        summary_warnings=original_upload_warnings,
                        original_summary=original_upload_summary,
                        adoption_conflicts=child_adoption_conflicts,
                    )
                    if images_synced and local_obs_id > 0:
                        _push_measurements_for_current_observation()
                if local_obs_id > 0:
                    if images_synced:
                        _refresh_local_cloud_media_signature(local_obs_id)
                        media_signature_acknowledged = True
                    else:
                        work_failed.append('images')
                        mark_observation_dirty(local_obs_id)
                        if original_upload_warnings:
                            errors.append(
                                f"obs {obs['id']}: image push failures: "
                                + '; '.join(original_upload_warnings)
                            )
                # A keyed cloud copy that differs is reviewed, never linked;
                # no baseline is stored for this observation.
                reviewable_conflicts = [
                    exc for exc in child_adoption_conflicts
                    if _is_reviewable_child_adoption_conflict(exc)
                ]
                if reviewable_conflicts:
                    raise reviewable_conflicts[0]

            # Metadata-only image PATCH pass under the fast Refresh mode
            # (`sync_images=False`). The `if sync_images:` block above gates
            # the byte-upload path AND the metadata PATCH path together —
            # but pure metadata edits on already-linked cloud images (e.g.
            # setting sample_source / mount_medium on a metadata-only
            # microscope anchor) should still reach cloud on a normal
            # Refresh, because they only require a PATCH, not a byte upload.
            #
            # Trigger policy: any observation that survived the dirty scan
            # AND has a cloud_id is a candidate. We PATCH each of its images
            # that already has a cloud_id. The push is idempotent — cloud
            # rows whose values already match get a no-op PATCH — so we
            # don't try to be clever about pre-filtering by signature. The
            # earlier signature-only gate silently skipped legitimate edits
            # whenever the stored signature was missing (e.g. after a manual
            # recovery step that cleared it).
            if not sync_images and had_existing_cloud and local_obs_id > 0:
                try:
                    local_images_for_patch = ImageDB.get_images_for_observation(local_obs_id)
                except Exception as fetch_exc:
                    print(
                        f"[cloud_sync] Metadata-only patch: could not read local "
                        f"images for obs {local_obs_id}: {fetch_exc}",
                        flush=True,
                    )
                    local_images_for_patch = []
                # Only metadata-only microscope anchors are safe to PATCH
                # under Refresh (`sync_images=False`). Field images require
                # byte-upload gating: PATCHing their metadata with an empty
                # local `storage_path` would either wipe the cloud key or,
                # for non-microscope rows, trip the RLS WITH CHECK
                # (`storage_path IS NULL AND image_type = 'microscope'`)
                # with a 42501 rejection. Media/storage edits on field
                # images remain gated behind `sync_images=True`.
                images_to_patch = [
                    dict(img)
                    for img in local_images_for_patch
                    if _is_local_metadata_only_microscope_anchor(img)
                ]
                if images_to_patch:
                    print(
                        f'[cloud_sync] Observation {obs["id"]}: metadata-only '
                        f'image PATCH under Refresh (sync_images=False) '
                        f'image_ids={[img.get("id") for img in images_to_patch]}',
                        flush=True,
                    )
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            obs,
                            (
                                f"Patching image metadata for observation "
                                f"{i + 1}/{max(1, total)} "
                                f"(no bytes uploaded)"
                            ),
                        ),
                        progress_state,
                    )
                    images_metadata_synced = True
                    for local_img in images_to_patch:
                        try:
                            client.push_image_metadata(
                                local_img,
                                cloud_id,
                                str(local_img.get('storage_path') or ''),
                            )
                        except Exception as patch_exc:
                            if (
                                is_cloud_auth_error(patch_exc) or is_cloud_temporary_unavailable_error(patch_exc)
                            ):
                                raise
                            images_metadata_synced = False
                            print(
                                f"[cloud_sync] Metadata-only PATCH failed for image "
                                f"{local_img.get('id')} (cloud "
                                f"{local_img.get('cloud_id')}): {patch_exc}",
                                flush=True,
                            )
                    if images_metadata_synced and not _safe_int(obs.get('sync_child_pending')):
                        # Only the anchors were sent: a waiting child edit of
                        # another image must still read as a change (B2, S4).
                        _refresh_local_cloud_media_signature(local_obs_id)
                        media_signature_acknowledged = True
                    elif not images_metadata_synced:
                        work_failed.append('image_metadata')
                        mark_observation_dirty(local_obs_id)

            # Metadata-only stored-signature refresh: runs AFTER the PATCH
            # branch above (which needs to detect drift). Prevents the
            # dirty-loop from obs 368 by acknowledging any drift the fast
            # sync couldn't reconcile (e.g. sample_type canonicalization).
            # A media-skipping push acknowledges the media signature only
            # when no child edit is waiting (S4, B2): a waiting edit must
            # still read as a change to the next sync that sends media.
            if not sync_images and local_obs_id > 0 and not _safe_int(obs.get('sync_child_pending')):
                try:
                    _refresh_local_cloud_media_signature(local_obs_id)
                    media_signature_acknowledged = True
                except Exception as sig_exc:
                    print(
                        f"[cloud_sync] Could not refresh local media signature for obs "
                        f"{local_obs_id}: {sig_exc}",
                        flush=True,
                    )

            # Jobs (S4b, redesign §2 "pending job", §3.3 step 7): the owed
            # public spore mosaic and structured spore summaries run here,
            # from the ordinary sync only, each from the local inputs it
            # records; a job held by a review, an outstanding child write or
            # an unacknowledged narrowing keeps its record. In every sync
            # mode: a job is owed only by a change (no job, no work).
            if local_obs_id > 0 and cloud_id:
                errors_before_jobs = len(errors)
                job_outcome = run_jobs(
                    client, local_obs_id, errors=errors, source_app_version=_current_source_app_version(),
                    status_cb=lambda message: _emit_progress(progress_cb, message, progress_state),
                )
                if len(errors) > errors_before_jobs:
                    work_failed.append('jobs')
                held_widening = save_outcome.held_widening if save_outcome is not None else None
                if held_widening and sync_images and not work_failed and acknowledged_row is not None:
                    # The sync that sent the children and acknowledges the last
                    # disclosure job sends the widening it held, in a second
                    # save of only those units (V8, §3.3 step 7). (A sync that
                    # sends no media sent no child work: never here.)
                    second = _send_held_widening(client, guard, save_outcome.held_units, cloud_id,
                                                 acknowledged_row)
                    if second is not None and second.settled:
                        acknowledged_row = second.acknowledged_row or acknowledged_row
                        guard = dataclasses.replace(
                            guard, baseline_revision=_current_baseline_revision(local_obs_id),
                        )
                        child_guard['guard'] = guard
                    elif second is not None:
                        _report_save_outcome(errors, obs, cloud_id, second)
                        work_failed.append('widening')     # its units stay pending with their intents
                    held_widening = second.held_widening if second is not None else None
                if held_widening:
                    errors.append(
                        f"obs {obs['id']}: widening of its disclosure held ({held_widening}); "
                        f"sent by a later sync"
                    )
                    # The row stays pending with its intents (never settled
                    # while a widening it owes is unsent).
                    work_failed.append('widening')
                del job_outcome

            # B2: one guarded commit settles what this push read: the
            # baseline, the retired intents and hold, the media work if this
            # push sent it, and the review. A user edit made during the push
            # refuses it and stays pending (audit D3); failed work keeps the
            # row held. (The baseline still comes from a read after the
            # writes until D3: audit D2.)
            previous_status = str(obs.get('sync_status') or '').strip().lower()
            final_results: list = []

            def _final_commit(snapshot, *, review=UNSET, settle=True):
                result = commit_sync_result(
                    guard,
                    baseline=snapshot,
                    settle=settle and not work_failed,
                    settle_children=bool(sync_images and not work_failed),
                    hold=bool(work_failed),
                    review=review,
                )
                if previous_status == 'dirty' and result.committed and result.status == 'synced':
                    print(
                        f"[cloud_sync] sync_status transition obs {obs['id']}: dirty→synced "
                        f"caller=push_all",
                        flush=True,
                    )
                elif not result.committed:
                    print(
                        f"[cloud_sync] obs {obs['id']}: push result not settled "
                        f"({result.reason}); left pending",
                        flush=True,
                    )
                    if result.reason == 'edit_seq' and media_signature_acknowledged:
                        # The signature acknowledged above may include a child
                        # edit made during this push: forget it, so the next
                        # media sync compares the images again.
                        _clear_local_cloud_media_signature(local_obs_id)
                final_results.append(result)
                return result

            if acknowledged_row is not None:
                # D3: the observation baseline is the acknowledged row, stored
                # unit by unit by the acknowledgement (or the create's own
                # row): kept as stored. Only the child rows are re-read; this
                # run may have created or linked them.
                adopted_remote_edits = _store_post_push_snapshot(
                    client, cloud_id, int(obs['id']),
                    remote=acknowledged_row, keep_observation_section=True,
                    commit=lambda snapshot: _final_commit(
                        snapshot, review=frozenset() if not identity_review_pending else UNSET,
                    ),
                )
                if (
                    adopted_remote_edits and media_signature_acknowledged
                    and final_results and final_results[-1].committed
                ):
                    _refresh_local_cloud_media_signature(local_obs_id)
            else:
                # A row linked without a write keeps the row it was judged on
                # as its observation baseline; anything since then is a remote
                # change. Its child rows are re-read: this run may have
                # created or linked them under it.
                if adopted_base is None:
                    # Local rows first, so a failure cannot leave the
                    # baseline at a cloud edit the local row lacks.
                    adopted_remote_edits = _store_post_push_snapshot(
                        client, cloud_id, int(obs['id']),
                        commit=lambda snapshot: _final_commit(snapshot, review=frozenset()),
                    )
                    if (
                        adopted_remote_edits and media_signature_acknowledged
                        and final_results and final_results[-1].committed
                    ):
                        # Adopted cloud image edits are acknowledged too, so
                        # the next pull does not read them as local changes.
                        _refresh_local_cloud_media_signature(local_obs_id)
                else:
                    # The link commit settled the row (or held it for an
                    # unfinished identity step): store the judged base again
                    # and settle only the media this push sent.
                    _store_snapshot_then_commit(
                        lambda snapshot: _final_commit(snapshot, settle=False),
                        client, cloud_id, remote=adopted_base,
                    )

            # A refusal inside a step that reports instead of raising (media,
            # measurements) still stops the upload phase, with this row dirty.
            raise_if_upload_refused(client)
            pushed += 1
        except SavePaused as e:
            # The owner's save budget is spent: this row and every later one
            # stay pending until the pause ends (D0 §3.4).
            save_paused = True
            print(f"[cloud_sync] {e}", flush=True)
            _advance_progress(progress_state, 1)
        except (LinkInstallRefusedError, _ObservationEditedDuringSync) as e:
            # Nothing local was written for this observation: an unlink or
            # reset during the request, or a user edit during the sync. The
            # next sync reads it again.
            print(f"[cloud_sync] push skipped: {e}", flush=True)
            _advance_progress(progress_state, 1)
        except CreateUncertainError as e:
            # D0 §10: never re-INSERTed automatically. The row stays unlinked
            # and blocked (create_uncertain) until the user chooses to
            # upload it again, or a later lookup finds the row after all.
            errors.append(str(e))
            print(f"[cloud_sync] {e}", flush=True)
            _emit_progress(
                progress_cb,
                _format_cloud_sync_observation_status(
                    obs,
                    f"Observation {i + 1}/{max(1, total)} blocked: upload uncertain",
                ),
                progress_state,
            )
            _advance_progress(progress_state, 1)
        except ObservationAdoptionConflictError as e:
            # Sync conflict, never a PATCH: the row stays unlinked (L0) and
            # dirty until the owner resolves it against the named cloud copy.
            obs_local_id_for_review = int(obs['id'])
            errors.append(_format_review_needed_error(
                obs_local_id_for_review, e.cloud_id,
                ['push_blocked', 'cloud copy with the same sync key differs'],
            ))
            _record_observation_review(obs_local_id_for_review)
            print(
                f"[cloud_sync] conflict push blocked: obs={obs_local_id_for_review} "
                f"categories=['sync_key_adoption'] action=review_required",
                flush=True,
            )
            _emit_progress(
                progress_cb,
                _format_cloud_sync_observation_status(
                    obs,
                    f"Observation {i + 1}/{max(1, total)} needs review before syncing",
                ),
                progress_state,
            )
            _advance_progress(progress_state, 1)
        except CloudSyncError as e:
            if isinstance(e, CloudUploadRefusedError):
                mark_observation_dirty(int(obs['id']))
                raise
            if isinstance(e, ChildOpHeld):
                # One child row is reviewed or held (its own review is
                # recorded on the row): the observation stays pending.
                errors.append(_format_review_needed_error(
                    int(obs['id']), str(obs.get('cloud_id') or ''), ['push_blocked', str(e)],
                ) if e.reason in ('review', 'stale') else f"obs {obs['id']}: {e}")
                print(f"[cloud_sync] child row held: obs={obs['id']} reason={e.reason} units={list(e.units)}",
                      flush=True)
                _advance_progress(progress_state, 1)
                continue
            if _is_reviewable_child_adoption_conflict(e):
                _route_child_adoption_conflict_to_review(
                    errors, int(obs['id']), str(cloud_id or obs.get('cloud_id') or ''), e,
                )
                _emit_progress(
                    progress_cb,
                    _format_cloud_sync_observation_status(
                        obs,
                        f"Observation {i + 1}/{max(1, total)} needs review before syncing",
                    ),
                    progress_state,
                )
                _advance_progress(progress_state, 1)
                continue
            if is_cloud_auth_error(e) or is_cloud_temporary_unavailable_error(e):
                raise
            raw_error = f"obs {obs['id']}: {e}"
            if is_privacy_slot_limit_error(raw_error):
                _set_observation_privacy_blocked(int(obs['id']), raw_error)
                _emit_progress(
                    progress_cb,
                    _format_cloud_sync_observation_status(
                        obs,
                        (
                            f"Observation {i + 1}/{max(1, total)} blocked: "
                            f"{privacy_slot_limit_user_message()}"
                        ),
                    ),
                    progress_state,
                )
            elif is_image_too_large_for_plan_error(raw_error):
                _set_observation_plan_image_retryable(int(obs['id']), raw_error)
                _emit_progress(
                    progress_cb,
                    _format_cloud_sync_observation_status(
                        obs,
                        (
                            f"Observation {i + 1}/{max(1, total)} needs retry: "
                            f"{summarize_image_too_large_for_plan_error(raw_error)}"
                        ),
                    ),
                    progress_state,
                )
            elif is_webp_support_required_for_cloud_media_upload_error(raw_error):
                _emit_progress(
                    progress_cb,
                    _format_cloud_sync_observation_status(
                        obs,
                        (
                            f"Observation {i + 1}/{max(1, total)} failed: "
                            f"{WEBP_REQUIRED_FOR_CLOUD_MEDIA_UPLOAD_MESSAGE}"
                        ),
                    ),
                    progress_state,
                )
            else:
                _emit_progress(
                    progress_cb,
                    _format_cloud_sync_observation_status(
                        obs,
                        f"Observation {i + 1}/{max(1, total)} failed",
                    ),
                    progress_state,
                )
                mark_observation_dirty(int(obs['id']))
            errors.append(raw_error)
            _advance_progress(progress_state, 1)

    # Backfill passes for observations skipped by the main dirty loop.
    #
    # Measurement reconciliation MUST run before summary reconciliation:
    # summaries count local measurements, and if the writer publishes
    # `n_paired = 29` for a species whose cloud raw table only has 20
    # measurements, the public spore RPC and the public summary RPC
    # disagree until the raw table catches up. Filling raw measurements
    # first keeps the two invariants consistent for the same species.
    #
    # Both repairs also run on the normal Refresh path. Measurement
    # reconciliation is a local candidate scan, while summary reconciliation
    # performs one bulk coverage read and only invokes the per-observation
    # writer for missing/stale context hashes. This keeps no-op Refresh cheap
    # without making historical sync gaps depend on a full pull.
    child_guard['guard'] = None
    measurement_reconcile = None
    summary_reconcile = None
    profiler = _cloud_sync_current_profiler()
    try:
        with _cloud_sync_phase_scope(profiler, 'reconcile_missing_spore_measurements'):
            measurement_reconcile = _reconcile_missing_spore_measurements(
                client,
                errors,
                verify_stamped_remote=verify_stamped_measurements,
                on_adoption_conflict=lambda local_id, obs_cloud_id, exc: (
                    _route_child_adoption_conflict_to_review(errors, local_id, obs_cloud_id, exc)
                ),
            )
    except Exception as reconcile_exc:
        if is_cloud_auth_error(reconcile_exc) or is_cloud_temporary_unavailable_error(reconcile_exc):
            raise
        errors.append(
            f'spore measurement reconciliation: unexpected error: {reconcile_exc}'
        )
        measurement_reconcile = None

    try:
        with _cloud_sync_phase_scope(profiler, 'reconcile_missing_spore_summaries'):
            summary_reconcile = _reconcile_missing_spore_summaries(client, errors)
    except Exception as reconcile_exc:
        if is_cloud_auth_error(reconcile_exc) or is_cloud_temporary_unavailable_error(reconcile_exc):
            raise
        errors.append(f'spore summary reconciliation: unexpected error: {reconcile_exc}')
        summary_reconcile = None
    _report_open_reviews(errors)

    result = {
        'pushed': pushed,
        'total': total,
        'calibrations_pushed': calibration_result.get('pushed', 0),
        'calibrations_total': calibration_result.get('total', 0),
        'errors': errors,
    }
    paused_until = save_pause_until()
    if save_paused and paused_until is not None:
        result['save_paused_until'] = paused_until.isoformat()
        print(
            f"[cloud_sync] cloud save budget reached: saves resume after "
            f"{paused_until.isoformat()}; pending observations stay pending",
            flush=True,
        )
        _emit_progress(
            progress_cb,
            f"Cloud save limit reached; remaining changes sync after {paused_until:%H:%M} UTC",
            progress_state,
        )
    if summary_reconcile is not None:
        result['spore_summary_reconcile'] = summary_reconcile
    if measurement_reconcile is not None:
        result['spore_measurement_reconcile'] = measurement_reconcile
    if format_original_upload_summary(original_upload_summary):
        result['original_sync'] = original_upload_summary
    sync_summary = _cloud_sync_current_summary()
    if sync_summary is not None:
        result['sync_summary'] = dict(sync_summary)
    return result


def _reconcile_missing_spore_summaries(
    client: SporelyCloudClient,
    errors: list[str],
) -> dict[str, int]:
    """Backfill / reconcile `public.observation_spore_summaries` for
    every observation that has been synced at least once and has local
    spore measurements.

    The pass compares the complete set of local and remote context hashes.
    This catches both wholly missing rows and partial coverage (for example,
    KOH present but water missing) without routing every fully-covered
    observation through another network request.

    Metadata-only microscope anchors (`observation_images.storage_path`
    NULL) are covered because the local join key is `image_id`, not
    `storage_path`. Summaries are computed from local measurements plus
    local image context; raw microscope image bytes are irrelevant.

    The main ``push_all`` loop scans
    ``WHERE cloud_id IS NULL OR sync_status = 'dirty'`` and only that
    subset runs the writer inline. This pass exists specifically to
    catch observations that were synced before Stage D landed (or
    otherwise did not go dirty this session). Steady-state network cost is
    one bulk GET, independent of the number of measured observations.

    Returns a small counter dict for the caller's summary/log stanza.
    """
    reconcile_start = _cloud_sync_perf_counter()
    counters = {'candidates': 0, 'attempted': 0}
    print('[cloud_sync] spore summary reconciliation: start', flush=True)

    # Fetch all remote coverage in one request. A missing-table response
    # means this deployment predates Stage B; other errors follow the
    # surrounding sync error policy.
    remote_fetch_start = _cloud_sync_perf_counter()
    try:
        remote_rows = client._get(
            f'observation_spore_summaries'
            f'?user_id=eq.{client.user_id}'
            f'&select=observation_id,context_hash'
        )
    except Exception as exc:
        if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
            raise
        if _is_summary_table_missing_error(exc):
            print(
                '[cloud_sync] Spore summary reconciliation: cloud table missing '
                '(older deployment); skipping backfill pass.',
                flush=True,
            )
            print(
                f'[cloud_sync] spore summary reconciliation: complete '
                f'candidates=0 attempted=0 duration='
                f'{(_cloud_sync_perf_counter() - reconcile_start) * 1000:.0f}ms',
                flush=True,
            )
            return counters
        # Unknown non-auth error — record it and stop. A per-observation
        # retry via the main dirty loop still works for the individual
        # case.
        errors.append(f'spore summary reconciliation: probe failed: {exc}')
        print(
            f'[cloud_sync] spore summary reconciliation: complete '
            f'candidates=0 attempted=0 probe_error=True duration='
            f'{(_cloud_sync_perf_counter() - reconcile_start) * 1000:.0f}ms',
            flush=True,
        )
        return counters
    print(
        f'[cloud_sync] spore summary reconciliation: remote coverage fetch complete '
        f'rows={len(remote_rows or [])} '
        f'duration={(_cloud_sync_perf_counter() - remote_fetch_start) * 1000:.0f}ms',
        flush=True,
    )

    local_query_start = _cloud_sync_perf_counter()
    conn = get_connection()
    conn.row_factory = __import__('sqlite3').Row
    try:
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT DISTINCT o.id AS local_id, o.cloud_id AS cloud_id
            FROM observations o
            JOIN images i ON i.observation_id = o.id
            JOIN spore_measurements m ON m.image_id = i.id
            WHERE o.cloud_id IS NOT NULL AND trim(o.cloud_id) != ''
            ORDER BY o.id
            '''
        )
        candidates = [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()
    print(
        f'[cloud_sync] spore summary reconciliation: local candidate scan complete '
        f'observations={len(candidates)} '
        f'duration={(_cloud_sync_perf_counter() - local_query_start) * 1000:.0f}ms',
        flush=True,
    )

    counters['candidates'] = len(candidates)
    if not candidates:
        print(
            f'[cloud_sync] spore summary reconciliation: complete '
            f'candidates=0 attempted=0 duration='
            f'{(_cloud_sync_perf_counter() - reconcile_start) * 1000:.0f}ms',
            flush=True,
        )
        return counters

    remote_hashes_by_observation: dict[str, set[str]] = {}
    for remote_row in remote_rows or []:
        remote_observation_id = str(remote_row.get('observation_id') or '').strip()
        context_hash = str(remote_row.get('context_hash') or '').strip()
        if remote_observation_id and context_hash:
            remote_hashes_by_observation.setdefault(remote_observation_id, set()).add(context_hash)

    valid_candidates: list[tuple[int, str]] = []
    from utils import spore_summary_sync as spore_summary_sync_module
    from utils.spore_summary import compute_observation_spore_summaries

    hash_build_start = _cloud_sync_perf_counter()
    for row in candidates:
        cloud_id = str(row.get('cloud_id') or '').strip()
        if not cloud_id:
            continue
        try:
            local_id = int(row.get('local_id') or 0)
        except (TypeError, ValueError):
            local_id = 0
        if local_id <= 0:
            continue
        measurements = spore_summary_sync_module.load_measurements_with_context(local_id)
        local_hashes = {
            str(summary.get('context_hash') or '').strip()
            for summary in compute_observation_spore_summaries(
                observation_id=local_id,
                measurements=measurements,
            )
            if str(summary.get('context_hash') or '').strip()
        }
        if local_hashes != remote_hashes_by_observation.get(cloud_id, set()):
            valid_candidates.append((local_id, cloud_id))
    print(
        f'[cloud_sync] spore summary reconciliation: local hash comparison complete '
        f'observations={len(candidates)} mismatched={len(valid_candidates)} '
        f'duration={(_cloud_sync_perf_counter() - hash_build_start) * 1000:.0f}ms',
        flush=True,
    )

    if not valid_candidates:
        print(
            f'[cloud_sync] spore summary reconciliation: complete '
            f'candidates={counters["candidates"]} attempted=0 duration='
            f'{(_cloud_sync_perf_counter() - reconcile_start) * 1000:.0f}ms',
            flush=True,
        )
        return counters

    print(
        f'[cloud_sync] Spore summary reconciliation: attempting '
        f'{len(valid_candidates)} synced observations '
        f'with missing or stale summary contexts.',
        flush=True,
    )

    for local_id, _cloud_id in valid_candidates:
        # The stale or missing summaries are owed work (S4b): recorded, then
        # run by the job runner, which holds it under a review, an
        # outstanding child write or an unacknowledged narrowing.
        counters['attempted'] += 1
        record_jobs_owed(local_id, ('spore_summary',), reason='repair')
        run_jobs(client, local_id, errors=errors, source_app_version=_current_source_app_version(),
                 only=('spore_summary',))
    print(
        f'[cloud_sync] spore summary reconciliation: complete '
        f'candidates={counters["candidates"]} attempted={counters["attempted"]} '
        f'duration={(_cloud_sync_perf_counter() - reconcile_start) * 1000:.0f}ms',
        flush=True,
    )
    return counters


# ── Local-only mosaic signature ─────────────────────────────────────────────
#
# The signature is a stable SHA-1 hex string over the tuple of local inputs
# that determine both the rendered mosaic bytes AND the remote tile manifest.
# Normal sync compares it to `observations.mosaic_signature` (local column,
# never synced to cloud) and skips the expensive render/upload/tile-rewrite
# when nothing has changed and a remote mosaic row still exists.
#
# Included in the signature:
#   * observation:  spore_data_visibility, MOSAIC_PIPELINE_VERSION
#   * per measurement (sorted by local id):
#       id, cloud_id, image_id, image_cloud_id,
#       p1..p4 (x,y), length_um, width_um, measurement_type, gallery_rotation
#   * per source image referenced by those measurements:
#       image_id, image_cloud_id, resolved source path (str),
#       file mtime_ns, file size_bytes,
#       scale_microns_per_pixel, resample_scale_factor
#
# Design notes / anti-footguns:
#   * (mtime_ns, size_bytes) alone is not enough — a different file with the
#     same size and mtime would look identical. The signature always pairs
#     the file fingerprint with the resolved path and local/cloud image id.
#   * Numbers, empty strings and Nones are normalised so trivially different
#     text (`""` vs `None`) doesn't produce a different digest.
#   * SHA-1 is used because we're not authenticating anything — this is a
#     cheap change-detector for a local cache; collisions here would just
#     mean "one skipped rebuild we should have done", which is bounded by
#     the remote-mosaic-row presence check.


@within_sync_binding
@_with_child_write_guard
def pull_all(
    client: SporelyCloudClient,
    progress_cb: ProgressCallback | None = None,
    progress_state: dict | None = None,
    remote_obs: list[dict] | None = None,
    sync_calibrations: bool = True,
    materialize_remote_images: bool = True,
    sync_images: bool = True,
    full_pull: bool = True,
    pull_only: bool = False,
    forced_pull_cloud_ids: frozenset[str] = frozenset(),
) -> dict:
    """Pull new cloud observations and apply remote updates to clean local rows.

    ``full_pull=False`` enables the fast path: candidates are pruned to just
    the observations whose remote ``updated_at`` is newer than local
    ``synced_at`` (or whose local row / snapshot is missing). Bulk image and
    measurement fetches only run when there is at least one active candidate,
    and they only fetch the active cloud IDs — not all 1500+ images in the
    account. If no observation actually changed remotely, the pull returns
    early after logging a `no-op fast path` line.
    """
    # Push judgments never become pull-side baselines (push_all drops them on
    # every exit; this covers a pull after any other push-side caller).
    forget_judged_child_rows(client)
    # Pull preflight: EXIF backfill, candidate build, and the bulk image /
    # measurement fetches all run before the first per-observation progress
    # update. On a no-change sync these were part of the silent gap that left the
    # UI on the last calibration label, so emit messages and time each sub-step.
    pull_preflight_start = _cloud_sync_perf_counter()
    progress_state = progress_state if isinstance(progress_state, dict) else {}
    # A PullOnlyCloudClient wrapper carries its own is_pull_only marker;
    # honour it even if the caller forgot to pass pull_only=True.
    pull_only = bool(pull_only or getattr(client, 'is_pull_only', False))
    _set_progress_phase(progress_state, 'pull_preflight', phase_total=3)
    _emit_progress(progress_cb, "Preparing cloud observations…", progress_state)

    _emit_progress(progress_cb, "Checking local metadata cache…", progress_state)
    exif_start = _cloud_sync_perf_counter()
    # EXIF backfill PATCHes cloud rows to fill missing camera metadata; it is a
    # pull-side cloud write and must not run in Download-from-Cloud mode.
    exif_counts = {} if pull_only else (_backfill_missing_exif_on_cloud_images() or {})
    exif_elapsed = _cloud_sync_perf_counter() - exif_start
    print(
        f"[cloud_sync] pull preflight: exif backfill complete "
        f"scanned={exif_counts.get('scanned', 0)} "
        f"skipped_cached={exif_counts.get('skipped_cached', 0)} "
        f"opened={exif_counts.get('opened', 0)} "
        f"updated={exif_counts.get('updated', 0)} "
        f"duration={exif_elapsed * 1000:.0f}ms",
        flush=True,
    )

    # EXIF backfill step complete.
    _advance_progress(progress_state, 1)

    remote_obs = list(remote_obs or client.list_remote_observations())
    calibration_result = {'pulled': 0, 'total': 0, 'errors': []}
    if sync_calibrations:
        # A standalone pull_all(sync_calibrations=True) uses the calibration_pull
        # phase for the calibration work, then returns here to keep going with
        # the pull-side observation flow.
        _set_progress_phase(progress_state, 'calibration_pull')
        calibration_result = pull_calibrations(
            client,
            progress_cb=progress_cb,
            progress_state=progress_state,
        )
        _set_progress_phase(progress_state, 'pull_preflight', phase_total=3)
        _advance_progress(progress_state, 1)
    pulled = 0
    errors = list(calibration_result.get('errors') or [])
    imported_local_ids: list[int] = []
    candidate_start = _cloud_sync_perf_counter()
    local_by_cloud_id, local_by_sync_key = _load_local_observation_lookup()
    candidates: list[tuple[dict, dict | None, str]] = []
    candidate_cloud_ids: list[str] = []
    sync_key_skipped = 0
    pending_deletes = pending_observation_delete_ids(client)
    for remote in remote_obs:
        cloud_id = str(remote.get('id') or '').strip()
        local_obs, key_outcome = _find_local_observation_for_remote_cached(
            remote, local_by_cloud_id, local_by_sync_key,
        )
        if local_obs is None and cloud_id in pending_deletes:
            # Deleted here; its cloud delete is still pending. Never re-import.
            print(
                f'[cloud_sync] pull: cloud observation {cloud_id} has a pending '
                f'local delete; not imported',
                flush=True,
            )
            continue
        if local_obs is None and key_outcome != KEY_FREE:
            # The cloud row carries a key a local row already holds: never a
            # second local row. A pending adoption is the upload's to link.
            holder = local_by_sync_key.get(remote_sync_key(remote) or '')
            warning = pull_key_skip_message('observation', remote, key_outcome, holder)
            print(f'[cloud_sync] pull: {warning}', flush=True)
            if key_outcome != KEY_PENDING_ADOPTION:
                errors.append(warning)
            sync_key_skipped += 1
            continue
        stored_snapshot = _load_cloud_observation_snapshot(cloud_id) if cloud_id else ''
        candidates.append((remote, local_obs, stored_snapshot))
        if cloud_id:
            candidate_cloud_ids.append(cloud_id)

    total = len(candidates)

    # Fast-path pruning + convergence.
    #
    # A no-op Refresh with 220 synced observations was still fetching bulk
    # image + measurement metadata every run because 119 of them had a remote
    # `updated_at` newer than local `synced_at`. My earlier prune passed them
    # through to the reconciliation loop, but the reconciliation loop found
    # nothing to do (snapshot still matched) and did NOT bump `synced_at`, so
    # the same 119 kept surviving prune forever.
    #
    # Two changes below:
    #  1. Reason-annotated prune: for each candidate, record exactly WHY it
    #     survived (missing_snapshot / remote_newer / no_local / missing_ts /
    #     parse_error).
    #  2. Cheap observation-only equality check for the "remote_newer" and
    #     "missing_snapshot" reasons: if the observation fields already match
    #     the stored snapshot, stamp synced (converging next run) and refresh
    #     the snapshot with the fresh remote row — no image / measurement
    #     bulk fetch required.
    fast_path_skipped_ids: list[str] = []
    fast_path_reason_counts: dict[str, int] = {}
    fast_path_reason_samples: list[str] = []
    fast_path_converged_ids: list[str] = []

    def _record_reason(reason: str, cloud_id: str, remote_updated, local_synced, local_id) -> None:
        fast_path_reason_counts[reason] = fast_path_reason_counts.get(reason, 0) + 1
        if len(fast_path_reason_samples) < 20:
            fast_path_reason_samples.append(
                f"cloud={cloud_id or '?'} local={local_id or '?'} reason={reason} "
                f"remote_updated_at={remote_updated} local_synced_at={local_synced}"
            )

    if not full_pull:
        pruned: list[tuple[dict, dict | None, str]] = []
        pruned_cloud_ids: list[str] = []
        for remote, local_obs, stored_snapshot in candidates:
            cloud_id = str(remote.get('id') or '').strip()
            local_id = _safe_int((local_obs or {}).get('id')) if local_obs else None
            remote_updated_raw = remote.get('updated_at')
            local_synced_raw = (local_obs or {}).get('synced_at')

            if cloud_id and cloud_id in forced_pull_cloud_ids:
                _record_reason('child_changed', cloud_id, remote_updated_raw, local_synced_raw, local_id)
                pruned.append((remote, local_obs, stored_snapshot))
                if cloud_id:
                    pruned_cloud_ids.append(cloud_id)
                continue

            if local_obs is None:
                _record_reason('no_local', cloud_id, remote_updated_raw, local_synced_raw, local_id)
                pruned.append((remote, local_obs, stored_snapshot))
                if cloud_id:
                    pruned_cloud_ids.append(cloud_id)
                continue

            if not stored_snapshot:
                # First baseline capture is a real event.
                _record_reason('missing_snapshot', cloud_id, remote_updated_raw, local_synced_raw, local_id)
                pruned.append((remote, local_obs, stored_snapshot))
                if cloud_id:
                    pruned_cloud_ids.append(cloud_id)
                continue

            if not str(local_synced_raw or '').strip():
                # A pull asked to be retried (missing media cleared the
                # synced time): still a candidate at an unchanged version.
                _record_reason('pull_retry', cloud_id, remote_updated_raw, local_synced_raw, local_id)
                pruned.append((remote, local_obs, stored_snapshot))
                if cloud_id:
                    pruned_cloud_ids.append(cloud_id)
                continue

            # D3: a candidate is a row whose row_version differs from the
            # acknowledged baseline's (deletion item 13: no updated_at >
            # synced_at prune, no field-by-field convergence). Child changes
            # come through the child-change cursor above.
            snapshot_obs = (_parse_cloud_observation_snapshot(stored_snapshot).get('observation') or {})
            if remote_row_version_changed(remote, snapshot_obs):
                _record_reason('version_changed', cloud_id, remote.get('row_version'),
                               snapshot_obs.get('row_version'), local_id)
                pruned.append((remote, local_obs, stored_snapshot))
                if cloud_id:
                    pruned_cloud_ids.append(cloud_id)
                continue

            fast_path_skipped_ids.append(cloud_id or '?')
        candidates = pruned
        candidate_cloud_ids = pruned_cloud_ids
        total = len(candidates)

    candidate_elapsed = _cloud_sync_perf_counter() - candidate_start
    print(
        f"[cloud_sync] pull preflight: candidate build complete "
        f"count={total} duration={candidate_elapsed * 1000:.0f}ms "
        f"full_pull={full_pull} skipped_unchanged={len(fast_path_skipped_ids)} "
        f"fast_path_converged={len(fast_path_converged_ids)}",
        flush=True,
    )
    if not full_pull and fast_path_reason_counts:
        reasons_str = ", ".join(f"{k}={v}" for k, v in sorted(fast_path_reason_counts.items()))
        print(
            f"[cloud_sync] fast pull candidate reasons: {reasons_str}",
            flush=True,
        )
        if _cloud_sync_debug_enabled():
            for sample in fast_path_reason_samples:
                print(f"[cloud_sync]   {sample}", flush=True)
    # Candidate-build step complete.
    _advance_progress(progress_state, 1)

    # Fast-path: if nothing needs pulling, short-circuit the bulk fetches.
    if not full_pull and total == 0:
        print(
            f"[cloud_sync] no-op fast path: local_dirty=(see push) "
            f"remote_changed=0 full_pull=False pull_candidates=0 "
            f"skipped_unchanged={len(fast_path_skipped_ids)}",
            flush=True,
        )
        return {
            'pulled': 0,
            'imported_local_ids': [],
            'errors': errors,
            'calibrations_pulled': calibration_result.get('pulled', 0),
            'calibrations_total': calibration_result.get('total', 0),
            'fast_path_used': True,
            'skipped_unchanged': len(fast_path_skipped_ids),
        }

    if total:
        _emit_progress(progress_cb, "Loading cloud image metadata…", progress_state)
    bulk_start = _cloud_sync_perf_counter()
    bulk_fetcher = getattr(client, 'pull_bulk_image_metadata', None)
    if callable(bulk_fetcher):
        bulk_images = [dict(row or {}) for row in (bulk_fetcher(candidate_cloud_ids) or [])]
    else:
        bulk_images = []
        for cloud_id in candidate_cloud_ids:
            bulk_images.extend(
                dict(row or {})
                for row in (client.pull_image_metadata(cloud_id, include_deleted_for_sync=True) or [])
            )
    bulk_elapsed = _cloud_sync_perf_counter() - bulk_start
    print(
        f"[cloud_sync] pull preflight: cloud image metadata fetched "
        f"images={len(bulk_images)} duration={bulk_elapsed * 1000:.0f}ms",
        flush=True,
    )
    remote_images_by_obs = {}
    for img in bulk_images:
        obs_id = str(img.get('observation_id') or '').strip()
        if obs_id:
            remote_images_by_obs.setdefault(obs_id, []).append(img)
    # Bulk image metadata fetch complete.
    _advance_progress(progress_state, 1)
    _set_progress_phase(progress_state, 'pull_measurements', phase_total=1)
    if total:
        _emit_progress(progress_cb, "Loading cloud measurements…", progress_state)
    measurements_start = _cloud_sync_perf_counter()
    remote_measurements = _pull_remote_measurements_for_images(
        client,
        [str(row.get('id') or '').strip() for row in bulk_images if str(row.get('id') or '').strip()],
    )
    remote_measurements_by_obs = _group_remote_measurements_by_observation(
        bulk_images,
        remote_measurements,
    )
    measurements_elapsed = _cloud_sync_perf_counter() - measurements_start
    print(
        f"[cloud_sync] pull preflight: remote measurements fetched "
        f"count={len(remote_measurements or [])} duration={measurements_elapsed * 1000:.0f}ms",
        flush=True,
    )
    _advance_progress(progress_state, 1)
    print(
        f"[cloud_sync] pull preflight: complete candidates={total} "
        f"duration={(_cloud_sync_perf_counter() - pull_preflight_start) * 1000:.0f}ms",
        flush=True,
    )

    _set_progress_phase(progress_state, 'pull_observations', phase_total=total)
    child_guard = _child_guard_holder()
    for i, (remote, local_obs, stored_snapshot) in enumerate(candidates):
        child_guard['guard'] = None
        cloud_id = str(remote.get('id') or '').strip()
        _emit_progress(
            progress_cb,
            _format_cloud_sync_observation_status(
                remote,
                f"Checking cloud observation {i + 1}/{max(1, total)}…",
            ),
            progress_state,
        )

        try:
            # DO NOT filter by should_pull_cloud_image_to_desktop here, otherwise the 
            # conflict logic falsely thinks microscope images were deleted by the cloud!
            remote_images = [dict(row or {}) for row in remote_images_by_obs.get(cloud_id, [])]
            remote_measurements = [
                dict(row or {})
                for row in remote_measurements_by_obs.get(cloud_id, [])
            ]

            if local_obs is None:
                local_id = _create_local_from_remote(
                    remote,
                    progress_cb=progress_cb,
                    progress_state=progress_state,
                    remote_index=i + 1,
                    remote_total=total,
                    remote_images=remote_images,
                    client=client,
                    remote_measurements=remote_measurements,
                    materialize_remote_images=materialize_remote_images,
                )
                _refresh_local_cloud_media_signature(local_id)
                pulled += 1
                imported_local_ids.append(int(local_id))
            elif _adoption_review_open(int(local_obs['id'])):
                # A resolution linked it to its keyed copy and did not finish:
                # no cloud value is applied and no baseline stored until the
                # user's resolution ends the review.
                pass
            else:
                local_id = int(local_obs['id'])
                # No client writes an identity onto an existing cloud row.
                # The local cloud_id is the link.
                local_dirty = str(local_obs.get('sync_status') or '').strip().lower() == 'dirty'
                # B2: every local commit below is guarded by this read.
                pull_guard = guard_from_row(local_obs)
                child_guard['guard'] = pull_guard
                # The one guarded commit at the end of this row: settle it
                # (True), hold it (False) or leave its state (None), and the
                # review it leaves.
                pull_settle: bool | None = None
                pull_review = UNSET
                # Units whose intents this pull did not settle (unsent local
                # work); a settle keeps them, so the row stays pending.
                pull_keep_units: frozenset[str] = frozenset()
                # Cloud media still missing locally: pull work, retried by the
                # next pull (its synced time is cleared), never push work.
                pull_media_retry = False
                remote_images_raw = [dict(row or {}) for row in remote_images_by_obs.get(cloud_id, [])] if cloud_id else []
                _record_remote_image_tombstones(
                    remote_images_raw,
                    local_observation_id=local_id,
                    cloud_observation_id=cloud_id,
                )
                snapshot_data = _parse_cloud_observation_snapshot(stored_snapshot)
                baseline_images = [dict(row or {}) for row in (snapshot_data.get('images') or [])]
                tombstoned_remote_image_keys = (
                    _deleted_remote_image_identity_keys(remote_images_raw)
                    | _locally_tombstoned_snapshot_image_identity_keys(baseline_images)
                )
                remote_images = [
                    dict(row or {})
                    for row in remote_images_raw
                    if not str(row.get('deleted_at') or '').strip() and should_pull_cloud_image_to_desktop(row)
                ]
                remote_changed = (
                    (not stored_snapshot)
                    or _remote_snapshot_has_meaningful_changes(
                        remote,
                        remote_images,
                        remote_measurements,
                        stored_snapshot,
                    )
                    # A cloud location pair the local row does not hold yet
                    # (it is outside the snapshot field list).
                    or (
                        row_carries_provenance(remote)
                        and provenance_pair(local_obs) != provenance_pair(remote)
                    )
                )
                should_store_snapshot = True
                store_full_snapshot = True
                local_media_changed = False
                # Cloud ids of linked images with no baseline row whose copies
                # differ: never applied over the local row, never baselined.
                no_baseline_conflict_ids: set[str] = set()
                # The row the snapshot is taken from. An identity disagreement
                # with no baseline stores it WITHOUT the identity, so the
                # baseline stays "unknown" and every later pull and push
                # classifies the same disagreement as a conflict.
                snapshot_remote = remote
                # Sync-integrity follow-up 4, Case F (pull side): with no
                # stored baseline, `_apply_remote_observation_fields` below
                # applies ALL ordinary fields unconditionally — its
                # `identity_fail_closed` guard only withholds the identity
                # columns, for a local row that already CLAIMS its own
                # identity. A local row with NO identity claim at all, whose
                # own committed genus/species already contradict a cloud row
                # that DOES carry a bound identity, is a different case: the
                # contradiction is the identification itself, so silently
                # overwriting it (as "cloud wins, nothing local to protect")
                # would adopt the cloud's bound concept next to names that
                # never agreed with it. Detected the same way as the mirrored
                # push-side guard: block this observation's whole pull apply
                # (fields, images, measurements) and surface it through the
                # existing conflict-review mechanism instead.
                remote_claim_for_pull_contradiction = (
                    _remote_identity_claim(remote) if remote_changed and not stored_snapshot else None
                )
                pull_contradicts_bound_identity = bool(
                    remote_claim_for_pull_contradiction is not None
                    and remote_claim_for_pull_contradiction.key
                    and not _local_identity_is_claim(local_obs)
                    and _identification_contradicts_remote(local_obs, dict(remote or {}))
                )
                # Whether the observation still has work of its own after this
                # pull (a pending local edit, a conflict), apart from missing
                # cloud media: the missing-media retry below must never stamp
                # it synced.
                observation_work_left = local_dirty
                if pull_contradicts_bound_identity:
                    errors.append(_format_review_needed_error(
                        local_id, cloud_id,
                        ['pull_blocked', _format_observation_metadata_field_label(TAXON_IDENTITY_SYNC_FIELD)],
                    ))
                    # The review is its own state (B2): nothing below clears it.
                    _record_observation_review(local_id)
                    should_store_snapshot = False
                elif remote_changed and not stored_snapshot:
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            remote,
                            f"Applying cloud changes to local observation {local_id}…",
                        ),
                        progress_state,
                    )
                    # No baseline: nothing says which side changed, so a local
                    # identity claim that differs from the cloud is a review,
                    # never an overwrite (identity-in-change-detection rule 2).
                    # A unit with a live intent is the user's unsent edit: with
                    # no baseline it is never overwritten (B2); the rest applies.
                    protected_units = _live_intent_units(local_id)
                    # A unit already offered for review is the user's too.
                    reviewed_units = frozenset(_review_units_of(local_id))
                    no_baseline_fields = None
                    if protected_units or reviewed_units:
                        no_baseline_fields = {
                            field for field in (*CLASSIFIED_OBSERVATION_FIELDS, TAXON_IDENTITY_SYNC_FIELD)
                            if not (_units_for_sync_fields([field]) & (protected_units | reviewed_units))
                        }
                        pull_keep_units = protected_units
                    whole_row_reviewed = observation_sync_state.WHOLE_ROW_REVIEW in reviewed_units
                    applied = commit_sync_result(pull_guard, apply=None if whole_row_reviewed or (
                        no_baseline_fields is not None and not no_baseline_fields
                    ) else (lambda cursor: _apply_remote_observation_fields(
                        local_id, remote, identity_fail_closed=True, cursor=cursor,
                        fields=no_baseline_fields,
                        identity_absence_is_evidence=False,
                    )))
                    if not applied:
                        raise _ObservationEditedDuringSync(local_id)
                    identity_outcome = applied.applied
                    identity_conflict = identity_outcome == IDENTITY_APPLY_CONFLICT
                    identity_upgrade_pending = identity_outcome == IDENTITY_APPLY_UPGRADE_PENDING
                    # identity_upgrade_pending: the local proof is kept and the
                    # row stays pending; the baseline records the cloud's
                    # tuple as observed, so the push upgrades it (local-only)
                    # and a later cloud clear or change reads as a conflict.
                    if identity_conflict:
                        errors.append(_format_review_needed_error(
                            local_id, cloud_id,
                            [_format_observation_metadata_field_label(TAXON_IDENTITY_SYNC_FIELD)],
                        ))
                        snapshot_remote = _remote_row_without_identity(remote)
                    # No snapshot is no image baseline either: a linked image
                    # whose copies differ goes to review, never cloud-wins.
                    no_baseline_conflict_ids = _linked_no_baseline_image_conflicts(
                        local_id, remote_images, [],
                    )
                    if no_baseline_conflict_ids:
                        errors.append(_format_review_needed_error(
                            local_id, cloud_id, ['images without a baseline differ'],
                        ))
                    warnings = _apply_remote_images_to_local(
                        client,
                        local_id,
                        [
                            row for row in remote_images
                            if str(row.get('id') or '').strip() not in no_baseline_conflict_ids
                        ],
                        allow_delete=False,
                        materialize_remote_images=materialize_remote_images,
                    )
                    errors.extend(warnings)
                    measurement_result = _import_remote_measurements_for_observation(
                        client,
                        local_id,
                        cloud_id,
                        remote_images,
                        remote_measurements,
                        materialize_remote_images=materialize_remote_images,
                    )
                    errors.extend(measurement_result.get('warnings') or [])
                    remote_media_pending = bool(
                        _remote_images_missing_locally(local_id, remote_images)
                        or measurement_result.get('skipped_materialization')
                        or measurement_result.get('failed')
                    )
                    materialization_failed = bool(materialize_remote_images and remote_media_pending)
                    pull_settle = not (
                        measurement_result.get('conflict') or identity_conflict
                        or identity_upgrade_pending or no_baseline_conflict_ids
                    )
                    pull_media_retry = materialization_failed
                    if not remote_media_pending:
                        _refresh_local_cloud_media_signature(local_id)
                    store_full_snapshot = not remote_media_pending and not bool(measurement_result.get('conflict'))
                    pulled += 1
                elif remote_changed:
                    baseline_obs = _baseline_observation_compare_payload(
                        snapshot_data.get('observation') or {}
                    )
                    field_changes = _analyze_observation_field_changes(local_obs, remote, baseline_obs)
                    # A cloud taxon or point is never applied under an
                    # assessment or country this device changed (D0 §4.4, §5.3).
                    hold_dependencies_of_local_dependents(field_changes)
                    kept_fields = set(field_changes.get('baseline_kept_fields') or ())
                    if kept_fields:
                        stored = snapshot_data.get('observation') or {}
                        snapshot_remote = {**dict(snapshot_remote), **{
                            name: stored.get(name) for name in kept_fields
                            if name in SNAPSHOT_OBSERVATION_FIELDS
                        }}
                    remote_image_payloads = [_remote_image_payload(img) for img in remote_images]
                    remote_image_changes = _analyze_image_changes(
                        remote_image_payloads,
                        baseline_images,
                        ignored_keys=tombstoned_remote_image_keys,
                    )
                    remote_raw_map = {_image_compare_key(row): row for row in remote_images}
                    stored_local_media_signature = _load_local_cloud_media_signature(local_id)
                    current_local_media_signature = _local_cloud_media_signature(local_id)
                    local_media_changed = bool(
                        stored_local_media_signature
                        and current_local_media_signature
                        and not _local_media_signatures_match(
                            stored_local_media_signature,
                            current_local_media_signature,
                        )
                    )
                    if not local_media_changed:
                        _store_local_media_signature_if_equivalent(
                            local_id,
                            stored_local_media_signature,
                            current_local_media_signature,
                        )
                    if remote_image_changes.get('removed_keys'):
                        errors.append(
                            _format_review_needed_error(
                                local_id,
                                cloud_id,
                                ['cloud removed local image files'],
                            )
                        )
                        should_store_snapshot = False
                        continue
                    _emit_progress(
                        progress_cb,
                        _format_cloud_sync_observation_status(
                            remote,
                            f"Applying cloud changes to local observation {local_id}…",
                        ),
                        progress_state,
                    )
                    remote_only_fields = {
                        _normalize_observation_sync_field(field)
                        for field in (field_changes.get('remote_only_fields') or [])
                    }
                    conflict_fields = {
                        _normalize_observation_sync_field(field)
                        for field in (field_changes.get('conflict_fields') or [])
                    }
                    if remote_only_fields:
                        if not commit_sync_result(pull_guard, apply=lambda cursor: _apply_remote_observation_fields(
                            local_id, remote, fields=remote_only_fields, cursor=cursor,
                        )):
                            raise _ObservationEditedDuringSync(local_id)
                    if conflict_fields:
                        pull_review = frozenset(conflict_fields)
                        errors.append(
                            _format_review_needed_error(
                                local_id,
                                cloud_id,
                                [
                                    ', '.join(
                                        _format_observation_metadata_field_label(field)
                                        for field in sorted(conflict_fields)
                                    )
                                ],
                            )
                        )

                    # A linked image with no baseline row that differs: which
                    # copy changed is unknown, so the cloud copy is never
                    # applied over it; it goes to conflict review.
                    no_baseline_conflict_ids = _linked_no_baseline_image_conflicts(
                        local_id, remote_images, baseline_images,
                    )
                    if no_baseline_conflict_ids:
                        errors.append(_format_review_needed_error(
                            local_id, cloud_id, ['images without a baseline differ'],
                        ))
                    applicable_remote_images = [
                        row for row in remote_images
                        if str(row.get('id') or '').strip() not in no_baseline_conflict_ids
                    ]
                    if remote_image_changes.get('changed'):
                        warnings = _apply_remote_images_to_local(
                            client,
                            local_id,
                            applicable_remote_images,
                            allow_delete=False,
                            materialize_remote_images=materialize_remote_images,
                        )
                        errors.extend(warnings)
                    elif remote_image_changes.get('added_keys'):
                        added_remote_images = [
                            remote_raw_map[key]
                            for key in remote_image_changes.get('added_keys') or []
                            if key in remote_raw_map
                            and str(remote_raw_map[key].get('id') or '').strip() not in no_baseline_conflict_ids
                        ]
                        if added_remote_images:
                            warnings = _apply_remote_images_to_local(
                                client,
                                local_id,
                                added_remote_images,
                                allow_delete=False,
                                materialize_remote_images=materialize_remote_images,
                            )
                            errors.extend(warnings)
                    measurement_result = _import_remote_measurements_for_observation(
                        client,
                        local_id,
                        cloud_id,
                        remote_images,
                        remote_measurements,
                        materialize_remote_images=materialize_remote_images,
                    )
                    errors.extend(measurement_result.get('warnings') or [])
                    remote_media_pending = bool(
                        (not materialize_remote_images and _remote_images_missing_locally(local_id, remote_images))
                        or measurement_result.get('skipped_materialization')
                        or measurement_result.get('failed')
                    )
                    effective_media_changed = local_media_changed if sync_images else False
                    # Stage C review round 2, item 3: a push-side identity
                    # clear whose read-back found the identity still
                    # attached (e.g. a rate-limited row-suppression trigger)
                    # marks this exact conflict-review reason. Its ordinary
                    # genus/species half may already have reached the cloud
                    # by then, which makes local and remote agree at the
                    # ORDINARY field level — that must never read as
                    # "nothing left to do" and silently re-stamp this
                    # observation synced; only a later push that actually
                    # succeeds resolves it. Remote-only field/image/
                    # measurement merging above is unaffected — this only
                    # forces the final dirty/synced decision, the same
                    # narrow point Stage B's "both sides changed" conflict
                    # already uses to stay blocked without disabling merge.
                    identity_clear_verification_pending = _observation_under_review(local_id)
                    observation_work_left = bool(
                        _remaining_local_changes_after_remote_merge(
                            field_changes,
                            local_media_changed=effective_media_changed,
                        )
                        or measurement_result.get('conflict')
                        or identity_clear_verification_pending
                        or no_baseline_conflict_ids
                    )
                    remaining_local_changes = observation_work_left or bool(
                        materialize_remote_images and remote_media_pending
                    )
                    should_store_snapshot = (
                        should_store_snapshot
                        and not bool(conflict_fields)
                        and not identity_clear_verification_pending
                    )
                    pull_settle = not observation_work_left
                    pull_media_retry = bool(materialize_remote_images and remote_media_pending)
                    # Local-only fields the pull treats as non-blocking (the AI
                    # selection) are still unsent: their intents stay (B2).
                    pull_keep_units = _units_for_sync_fields(
                        [*(field_changes.get('local_only_fields') or []),
                         *(field_changes.get('conflict_fields') or [])]
                    )
                    if not observation_work_left:
                        # The classification found the sides converged.
                        pull_review = frozenset()
                    if remaining_local_changes:
                        # Explain why the pull left this observation dirty so a
                        # repeat sync can be diagnosed without adding ad-hoc prints.
                        reasons: list[str] = []
                        blocking_local_only_fields = sorted(
                            set(field_changes.get('local_only_fields') or [])
                            - _non_blocking_local_only_fields(field_changes)
                        )
                        if blocking_local_only_fields:
                            reasons.append(f"local_only_fields={blocking_local_only_fields}")
                        if field_changes.get('conflict_fields'):
                            reasons.append(f"conflict_fields={sorted(field_changes['conflict_fields'])}")
                        if effective_media_changed:
                            reasons.append("local_media_changed")
                        if measurement_result.get('conflict'):
                            reasons.append("measurement_conflict")
                        if no_baseline_conflict_ids:
                            reasons.append("images_no_baseline")
                        print(
                            f"[cloud_sync] sync_status transition obs {local_id}: →dirty "
                            f"caller=pull_all reasons={reasons or ['unknown']} "
                            f"sync_images={sync_images}",
                            flush=True,
                        )
                    # Metadata-only mode: even if bytes drifted, refresh the
                    # stored signature to acknowledge current DB state so the
                    # next sync doesn't re-flag the same drift.
                    # B2 (S4): a local media change waits for a sync that sends
                    # media (the row stays child-pending): its signature is
                    # never acknowledged by a pull.
                    if not local_media_changed and not remote_media_pending:
                        _refresh_local_cloud_media_signature(local_id)
                    store_full_snapshot = not remaining_local_changes and not bool(conflict_fields)
                    pulled += 1
                elif str(local_obs.get('sync_status') or '').strip().lower() == 'synced':
                    # Neither branch fired: the observation survived prune
                    # (remote updated_at is newer than local synced_at, or the
                    # timestamps couldn't be parsed) but the reconcile loop
                    # found remote fully matched local snapshot. A clean row
                    # (never a blocked or pending one) gets a guarded new
                    # synced time so the next fast pull skips it instead of
                    # paying the bulk image + measurement fetch cost forever.
                    if cloud_id:
                        pull_settle = True
                # Metadata-only pulls intentionally skip the retry pass because
                # that branch exists solely to re-materialize missing cloud media.
                if stored_snapshot and materialize_remote_images:
                    # An undecided no-baseline image is never re-applied, even
                    # when its local file is missing.
                    retry_remote_images = [
                        row for row in _remote_images_missing_locally(local_id, remote_images)
                        if str(row.get('id') or '').strip() not in no_baseline_conflict_ids
                    ]
                    if retry_remote_images:
                        profiler = _cloud_sync_current_profiler()
                        if profiler is not None:
                            try:
                                profiler.record_retry_missing_cloud_media_branch()
                            except Exception:
                                pass
                        _emit_progress(
                            progress_cb,
                            _format_cloud_sync_observation_status(
                                remote,
                                f"Retrying missing cloud media for local observation {local_id}…",
                            ),
                            progress_state,
                        )
                        warnings = _apply_remote_images_to_local(
                            client,
                            local_id,
                            retry_remote_images,
                            allow_delete=False,
                            materialize_remote_images=materialize_remote_images,
                        )
                        errors.extend(warnings)
                        measurement_result = _import_remote_measurements_for_observation(
                            client,
                            local_id,
                            cloud_id,
                            remote_images,
                            remote_measurements,
                            materialize_remote_images=materialize_remote_images,
                        )
                        errors.extend(measurement_result.get('warnings') or [])
                        retry_remote_media_pending = bool(
                            _remote_images_missing_locally(local_id, retry_remote_images)
                            or measurement_result.get('skipped_materialization')
                            or measurement_result.get('failed')
                        )
                        if (
                            observation_work_left
                            or measurement_result.get('conflict')
                            or no_baseline_conflict_ids
                        ):
                            pull_settle = False
                        elif pull_settle is not False:
                            pull_settle = True
                        pull_media_retry = pull_media_retry or retry_remote_media_pending
                        if not local_media_changed and not retry_remote_media_pending:
                            _refresh_local_cloud_media_signature(local_id)
                        if not remote_changed:
                            pulled += 1
                # B2: one guarded commit: the baseline, the settled or held
                # state and the review. A user edit made since this row was
                # read refuses it and holds the row (audit S1).
                def _pull_commit(snapshot=UNSET):
                    return commit_sync_result(
                        pull_guard,
                        baseline=snapshot,
                        settle=pull_settle is True,
                        hold=pull_settle is False,
                        review=pull_review,
                        retry_remote_media=pull_media_retry,
                        keep_intent_units=pull_keep_units,
                    )

                if cloud_id and should_store_snapshot:
                    snapshot_remote = _keep_dependent_baseline_at_same_version(
                        snapshot_remote, stored_snapshot, remote,
                    )
                    _store_snapshot_then_commit(
                        _pull_commit,
                        client,
                        cloud_id,
                        remote=snapshot_remote,
                        remote_images=remote_images,
                        remote_measurements=remote_measurements,
                        include_images=store_full_snapshot,
                        include_measurements=store_full_snapshot,
                        withhold_image_ids=no_baseline_conflict_ids,
                    )
                elif cloud_id and (
                    pull_settle is not None or pull_media_retry or not isinstance(pull_review, type(UNSET))
                ):
                    _pull_commit()
        except (_ObservationEditedDuringSync, LinkInstallRefusedError) as e:
            # The guarded apply was refused and held the row (the user's edit
            # stays pending), or the account was reset during the pull: the
            # row is read again by the next sync.
            print(f"[cloud_sync] pull skipped: {e}", flush=True)
        except Exception as e:
            if is_cloud_auth_error(e) or is_cloud_temporary_unavailable_error(e):
                raise
            errors.append(f"cloud {remote.get('id')}: {e}")
        finally:
            _advance_progress(progress_state, 1)
            _emit_progress(
                progress_cb,
                _format_cloud_sync_observation_status(
                    remote,
                    f"Processed cloud observation {i + 1}/{max(1, total)}",
                ),
                progress_state,
            )

    updates = {'cloud_last_pull_at': datetime.now(timezone.utc).isoformat()}
    if imported_local_ids:
        updates['cloud_recent_import_local_ids'] = json.dumps(imported_local_ids)
    update_app_settings(updates)
    deleted_remote = _detect_deleted_remote_observations(remote_obs)
    _increment_sync_summary(_cloud_sync_current_summary(), 'observations_deleted_remote', len(deleted_remote))
    return {
        'pulled': pulled,
        'total': total,
        'calibrations_pulled': calibration_result.get('pulled', 0),
        'calibrations_total': calibration_result.get('total', 0),
        'errors': errors,
        'deleted_remote': deleted_remote,
        'sync_summary': dict(_cloud_sync_current_summary() or {}),
    }


def _create_local_from_remote(
    remote: dict,
    progress_cb: ProgressCallback | None = None,
    progress_state: dict | None = None,
    remote_index: int | None = None,
    remote_total: int | None = None,
    remote_images: list[dict] | None = None,
    client: SporelyCloudClient | None = None,
    remote_measurements: list[dict] | None = None,
    materialize_remote_images: bool = True,
) -> int:
    """Insert a cloud observation into local SQLite. Returns new local ID."""
    raw_location_public = remote.get('location_public')
    location_public = _normalize_observation_bool_value(raw_location_public, default=None)
    sharing_scope = _cloud_visibility_to_sharing_scope(
        remote.get('visibility') or remote.get('sharing_scope'),
        fallback='friends' if location_public else 'private',
    )
    raw_spore_vis = str(remote.get('spore_data_visibility') or 'public').strip().lower()
    spore_data_visibility = raw_spore_vis if raw_spore_vis in {'private', 'friends', 'public'} else 'public'
    raw_publish_target = str(remote.get('publish_target') or '').strip()

    # Serialize the JSONB red-list payload back to TEXT so the local column
    # matches what a fresh save from the desktop would store. Missing / empty
    # values map to None so the badge falls back to "Not set" cleanly.
    raw_red_categories = remote.get('red_list_categories_json')
    normalized_red_categories = _normalize_observation_json_value(raw_red_categories)
    if normalized_red_categories is not None and not isinstance(normalized_red_categories, str):
        red_list_categories_json_text = json.dumps(
            normalized_red_categories, ensure_ascii=False, sort_keys=True
        )
    elif isinstance(normalized_red_categories, str):
        red_list_categories_json_text = normalized_red_categories
    else:
        red_list_categories_json_text = None
    red_list_category_text = str(remote.get('red_list_category') or '').strip() or None

    # Map cloud columns to create_observation kwargs
    remote_captured_at = str(remote.get('captured_at') or '').strip()
    genus, species, species_guess = resolve_observation_taxon_fields(
        remote.get('genus'),
        remote.get('species'),
        remote.get('species_guess'),
        remote.get('ai_selected_scientific_name'),
    )
    kwargs = dict(
        date=remote_captured_at or remote.get('date') or datetime.now().strftime('%Y-%m-%d'),
        genus=genus,
        species=species,
        common_name=remote.get('common_name'),
        species_guess=species_guess,
        location=remote.get('location'),
        habitat=remote.get('habitat'),
        notes=remote.get('notes'),
        open_comment=remote.get('open_comment'),
        sharing_scope=sharing_scope,
        location_public=location_public,
        spore_data_visibility=spore_data_visibility,
        uncertain=_normalize_observation_bool_value(remote.get('uncertain'), default=False),
        unspontaneous=_normalize_observation_bool_value(remote.get('unspontaneous'), default=False),
        gps_latitude=_normalize_observation_float_value(remote.get('gps_latitude')),
        gps_longitude=_normalize_observation_float_value(remote.get('gps_longitude')),
        is_draft=_normalize_observation_bool_value(remote.get('is_draft'), default=True),
        location_precision=ObservationDB._normalize_location_precision(remote.get('location_precision')),
        ai_selected_service=remote.get('ai_selected_service'),
        ai_selected_taxon_id=remote.get('ai_selected_taxon_id'),
        ai_selected_scientific_name=remote.get('ai_selected_scientific_name'),
        ai_selected_probability=_normalize_observation_float_value(remote.get('ai_selected_probability')),
        ai_selected_at=remote.get('ai_selected_at'),
        red_list_category=red_list_category_text,
        red_list_categories_json=red_list_categories_json_text,
        source_type=remote.get('source_type') or 'personal',
        author=remote.get('author'),
        habitat_nin2_path=remote.get('habitat_nin2_path'),
        habitat_substrate_path=remote.get('habitat_substrate_path'),
        habitat_host_genus=remote.get('habitat_host_genus'),
        habitat_host_species=remote.get('habitat_host_species'),
        habitat_host_common_name=remote.get('habitat_host_common_name'),
        habitat_nin2_note=remote.get('habitat_nin2_note'),
        habitat_substrate_note=remote.get('habitat_substrate_note'),
        habitat_grows_on_note=remote.get('habitat_grows_on_note'),
        publish_target=normalize_publish_target(raw_publish_target) if raw_publish_target else None,
        interesting_comment=_normalize_observation_bool_value(remote.get('interesting_comment'), default=False),
        country_code=normalize_country_code(remote.get('country_code')),
        region_id=_normalize_observation_field_value('region_id', remote.get('region_id')),
        **_remote_location_provenance_kwargs(remote),
        # Pull stores the cloud key, which may be NULL, and never mints one.
        sync_key=remote_sync_key(remote),
    )
    # The cloud identity arrives with the row, conservatively: see
    # `_local_identity_columns_for_remote_claim`.
    identity_claim = _remote_identity_claim(remote)
    if identity_claim is not None:
        kwargs.update(_local_identity_columns_for_remote_claim(identity_claim, remote))
    local_id = ObservationDB.create_observation(**kwargs)

    # Bind the cloud row immediately, but keep the observation held until
    # the child image / measurement import outcome is known (B2: a guarded
    # link install on the row just created).
    created_guard = read_guard(int(local_id))
    link = install_link(
        int(local_id), str(remote['id']),
        link_generation=created_guard.link_generation if created_guard else 0,
        sync_key=None,
        edit_seq=created_guard.edit_seq if created_guard else 0,
    )
    if not link.committed:
        # The row was created by this pull for an account that was reset
        # meanwhile: it holds that account's data, so it is removed again
        # (unless the user already edited it).
        conn = get_connection()
        try:
            conn.execute(
                'DELETE FROM observations WHERE id = ? AND (cloud_id IS NULL OR TRIM(cloud_id) = \'\') '
                'AND sync_edit_seq = ?',
                (int(local_id), created_guard.edit_seq if created_guard else 0),
            )
            conn.commit()
        finally:
            conn.close()
        raise LinkInstallRefusedError(int(local_id), str(remote['id']), link.reason)
    # The revision read at insertion, carried to the final commit: an edit
    # made since stays pending instead of being settled with the import.
    if created_guard is not None:
        created_guard = dataclasses.replace(created_guard, cloud_id=str(remote['id']))

    cloud_id = str(remote.get('id') or '').strip()
    image_result = {
        'imported': 0,
        'metadata_applied': 0,
        'skipped_materialization': 0,
        'failed': 0,
        'warnings': [],
        'errors': [],
        'complete': True,
    }
    if cloud_id:
        image_result = _import_remote_images(
            client,
            remote,
            local_id,
            cloud_id,
            progress_cb=progress_cb,
            progress_state=progress_state,
            remote_index=remote_index,
            remote_total=remote_total,
            remote_images=remote_images,
            materialize_remote_images=materialize_remote_images,
        )
        measurement_result = _import_remote_measurements_for_observation(
            client,
            local_id,
            cloud_id,
            remote_images=remote_images,
            remote_measurements=remote_measurements,
            materialize_remote_images=materialize_remote_images,
        )
        if image_result.get('warnings'):
            for warning in image_result['warnings']:
                print(f'[cloud_sync] Observation {local_id}: {warning}')
        if measurement_result.get('warnings'):
            for warning in measurement_result['warnings']:
                print(f'[cloud_sync] Observation {local_id}: {warning}')
        complete = bool(image_result.get('complete')) and bool(measurement_result.get('complete'))
        # Errors and conflicts keep the row held; media still missing is pull
        # work, retried by the next pull (its synced time is cleared).
        settled = bool(
            not image_result.get('errors') and not measurement_result.get('errors')
            and not measurement_result.get('conflict')
        )
        try:
            _store_snapshot_then_commit(
                lambda snapshot: commit_sync_result(
                    created_guard, baseline=snapshot, settle=settled, hold=not settled,
                    retry_remote_media=not complete,
                ),
                client,
                cloud_id,
                remote=remote,
                remote_images=remote_images,
                remote_measurements=remote_measurements,
                include_images=complete,
                include_measurements=complete,
            )
        except Exception:
            pass

    return local_id


def _import_remote_measurements_for_observation(
    client: SporelyCloudClient | None,
    local_id: int,
    cloud_id: str,
    remote_images: list[dict] | None = None,
    remote_measurements: list[dict] | None = None,
    materialize_remote_images: bool = True,
    overwrite_conflicts: bool = False,
) -> dict:
    warnings: list[str] = []
    if not str(cloud_id or '').strip():
        return {
            'warnings': warnings,
            'errors': [],
            'conflict': False,
            'imported': 0,
            'skipped_materialization': 0,
            'failed': 0,
            'complete': True,
        }
    if client is None:
        client = SporelyCloudClient.from_stored_credentials()
    if client is None:
        return {
            'warnings': warnings,
            'errors': ['Could not load Sporely Cloud credentials.'],
            'conflict': False,
            'imported': 0,
            'skipped_materialization': 0,
            'failed': 1,
            'complete': False,
        }

    remote_images_raw = (
        [dict(row or {}) for row in remote_images]
        if remote_images is not None
        else [dict(row or {}) for row in (client.pull_image_metadata(cloud_id) or [])]
    )
    remote_image_lookup = {
        str(row.get('id') or '').strip(): row
        for row in remote_images_raw
        if str(row.get('id') or '').strip()
    }
    tombstoned_remote_image_ids = _local_tombstoned_cloud_image_ids(remote_image_lookup.keys())
    measurement_rows_source = (
        [dict(row or {}) for row in (remote_measurements or [])]
        if remote_measurements is not None
        else _pull_remote_measurements_for_images(client, list(remote_image_lookup.keys()))
    )
    remote_measurements_by_obs = _group_remote_measurements_by_observation(remote_images_raw, measurement_rows_source)
    measurement_rows = [dict(row or {}) for row in remote_measurements_by_obs.get(str(cloud_id), [])]
    if not measurement_rows:
        return {
            'warnings': warnings,
            'errors': [],
            'conflict': False,
            'imported': 0,
            'skipped_materialization': 0,
            'failed': 0,
            'complete': True,
        }

    def _load_local_images() -> tuple[dict[str, dict], dict[int, dict]]:
        local_images = ImageDB.get_images_for_observation(int(local_id))
        by_cloud_id: dict[str, dict] = {}
        by_local_id: dict[int, dict] = {}
        for image_row in local_images or []:
            local_image_id = _safe_int(image_row.get('id'))
            if local_image_id > 0:
                by_local_id[local_image_id] = dict(image_row or {})
            cloud_image_id = str(image_row.get('cloud_id') or '').strip()
            if cloud_image_id:
                by_cloud_id[cloud_image_id] = dict(image_row or {})
        return by_cloud_id, by_local_id

    def _measurement_write_values(remote_row: dict, local_image_id: int) -> dict:
        return {
            'image_id': int(local_image_id),
            'length_um': remote_row.get('length_um'),
            'width_um': remote_row.get('width_um'),
            'measurement_type': _normalize_measurement_type_value(remote_row.get('measurement_type')),
            'gallery_rotation': _safe_int(remote_row.get('gallery_rotation')),
            'p1_x': remote_row.get('p1_x'),
            'p1_y': remote_row.get('p1_y'),
            'p2_x': remote_row.get('p2_x'),
            'p2_y': remote_row.get('p2_y'),
            'p3_x': remote_row.get('p3_x'),
            'p3_y': remote_row.get('p3_y'),
            'p4_x': remote_row.get('p4_x'),
            'p4_y': remote_row.get('p4_y'),
            'measured_at': (
                str(remote_row.get('measured_at') or '').strip()
                or datetime.now(timezone.utc).isoformat()
            ),
        }

    local_images_by_cloud_id, local_images_by_id = _load_local_images()
    local_measurements_by_cloud_id, local_measurements_by_id = _load_local_measurement_lookup(int(local_id))
    # S4b: each linked measurement has one decision against its own baseline
    # (``measurement_decision``); a reviewed row, or one with an unsettled
    # write of this desktop, is applied by nothing.
    # The local cloud_id is the link: pull never writes an identity onto a
    # cloud row, and pairs by cloud id, else by sync_key (never by integer).
    imported = 0
    conflict = False
    skipped_materialization = 0
    failed = 0
    skip_groups: dict[str, dict[str, object]] = {}

    def _record_skip(key: str, remote_image_id: str | None) -> None:
        bucket = skip_groups.setdefault(key, {'count': 0, 'image_ids': set()})
        bucket['count'] = int(bucket['count'] or 0) + 1
        if remote_image_id:
            bucket['image_ids'].add(remote_image_id)

    conn = get_connection()
    conn.row_factory = __import__('sqlite3').Row
    cursor = conn.cursor()
    try:
        measurement_has_sync_key = any(
            str(info[1]) == 'sync_key'
            for info in cursor.execute('PRAGMA table_info(spore_measurements)').fetchall()
        )
        def _begin_row() -> None:
            # Each existing row's check and write are one IMMEDIATE
            # transaction (V3), released before the next row (a missing
            # photo is materialized on its own connection in between).
            if conn.in_transaction:
                conn.commit()
            conn.execute('BEGIN IMMEDIATE')

        for remote_row in measurement_rows:
            remote_measurement_id = str(remote_row.get('id') or '').strip()
            if not remote_measurement_id:
                continue

            remote_image_id = str(remote_row.get('image_id') or '').strip()
            remote_image = remote_image_lookup.get(remote_image_id)
            if not remote_image:
                _record_skip('missing_remote_image', remote_image_id or None)
                continue
            if not _is_spore_measurement_source_image(remote_image):
                _record_skip('excluded_image', remote_image_id or None)
                continue
            if remote_image_id in tombstoned_remote_image_ids:
                _record_skip('tombstoned_image', remote_image_id or None)
                continue

            local_image = local_images_by_cloud_id.get(remote_image_id)
            if local_image is None:
                if not materialize_remote_images:
                    skipped_materialization += 1
                    warnings.append(
                        f"obs {int(local_id)}: skipped cloud measurement {remote_measurement_id} because cloud image {remote_image_id} has not been materialized locally"
                    )
                    continue
                warnings.extend(
                    _apply_remote_images_to_local(
                        client,
                        int(local_id),
                        [remote_image],
                        allow_delete=False,
                        materialize_remote_images=materialize_remote_images,
                    )
                )
                local_images_by_cloud_id, local_images_by_id = _load_local_images()
                local_image = local_images_by_cloud_id.get(remote_image_id)
            if local_image is None:
                _record_skip('missing_local_anchor', remote_image_id or None)
                continue

            if not _is_spore_measurement_source_image(local_image):
                _record_skip('excluded_image', remote_image_id or None)
                continue

            local_image_id = _safe_int(local_image.get('id'))
            if local_image_id <= 0:
                _record_skip('missing_local_anchor', remote_image_id or None)
                continue

            local_measurement = local_measurements_by_cloud_id.get(remote_measurement_id)

            if local_measurement is None:
                key_outcome, key_holder = classify_remote_sync_key(
                    'spore_measurements', remote_row,
                )
                if key_outcome != KEY_FREE:
                    # Never a second local row for a key this database holds;
                    # a pending adoption is the upload's to link.
                    warnings.append(
                        f"obs {int(local_id)}: "
                        f"{pull_key_skip_message('measurement', remote_row, key_outcome, key_holder)}"
                    )
                    continue
                new_unit = observation_sync_state.measurement_unit(remote_measurement_id)
                _begin_row()
                if review_lock(cursor, int(local_id), [new_unit], AUTOMATIC):
                    # A collective or whole-row review holds the measurements:
                    # a new cloud row waits for it too.
                    conn.commit()
                    conflict = True
                    warnings.append(
                        f"obs {int(local_id)}: cloud measurement {remote_measurement_id} not imported: "
                        f"the measurements are under review"
                    )
                    continue
                write_values = _measurement_write_values(remote_row, local_image_id)
                # Pull stores the cloud key, which may be NULL, and never mints
                # one (a database without the column has no keys to store).
                key_column = ', sync_key' if measurement_has_sync_key else ''
                key_value = (remote_sync_key(remote_row),) if measurement_has_sync_key else ()
                cursor.execute(
                    f'''
                    INSERT INTO spore_measurements (
                        image_id, length_um, width_um, measurement_type, gallery_rotation,
                        p1_x, p1_y, p2_x, p2_y, p3_x, p3_y, p4_x, p4_y,
                        measured_at, cloud_id{key_column}
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?{', ?' if key_value else ''})
                    ''',
                    (
                        write_values['image_id'],
                        write_values['length_um'],
                        write_values['width_um'],
                        write_values['measurement_type'],
                        write_values['gallery_rotation'],
                        write_values['p1_x'],
                        write_values['p1_y'],
                        write_values['p2_x'],
                        write_values['p2_y'],
                        write_values['p3_x'],
                        write_values['p3_y'],
                        write_values['p4_x'],
                        write_values['p4_y'],
                        write_values['measured_at'],
                        remote_measurement_id,
                        *key_value,
                    ),
                )
                new_local_measurement_id = _safe_int(cursor.lastrowid)
                imported += 1
                for job in MEASUREMENT_JOBS:            # owed with the row, in its transaction
                    observation_sync_state.record_pending_job(cursor, int(local_id), job, reason='pull')
                conn.commit()
                local_measurements_by_cloud_id[remote_measurement_id] = {
                    'id': new_local_measurement_id,
                    'cloud_id': remote_measurement_id,
                    'image_id': local_image_id,
                    'image_cloud_id': str(local_image.get('cloud_id') or '').strip() or None,
                    **write_values,
                }
                if new_local_measurement_id > 0:
                    local_measurements_by_id[new_local_measurement_id] = dict(local_measurements_by_cloud_id[remote_measurement_id])
                continue

            # The local image the measurement should live under has already
            # been resolved (via local_images_by_cloud_id above), so pin both
            # sides to the same cloud image id — image_id is identity, not
            # content, and this stops a stale/missing local images.cloud_id
            # from making every measurement on that image look "locally
            # modified". Routing through the shared comparator also picks up
            # float tolerance and sqlite/pgrest type normalisation.
            unit = observation_sync_state.measurement_unit(remote_measurement_id)
            _begin_row()
            if not overwrite_conflicts:
                if review_lock(cursor, int(local_id), [unit], AUTOMATIC) \
                        or observation_sync_state.load_child_op(cursor, 'measurement', unit) is not None:
                    conn.commit()
                    conflict = True
                    warnings.append(
                        f"obs {int(local_id)}: cloud measurement {remote_measurement_id} is under review "
                        f"or has an unsettled write; not applied"
                    )
                    continue
                # The local row, its parent and its baseline as they are now,
                # in the transaction that applies (an edit or a move made
                # since the lists above were read decides).
                current = cursor.execute(
                    'SELECT m.*, i.cloud_id AS image_cloud_id FROM spore_measurements m '
                    'JOIN images i ON i.id = m.image_id WHERE m.id = ?',
                    (_safe_int(local_measurement.get('id')),),
                ).fetchone()
                if current is None:
                    conn.commit()
                    continue                    # deleted locally meanwhile: its tombstone decides
                local_measurement = dict(current)
                baseline_row = observation_sync_state.child_baseline_row(
                    cursor, int(local_id), 'measurement', remote_measurement_id)
                decision = classify_measurement(
                    local_measurement, remote_row, baseline_row[0] if baseline_row else None,
                    cloud_image_id=str(local_measurement.get('image_cloud_id') or '').strip(),
                )
                if decision.action == MEASUREMENT_REVIEW:
                    conflict = True
                    # Recorded with the decision, in its transaction.
                    observation_sync_state.record_review(
                        cursor, int(local_id), [unit], reasons=[f'measurement_{decision.reason}', *decision.fields])
                    conn.commit()
                    warnings.append(
                        f"obs {int(local_id)}: skipped cloud measurement {remote_measurement_id} "
                        f"because the local copy changed and the cloud copy differs; review"
                    )
                    continue
                if decision.action == MEASUREMENT_SEND:
                    # This desktop's change: the push sends it.
                    conn.commit()
                    conflict = True
                    warnings.append(
                        f"obs {int(local_id)}: skipped cloud measurement {remote_measurement_id} "
                        f"because the local copy changed"
                    )
                    continue
                if decision.action != MEASUREMENT_APPLY:
                    conn.commit()
                    continue                    # the same values: nothing to apply, nothing owed

            write_values = _measurement_write_values(remote_row, local_image_id)
            # Gallery rotation is presentation state. For an existing
            # desktop-originated measurement, keep the desktop value even
            # while scientific cloud values are selected or refreshed.
            write_values['gallery_rotation'] = _safe_int(
                local_measurement.get('gallery_rotation')
            )
            cursor.execute(
                '''
                UPDATE spore_measurements
                SET image_id = ?,
                    length_um = ?,
                    width_um = ?,
                    measurement_type = ?,
                    gallery_rotation = ?,
                    p1_x = ?,
                    p1_y = ?,
                    p2_x = ?,
                    p2_y = ?,
                    p3_x = ?,
                    p3_y = ?,
                    p4_x = ?,
                    p4_y = ?,
                    measured_at = ?,
                    cloud_id = ?
                WHERE id = ?
                ''',
                (
                    write_values['image_id'],
                    write_values['length_um'],
                    write_values['width_um'],
                    write_values['measurement_type'],
                    write_values['gallery_rotation'],
                    write_values['p1_x'],
                    write_values['p1_y'],
                    write_values['p2_x'],
                    write_values['p2_y'],
                    write_values['p3_x'],
                    write_values['p3_y'],
                    write_values['p4_x'],
                    write_values['p4_y'],
                    write_values['measured_at'],
                    remote_measurement_id,
                    _safe_int(local_measurement.get('id')),
                ),
            )
            imported += 1
            if not overwrite_conflicts:
                # The applied cloud value is the row's baseline, in the same
                # transaction (a bulk baseline this pull may withhold for
                # another row's conflict never decides it).
                generation = cursor.execute('SELECT sync_link_generation FROM observations WHERE id = ?',
                                            (int(local_id),)).fetchone()
                version = remote_row.get('row_version')
                observation_sync_state.write_child_baseline(
                    cursor, kind='measurement', cloud_id=remote_measurement_id, observation_id=int(local_id),
                    link_generation=int((generation or [0])[0] or 0),
                    local_id=_safe_int(local_measurement.get('id')) or None,
                    row_version=version if isinstance(version, int) else None,
                    snapshot=measurement_snapshot_element(remote_row),
                )
            # The jobs these inputs feed are owed, with the applied value and
            # in its transaction (S4b).
            for job in MEASUREMENT_JOBS:
                observation_sync_state.record_pending_job(cursor, int(local_id), job, reason='pull')
            conn.commit()
    finally:
        conn.commit()
        conn.close()

    for key, template in (
        (
            'missing_remote_image',
            'obs {local_id}: skipped {count} cloud measurement(s) because cloud images {image_ids} are unavailable',
        ),
        (
            'excluded_image',
            'obs {local_id}: skipped {count} cloud measurement(s) on {image_count} excluded image(s): {image_ids}',
        ),
        (
            'tombstoned_image',
            'obs {local_id}: skipped {count} cloud measurement(s) because cloud images {image_ids} have a local tombstone',
        ),
        (
            'missing_local_anchor',
            'obs {local_id}: skipped {count} cloud measurement(s) because {image_count} image anchor(s) could not be materialized: {image_ids}',
        ),
    ):
        bucket = skip_groups.get(key)
        if not bucket:
            continue
        count = int(bucket.get('count') or 0)
        if count <= 0:
            continue
        image_ids = sorted(
            {str(value) for value in bucket.get('image_ids') or set()},
            key=lambda value: (len(value), value),
        )
        image_ids_text = ', '.join(image_ids) if image_ids else '?'
        image_count = len(image_ids) if image_ids else 1
        warnings.append(
            template.format(
                local_id=int(local_id),
                count=count,
                image_ids=image_ids_text,
                image_count=image_count,
            )
        )

    return {
        'warnings': warnings,
        'errors': [],
        'conflict': conflict,
        'imported': imported,
        'skipped_materialization': skipped_materialization,
        'failed': failed,
        'complete': not conflict and skipped_materialization == 0 and failed == 0,
    }


@_with_child_write_guard
def materialize_cloud_media_for_observation(
    client: SporelyCloudClient | None,
    local_observation_id: int | str,
    progress_cb: ProgressCallback | None = None,
) -> dict:
    summary = {
        'status': 'skipped',
        'reason': None,
        'local_observation_id': _safe_int(local_observation_id),
        'cloud_observation_id': None,
        'remote_images_considered': 0,
        'skipped_already_materialized': 0,
        'downloaded': 0,
        'failed': 0,
        'measurements_imported': 0,
        'warnings': [],
        'errors': [],
        'used_snapshot_data': False,
        'used_live_fallback': False,
    }

    profiler = _cloud_sync_current_profiler()
    owns_profiler = False
    profile_token = None
    if profiler is None and _cloud_sync_profile_enabled():
        profiler = CloudSyncProfiler()
        owns_profiler = True
        try:
            profile_token = _CLOUD_SYNC_PROFILE_CONTEXT.set(profiler)
        except Exception:
            profile_token = None

    def _finish(result_summary: dict) -> dict:
        if owns_profiler and profiler is not None:
            try:
                profiler.finish(result=result_summary)
            except Exception:
                pass
        return result_summary

    local_id = _safe_int(local_observation_id)
    if local_id <= 0:
        summary['reason'] = 'invalid_local_observation_id'
        if profile_token is not None:
            try:
                _CLOUD_SYNC_PROFILE_CONTEXT.reset(profile_token)
            except Exception:
                pass
        return _finish(summary)

    local_obs = ObservationDB.get_observation(local_id)
    if not local_obs:
        summary['reason'] = 'local_observation_not_found'
        if profile_token is not None:
            try:
                _CLOUD_SYNC_PROFILE_CONTEXT.reset(profile_token)
            except Exception:
                pass
        return _finish(summary)
    cloud_id = str(local_obs.get('cloud_id') or '').strip()
    summary['cloud_observation_id'] = cloud_id or None
    # B2: the baseline refresh below is guarded by this read and by the
    # baseline revision it started from.
    materialize_guard = guard_from_row(local_obs)
    _child_guard_holder()['guard'] = materialize_guard
    conn = get_connection()
    try:
        materialize_baseline_revision = observation_sync_state.baseline_revision(conn.cursor(), local_id)
    finally:
        conn.close()
    if not cloud_id:
        summary['reason'] = 'no_cloud_snapshot'
        if profile_token is not None:
            try:
                _CLOUD_SYNC_PROFILE_CONTEXT.reset(profile_token)
            except Exception:
                pass
        return _finish(summary)

    if client is None:
        client = SporelyCloudClient.from_stored_credentials()
    if client is None:
        summary['status'] = 'error'
        summary['errors'].append('Could not load Sporely Cloud credentials.')
        if profile_token is not None:
            try:
                _CLOUD_SYNC_PROFILE_CONTEXT.reset(profile_token)
            except Exception:
                pass
        return _finish(summary)

    snapshot_data = _parse_cloud_observation_snapshot(_load_cloud_observation_snapshot(cloud_id))
    snapshot_has_media = 'images' in snapshot_data and 'measurements' in snapshot_data

    remote = dict(snapshot_data.get('observation') or local_obs or {'id': cloud_id})
    # ``remote`` is the stored observation section itself, kept as stored.
    remote_is_stored_section = bool(snapshot_data.get('observation'))
    remote_images_raw: list[dict] = []
    remote_measurements_source: list[dict] = []

    if snapshot_has_media:
        summary['used_snapshot_data'] = True
        remote_images_raw = [dict(row or {}) for row in (snapshot_data.get('images') or [])]
        remote_measurements_source = [dict(row or {}) for row in (snapshot_data.get('measurements') or [])]
    else:
        # The child rows are read live; the observation row never is (D3,
        # deletion item 12): its baseline comes only from a save's
        # acknowledged row or a classified read.
        summary['used_live_fallback'] = True
        try:
            remote_images_raw = [
                dict(row or {})
                for row in (client.pull_image_metadata(cloud_id, include_deleted_for_sync=True) or [])
            ]
        except Exception as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise
            summary['errors'].append(f'obs {local_id}: could not fetch cloud image metadata: {exc}')
            remote_images_raw = []
        image_cloud_ids = [
            str(row.get('id') or '').strip()
            for row in remote_images_raw
            if str(row.get('id') or '').strip()
        ]
        try:
            remote_measurements_source = _pull_remote_measurements_for_images(client, image_cloud_ids)
        except Exception as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise
            summary['errors'].append(f'obs {local_id}: could not fetch cloud measurements: {exc}')
            remote_measurements_source = []

    _record_remote_image_tombstones(
        remote_images_raw,
        local_observation_id=local_id,
        cloud_observation_id=cloud_id,
    )

    active_remote_images = [
        row
        for row in remote_images_raw
        if should_pull_cloud_image_to_desktop(row)
        and not str(row.get('deleted_at') or '').strip()
        and str(row.get('id') or '').strip()
    ]
    active_remote_images.sort(
        key=lambda row: (int(row.get('sort_order') or 0), str(row.get('id') or ''))
    )
    summary['remote_images_considered'] = len(active_remote_images)

    remote_measurements_by_obs = _group_remote_measurements_by_observation(
        remote_images_raw,
        remote_measurements_source,
    )
    remote_measurements = [dict(row or {}) for row in remote_measurements_by_obs.get(cloud_id, [])]

    local_images_by_cloud_id, local_images_by_id = _load_local_image_lookup(local_id)
    tombstoned_remote_image_ids = _local_tombstoned_cloud_image_ids(
        [str(row.get('id') or '').strip() for row in active_remote_images]
    )

    progress_state = {'done': 0, 'total': 0}
    if active_remote_images:
        _extend_progress_total(progress_state, len(active_remote_images))

    observation_folder = str(local_obs.get('folder_path') or '').strip()
    if observation_folder:
        base_folder = Path(observation_folder)
    else:
        try:
            base_folder = ObservationDB._build_observation_folder_path(
                local_obs.get('genus'),
                local_obs.get('species'),
                local_obs.get('date'),
            )
        except Exception:
            base_folder = get_images_dir() / f'observation_{local_id}'

    def _local_image_asset_path(local_image: dict | None) -> Path | None:
        if not local_image:
            return None
        return _resolve_existing_local_image_asset_path(local_image.get('filepath'))

    def _fallback_local_image_path(remote_image: dict) -> Path:
        filename = Path(str(remote_image.get('original_filename') or '')).name
        if not filename:
            filename = f"{str(remote_image.get('id') or local_id).strip() or local_id}.jpg"
        return base_folder / filename

    def _ensure_local_cloud_link(local_image: dict, remote_image: dict) -> None:
        cloud_image_id = str(remote_image.get('id') or '').strip()
        if not cloud_image_id:
            return
        local_image_id = _safe_int(local_image.get('id'))
        if local_image_id <= 0:
            return

        # Local link only: no identity is written onto the cloud row.
        current_cloud_id = str(local_image.get('cloud_id') or '').strip()
        if current_cloud_id != cloud_image_id:
            conn = get_connection()
            try:
                conn.execute('BEGIN IMMEDIATE')
                if not observation_sync_state.child_write_allowed(conn.cursor(), local_id):
                    conn.rollback()
                    return      # unlinked or edited during the download (B2)
                conn.execute(
                    'UPDATE images SET cloud_id = ?, synced_at = ? WHERE id = ?',
                    (cloud_image_id, datetime.now(timezone.utc).isoformat(), local_image_id),
                )
                conn.commit()
                local_image['cloud_id'] = cloud_image_id
            finally:
                conn.close()

    for idx, remote_image in enumerate(active_remote_images, start=1):
        cloud_image_id = str(remote_image.get('id') or '').strip()
        if not cloud_image_id:
            continue
        if cloud_image_id in tombstoned_remote_image_ids:
            warning = _tombstoned_cloud_image_warning(local_id, cloud_image_id)
            summary['warnings'].append(warning)
            print(f'[cloud_sync] Warning: {warning}')
            continue

        _emit_progress(
            progress_cb,
            _format_cloud_sync_observation_status(
                remote,
                f"Materializing cloud image {idx}/{len(active_remote_images)}: {cloud_image_id}…",
            ),
            progress_state,
        )

        local_image = local_images_by_cloud_id.get(cloud_image_id)

        if child_unit_locked(local_id, f'photo:{cloud_image_id}', AUTOMATIC):
            # The review rule, per photo (S4b): a reviewed photo gets no
            # cloud metadata or bytes until the user decides it.
            summary['warnings'].append(f'obs {local_id}: cloud image {cloud_image_id} is under review; '
                                       f'not materialized')
            _advance_progress(progress_state, 1)
            continue
        if local_image is not None and f'photo:{cloud_image_id}' in _photos_with_unsettled_writes(local_id):
            # An unsettled write of this desktop holds the photo: no cached
            # metadata or bytes are applied until a sync settles it (S4).
            summary['warnings'].append(f'obs {local_id}: cloud image {cloud_image_id} has an unsettled write; '
                                       f'not materialized until a sync settles it')
            _advance_progress(progress_state, 1)
            continue

        if local_image is not None:
            if _is_metadata_only_microscope_cloud_image(remote_image):
                _ensure_local_metadata_only_microscope_anchor(
                    client,
                    local_id,
                    remote_image,
                    local_image=local_image,
                )
                summary['skipped_already_materialized'] += 1
                _ensure_local_cloud_link(local_image, remote_image)
                _advance_progress(progress_state, 1)
                continue

            existing_asset_path = _local_image_asset_path(local_image)
            if existing_asset_path is not None:
                summary['skipped_already_materialized'] += 1
                _ensure_local_cloud_link(local_image, remote_image)
                _advance_progress(progress_state, 1)
                continue

            repair_local_image = dict(local_image)
            if not str(repair_local_image.get('filepath') or '').strip():
                repair_local_image['filepath'] = str(_fallback_local_image_path(remote_image))
            try:
                _sync_existing_remote_image_to_local(
                    client,
                    repair_local_image,
                    remote_image,
                    materialize_remote_images=True,
                )
            except CloudSyncError as exc:
                if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                    raise
                summary['failed'] += 1
                summary['errors'].append(
                    f'obs {local_id}: could not repair cloud image {cloud_image_id}: {exc}'
                )
                _advance_progress(progress_state, 1)
                continue
            except Exception as exc:
                if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                    raise
                summary['failed'] += 1
                summary['errors'].append(
                    f'obs {local_id}: could not repair cloud image {cloud_image_id}: {exc}'
                )
                _advance_progress(progress_state, 1)
                continue

            summary['downloaded'] += 1
            _ensure_local_cloud_link(repair_local_image, remote_image)
            local_images_by_cloud_id, local_images_by_id = _load_local_image_lookup(local_id)
            _advance_progress(progress_state, 1)
            continue

        if _is_metadata_only_microscope_cloud_image(remote_image):
            local_image_id = _ensure_local_metadata_only_microscope_anchor(
                client,
                local_id,
                remote_image,
            )
            if local_image_id is None:
                summary['failed'] += 1
                summary['errors'].append(
                    f'obs {local_id}: failed to materialize cloud image {cloud_image_id}'
                )
            else:
                summary['skipped_already_materialized'] += 1
            _advance_progress(progress_state, 1)
            continue

        try:
            warnings = _apply_remote_images_to_local(
                client,
                local_id,
                [remote_image],
                allow_delete=False,
                materialize_remote_images=True,
            )
            if warnings:
                summary['warnings'].extend(warnings)
        except CloudSyncError as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise
            summary['failed'] += 1
            summary['errors'].append(
                f'obs {local_id}: could not materialize cloud image {cloud_image_id}: {exc}'
            )
            _advance_progress(progress_state, 1)
            continue
        except Exception as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise
            summary['failed'] += 1
            summary['errors'].append(
                f'obs {local_id}: could not materialize cloud image {cloud_image_id}: {exc}'
            )
            _advance_progress(progress_state, 1)
            continue

        local_images_by_cloud_id, local_images_by_id = _load_local_image_lookup(local_id)
        created_local_image = local_images_by_cloud_id.get(cloud_image_id)
        if created_local_image is None or _local_image_asset_path(created_local_image) is None:
            summary['failed'] += 1
            summary['errors'].append(
                f'obs {local_id}: failed to materialize cloud image {cloud_image_id}'
            )
            _advance_progress(progress_state, 1)
            continue

        summary['downloaded'] += 1
        _ensure_local_cloud_link(created_local_image, remote_image)
        _advance_progress(progress_state, 1)

    measurement_result = _import_remote_measurements_for_observation(
        client,
        local_id,
        cloud_id,
        remote_images=remote_images_raw,
        remote_measurements=remote_measurements_source,
        materialize_remote_images=False,
    )
    summary['measurements_imported'] = int(measurement_result.get('imported') or 0)
    if measurement_result.get('warnings'):
        summary['warnings'].extend(str(warning) for warning in measurement_result.get('warnings') or [])
    if measurement_result.get('conflict'):
        summary['warnings'].append(
            f'obs {local_id}: some cloud measurements need review before they can be linked locally'
        )

    # Without a stored observation section there is no baseline to carry:
    # the media is materialized and the next pull's classified read stores
    # the baseline (the observation row is never read here, D3).
    if remote_is_stored_section:
        try:
            _store_snapshot_then_commit(
                lambda snapshot: commit_sync_result(
                    materialize_guard, baseline=snapshot,
                    expected_baseline_revision=materialize_baseline_revision,
                ),
                client,
                cloud_id,
                remote=remote,
                remote_images=remote_images_raw,
                remote_measurements=remote_measurements_source,
                # The stored observation section itself: kept as stored,
                # never rebuilt through the live-row field list.
                keep_observation_section=True,
            )
        except Exception as exc:
            if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
                raise
            summary['warnings'].append(f'obs {local_id}: could not refresh cloud snapshot: {exc}')

    try:
        _refresh_local_cloud_media_signature(local_id)
    except Exception as exc:
        if is_cloud_auth_error(exc) or is_cloud_temporary_unavailable_error(exc):
            raise
        summary['warnings'].append(f'obs {local_id}: could not refresh local media signature: {exc}')

    if summary['failed'] > 0 or summary['errors']:
        summary['status'] = 'partial'
    else:
        summary['status'] = 'ok'
    if profile_token is not None:
        try:
            _CLOUD_SYNC_PROFILE_CONTEXT.reset(profile_token)
        except Exception:
            pass
    return _finish(summary)


# D3: the save scheduler composes two facade helpers it may not import.
install_facade_hooks(
    apply_remote_fields=lambda *args, **kwargs: _apply_remote_observation_fields(*args, **kwargs),
    sleep_backoff=lambda delivery: _sleep_supabase_backoff(delivery),
)
