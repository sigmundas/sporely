"""Data access layer for database operations"""
import sqlite3
import shutil
import re
import json
import uuid
import os
import time
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any, List, Optional, Tuple
from datetime import datetime
from .schema import (
    get_app_settings,
    get_connection,
    get_database_path,
    get_reference_connection,
    get_images_dir,
    get_calibrations_dir,
    LEGACY_RECOVERY_MARKER_COLUMN,
    new_sync_key,
    save_app_settings,
    APP_SETTINGS_LOCK,
)
from .observation_sync_state import (
    CHILD_REVIEW_SQL,
    child_write_allowed,
    forget_cloud_binding,
    kept_local_ids,
    mark_child_pending,
    queue_measurement_deletions,
    record_child_edits_for_images,
    record_child_edits_for_measurements,
    record_local_child_edit,
    record_local_edit,
    record_local_unit_edit,
)
from utils.exif_reader import get_image_datetime
from utils.calibration_assets import (
    build_reference_cache_asset_payload,
    extract_calibration_asset_payloads,
)
from utils.publish_targets import (
    PUBLISH_TARGET_ARTSOBS_NO,
    normalize_publish_target,
    infer_publish_target_from_coords,
)
from database.reverse_location_lookup import normalize_country_code
from utils.taxon_identity import STATE_NONE, STATE_SPORELY, TaxonIdentity
from utils.objective_keys import is_safe_objective_key
from utils.cloud_sync_impl.reconciliation.location_provenance import (
    coordinates_match,
    provenance_text,
)

_UNSET = object()
# Sentinel for creation functions' ``sync_key`` argument. Omitted means a
# local creation, which mints a fresh key. An explicit value (including None
# for a pulled cloud row without a key) is stored as given and never minted.
MINT_SYNC_KEY = object()


# Public name for "leave this field as it is" in :class:`ScaleChange`.
KEEP_FIELD = _UNSET


@dataclass(frozen=True)
class ScaleChange:
    """A new scale for one image, for :meth:`MeasurementDB.apply_scale_changes`.

    ``objective_name`` and ``calibration_id`` are written only when given
    (``_UNSET`` leaves them alone; ``None`` clears them).
    """

    image_id: int
    scale: float
    objective_name: Any = _UNSET
    calibration_id: Any = _UNSET
    # The scale the measurements were made at, when the caller knows it
    # better than the image row (Mål's scale in use); else the row's.
    old_scale: Any = _UNSET


def _point_distance(x1, y1, x2, y2) -> float:
    return math.hypot(float(x2) - float(x1), float(y2) - float(y1))


def _multiline_points(notes) -> list | None:
    """The polyline a multi-line measurement keeps in its notes, or None."""
    if not isinstance(notes, str) or "multiline" not in notes:
        return None
    try:
        points = json.loads(notes).get("multiline")
    except (ValueError, AttributeError):
        return None
    if not isinstance(points, list) or len(points) < 2:
        return None
    result = []
    for point in points:
        if (
            not isinstance(point, (list, tuple))
            or len(point) < 2
            or not all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in point[:2])
        ):
            return None
        result.append((float(point[0]), float(point[1])))
    return result


@dataclass(frozen=True)
class ObjectiveChoice:
    """An objective for :meth:`ImageDB.apply_microscope_settings`: its key, scale and calibration."""

    key: str
    scale: float
    calibration_id: Any = None


@dataclass(frozen=True)
class MicroscopeSettingsOutcome:
    """What a batch change does (preview) or did (apply)."""

    image_ids: tuple[int, ...]  # microscope images that change
    measurements: int  # measurements recalculated for a new scale
    skipped_field_images: int  # selected images that are not microscope images


# Batch-editable image columns besides the objective (stage 8).
MICROSCOPE_SETTING_COLUMNS = ("contrast", "mount_medium", "stain")
MICROSCOPE_SETTINGS_EVENT = "microscope_settings_changed"
# Session-log kind for edits made after the fact: not a microscopy session,
# so the offline time matcher (which reads "offline") never sees it.
EDIT_SESSION_KIND = "edit"


def _same_value(a, b) -> bool:
    if a is None or b is None:
        return a is b
    return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-12)


# Points that no longer give the stored length at the old scale (by more than
# this) are not trusted: the stored µm value is scaled by the ratio instead.
_POINTS_MATCH_TOLERANCE = 0.01


def rescaled_measurement_size(row: dict, old_scale, new_scale: float):
    """``(length_um, width_um)`` for ``row`` at ``new_scale`` (µm per pixel), or None.

    Recomputed from what was clicked whenever that is stored, the same way the
    measurement was made: a multi-line measurement from the polyline in its
    notes (width stays empty), two crossing lines from all four points (longer
    is the length), a single line from two points. The points are used only
    while they still give the stored length at the old scale: resizing an
    image scales the point columns but not the polyline in the notes, and a
    multi-line measurement pulled from the cloud keeps only its first two
    points. Otherwise, and for a row without points, the stored values are
    scaled by the ratio of the scales, which needs the old one. ``None``
    means the row cannot be rescaled and is left alone.
    """
    try:
        new_scale = float(new_scale)
    except (TypeError, ValueError):
        return None
    if not new_scale > 0:
        return None
    try:
        old_scale = float(old_scale) if old_scale is not None else None
    except (TypeError, ValueError):
        old_scale = None
    if old_scale is not None and not old_scale > 0:
        old_scale = None

    def _by_ratio(value):
        if value is None or old_scale is None:
            return value
        return float(value) * new_scale / old_scale

    stored_length = row.get("length_um")

    def _points_match(length_pixels: float) -> bool:
        if old_scale is None or stored_length is None:
            return old_scale is None  # nothing to check against: trust the points
        stored = float(stored_length)
        if stored <= 0:
            return False
        return abs(length_pixels * old_scale - stored) <= _POINTS_MATCH_TOLERANCE * stored

    polyline = _multiline_points(row.get("notes"))
    keys = [f"p{i}_{axis}" for i in range(1, 5) for axis in ("x", "y")]
    values = [row.get(key) for key in keys]
    if polyline is not None:
        pixels = sum(_point_distance(*a, *b) for a, b in zip(polyline, polyline[1:]))
        if _points_match(pixels):
            return pixels * new_scale, _by_ratio(row.get("width_um"))
    elif all(value is not None for value in values):
        first = _point_distance(*values[0:4])
        second = _point_distance(*values[4:8])
        if _points_match(max(first, second)):
            return max(first, second) * new_scale, min(first, second) * new_scale
    elif all(value is not None for value in values[0:4]):
        pixels = _point_distance(*values[0:4])
        if _points_match(pixels):
            return pixels * new_scale, _by_ratio(row.get("width_um"))
    if old_scale is None or stored_length is None:
        return None
    return _by_ratio(stored_length), _by_ratio(row.get("width_um"))


def _resolve_sync_key(sync_key: object) -> str | None:
    if sync_key is MINT_SYNC_KEY:
        return new_sync_key()
    return sync_key

# Per-image cloud lifecycle state used by the gallery UI and other consumers.
# NONE           — image has no cloud copy (never uploaded, or upload cleared).
# UPLOADED       — image has a live cloud copy on Sporely Cloud.
# DELETE_PENDING — a local tombstone was queued but cloud sync hasn't run yet;
#                  the remote observation image is still visible until sync
#                  pushes the tombstone.
# DELETED        — cloud sync has marked the remote row deleted
#                  (observation_images.deleted_at is set). The remote row
#                  drops out of web/mobile queries; physical storage bytes
#                  remain until the server-side purge window elapses and is
#                  a separate lifecycle we do not manage from the client.
# METADATA_ONLY  — the cloud row exists only as a foreign-key anchor for
#                  public spore measurements; no image bytes are stored.
CLOUD_IMAGE_STATE_NONE = "none"
CLOUD_IMAGE_STATE_UPLOADED = "uploaded"
CLOUD_IMAGE_STATE_DELETE_PENDING = "delete_pending"
CLOUD_IMAGE_STATE_DELETED = "deleted"
CLOUD_IMAGE_STATE_METADATA_ONLY = "metadata_only"


def derive_image_cloud_state(
    cloud_id,
    tombstone: dict | None,
    *,
    metadata_only: bool = False,
) -> str:
    """Return the canonical actual cloud state for one local image row."""
    if not str(cloud_id or "").strip():
        return CLOUD_IMAGE_STATE_NONE
    if metadata_only and not tombstone:
        return CLOUD_IMAGE_STATE_METADATA_ONLY
    if not tombstone:
        return CLOUD_IMAGE_STATE_UPLOADED
    if str(tombstone.get("delete_synced_at") or "").strip():
        return CLOUD_IMAGE_STATE_DELETED
    return CLOUD_IMAGE_STATE_DELETE_PENDING

# Stage 3B.3: whitelist of taxon-rank values the observation editor may
# persist. Anything outside this set (including empty string) is coerced to
# NULL so the observation store never carries garbage ranks like "section"
# or "genus of Fungi".
_ALLOWED_TAXON_RANK_SNAPSHOTS = frozenset(
    {"genus", "species", "subspecies", "variety", "form", "aggregate"}
)


def _sanitize_taxon_rank_snapshot(value):
    """Coerce a rank_snapshot input into either ``None`` or a whitelisted
    string. ``_UNSET`` passes through untouched — callers use it to skip the
    column entirely."""
    if value is _UNSET or value is None:
        return value
    text = str(value).strip().lower()
    if text in _ALLOWED_TAXON_RANK_SNAPSHOTS:
        return text
    return None


def _sanitize_scientific_name_snapshot(value):
    """Store the observer's picked string verbatim (only whitespace-strip),
    reject empty. ``_UNSET`` passes through untouched."""
    if value is _UNSET or value is None:
        return value
    text = str(value).strip()
    return text or None


def coherent_identity_columns(
    *,
    sporely_taxon_id=_UNSET,
    taxon_identity_state=_UNSET,
    taxon_identity_proof=_UNSET,
    taxon_identity_source_system=_UNSET,
    taxon_identity_namespace=_UNSET,
    taxon_identity_external_id=_UNSET,
    taxon_identity_raw_external_id=_UNSET,
    taxon_identity_provenance=_UNSET,
):
    """Resolve an identity write into ONE coherent set of columns, or ``None``.

    Taxonomy-v2 closeout Stage 2. An observation's taxonomy identity is a
    single typed value spread over seven columns, and treating those columns
    as independently-writable fields produced incoherent rows:

    * replacing a proven integer while supplying only ONE provenance field
      (say ``taxon_identity_raw_external_id``) left the previous
      ``sporely_v2`` state and ``taxonomy_v2_artifact`` proof in place, so the
      replacement integer read back as proven — reproduced as
      ``integer 99 / sporely_v2 / taxonomy_v2_artifact``;
    * switching provenance to ``external_unresolved`` without naming the
      integer left the old integer AND the old proof behind — reproduced as
      ``integer 83668 / external_unresolved / taxonomy_v2_artifact``, a row
      that contradicts itself.

    So a write that touches ANY identity field rewrites ALL of them: the
    supplied fields are the complete new identity and everything unsupplied is
    NULL. Nothing is inherited from the previous row, because inheritance is
    what made a partial write look proven.

    The result is normalized through :class:`~utils.taxon_identity.TaxonIdentity`,
    which is the same type every reader uses, so a write cannot produce a state
    a reader would reject.

    A bare positive integer with no provenance is REFUSED — the integer is
    dropped. "Make it impossible for the desktop client to assign
    ``sporely_taxon_id`` from an unqualified integer" is the stage's objective,
    and storing it unverified would still be assigning it. Pre-existing legacy
    rows are untouched by this: they are read as legacy-unverified, and
    ``database/migrate_observations_sporely_id.py`` is what re-verifies them.

    Returns ``None`` when no identity field was supplied, so an unrelated
    update leaves the identity completely alone.
    """
    supplied = {
        'sporely_taxon_id': sporely_taxon_id,
        'taxon_identity_state': taxon_identity_state,
        'taxon_identity_proof': taxon_identity_proof,
        'taxon_identity_source_system': taxon_identity_source_system,
        'taxon_identity_namespace': taxon_identity_namespace,
        'taxon_identity_external_id': taxon_identity_external_id,
        'taxon_identity_raw_external_id': taxon_identity_raw_external_id,
        'taxon_identity_provenance': taxon_identity_provenance,
    }
    if all(value is _UNSET for value in supplied.values()):
        return None

    candidate = {
        key: (None if value is _UNSET else value)
        for key, value in supplied.items()
    }
    candidate['sporely_taxon_id'] = _sanitize_sporely_taxon_id(
        candidate['sporely_taxon_id']
    )
    for key in tuple(candidate):
        if key != 'sporely_taxon_id':
            candidate[key] = _sanitize_identity_text(candidate[key])

    identity = TaxonIdentity.from_row(candidate)
    if identity.is_legacy_unverified:
        # A bare integer arriving through this API is unqualified by
        # definition — nothing accompanying it says where it came from.
        return {key: None for key in supplied}
    if identity.state == STATE_NONE:
        # "No identity" is stored as NULL rather than the explicit
        # `no_identity_evidence` token. Both read back as STATE_NONE, and NULL
        # keeps the desktop columns consistent with `sporely-web`, whose CHECK
        # constraint admits only NULL or the two identity-bearing states.
        return {key: None for key in supplied}
    return identity.to_row()


def _sanitize_identity_text(value):
    """Coerce a taxonomy-identity provenance column into ``None`` or text.

    ``_UNSET`` passes through untouched. Values are stored verbatim apart
    from whitespace trimming: the raw provider identifier in particular must
    survive unchanged (``NBIC:53482``), so nothing here strips prefixes or
    reinterprets digits.
    """
    if value is _UNSET or value is None:
        return value if value is _UNSET else None
    text = str(value).strip()
    return text or None


def _sanitize_sporely_taxon_id(value):
    """Coerce a ``sporely_taxon_id`` input into ``None`` or a positive int.

    ``_UNSET`` passes through untouched — callers use it to skip the column
    entirely. Empty strings and non-numeric values become ``None`` so bad
    payloads never poison the identity column.
    """
    if value is _UNSET:
        return value
    if value is None or value == "":
        return None
    try:
        v = int(value)
    except (TypeError, ValueError):
        return None
    return v if v > 0 else None
_CLOUD_APP_SETTING_KEYS = {
    "cloud_last_pull_at",
    "cloud_last_sync_at",
    "cloud_last_sync_error_count",
    "cloud_last_sync_errors_json",
    "cloud_last_sync_status",
    "cloud_last_sync_summary",
    "cloud_recent_import_local_ids",
    "linked_cloud_user_id",
}
_CLOUD_SQLITE_SETTING_PREFIXES = (
    "sporely_cloud_snapshot_obs_",
    "sporely_cloud_image_file_sig_",
    "sporely_cloud_local_media_sig_obs_",
    "sporely_cloud_explicit_image_restore_source_",
    "sporely_cloud_child_create_pending_obs_",
    "sporely_cloud_identity_release_refusal_",
)
_CLOUD_SQLITE_SETTING_KEYS = {
    "sporely_cloud_media_signature_v1",
}
_OBS_DEBUG_TIMING = bool(os.environ.get("SPORELY_DEBUG_RAW_TIMING"))


def _obs_timing_log(stage: str, start: float | None, *, detail: str = "") -> None:
    if not _OBS_DEBUG_TIMING or start is None:
        return
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    if detail:
        print(f"[raw-timing] observations {stage}: {elapsed_ms:.1f} ms | {detail}")
    else:
        print(f"[raw-timing] observations {stage}: {elapsed_ms:.1f} ms")

# Images directory
def _images_dir() -> Path:
    return get_images_dir()


def _thumbnails_dir() -> Path:
    return get_database_path().parent / "thumbnails"


def _path_under_root(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
        return True
    except Exception:
        return False


def _path_strictly_under_root(path: Path, root: Path) -> bool:
    """True when ``path`` resolves inside ``root`` and is not ``root`` itself."""
    try:
        resolved_root = root.resolve()
        return resolved_root in path.resolve().parents
    except Exception:
        return False


def _observation_folder_move_is_managed(source: str, destination: str) -> bool:
    """True when an observation folder rename stays inside the images folder.

    Both folders must resolve strictly inside the images folder, and the
    destination must not lie inside the source (that would move a folder,
    such as a genus folder, into itself).
    """
    root = _images_dir()
    if not (
        _path_strictly_under_root(Path(source), root)
        and _path_strictly_under_root(Path(destination), root)
    ):
        return False
    try:
        return not _path_under_root(Path(destination), Path(source))
    except Exception:
        return False


def _folder_used_by_other_observation(cursor, observation_id: int, folder: str) -> bool:
    """True when another observation's folder or image files lie in ``folder``."""
    prefixes = {str(Path(folder)).rstrip("/\\")}
    try:
        prefixes.add(str(Path(folder).resolve()).rstrip("/\\"))
    except Exception:
        pass
    for prefix in prefixes:
        if not prefix:
            continue
        for separator in ("/", "\\"):
            start = prefix + separator
            row = cursor.execute(
                """
                SELECT 1 FROM images
                WHERE observation_id IS NOT ?
                  AND (substr(filepath, 1, length(?)) = ?
                       OR substr(COALESCE(original_filepath, ''), 1, length(?)) = ?)
                LIMIT 1
                """,
                (observation_id, start, start, start, start),
            ).fetchone()
            if row:
                return True
        row = cursor.execute(
            "SELECT 1 FROM observations WHERE id != ? AND folder_path = ? LIMIT 1",
            (observation_id, prefix),
        ).fetchone()
        if row:
            return True
    return False


def _objective_calibrations_dir(
    objective_key: str | None, root: Path | None = None
) -> Path | None:
    """The calibrations sub-folder for ``objective_key``, or None if unsafe.

    Objective keys can come from imported bundles, archives or the cloud, so a
    key that is not a single path component (absolute, ``..``, separators), or
    whose folder resolves outside the calibrations folder (for example via a
    symlink), names no folder that may be removed.
    """
    if not is_safe_objective_key(objective_key):
        return None
    root = get_calibrations_dir() if root is None else Path(root)
    cal_dir = root / str(objective_key)
    if not _path_strictly_under_root(cal_dir, root):
        return None
    return cal_dir


objective_calibrations_dir = _objective_calibrations_dir


def _remove_file_under_root(path_value: str | None, root: Path) -> str | None:
    if not path_value:
        return None
    try:
        path = Path(path_value).resolve()
        if not _path_under_root(path, root):
            return None
        if path.exists() and path.is_file():
            path.unlink()
            _prune_empty_dirs(path.parent, root)
    except Exception as exc:
        print(f"Warning: Could not delete file {path_value}: {exc}")
        return str(path_value)
    return None


def _prune_empty_dirs(start_dir: str | Path | None, root: Path) -> list[str]:
    if not start_dir:
        return []
    failed: list[str] = []
    try:
        current = Path(start_dir).resolve()
        resolved_root = root.resolve()
    except Exception:
        return failed
    while current != resolved_root and _path_under_root(current, resolved_root):
        try:
            current.rmdir()
        except FileNotFoundError:
            pass
        except OSError:
            break
        except Exception as exc:
            print(f"Warning: Could not remove empty folder {current}: {exc}")
            failed.append(str(current))
            break
        current = current.parent
    return failed


def _sqlite_now_text() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _observations_has_updated_at(cursor) -> bool:
    try:
        cursor.execute("PRAGMA table_info(observations)")
        return any(str(row[1] or '') == 'updated_at' for row in cursor.fetchall())
    except Exception:
        return False


def _table_columns(cursor, table_name: str) -> set[str]:
    try:
        cursor.execute(f"PRAGMA table_info({table_name})")
        return {str(row[1] or "") for row in cursor.fetchall()}
    except sqlite3.OperationalError:
        return set()


def _fork_image_sync_identity(cursor, image_id: int) -> None:
    """Make an image's measurements and sync keys those of new records.

    For an image that becomes a new cloud row (moved, or republished after a
    cloud delete): its measurements lose their ``cloud_id``, and the image and
    its measurements get fresh sync keys and a cleared legacy-recovery
    marker. The caller clears the image's own ``cloud_id``.
    """
    image_columns = _table_columns(cursor, "images")
    measurement_columns = _table_columns(cursor, "spore_measurements")
    if "sync_key" in image_columns:
        cursor.execute(
            "UPDATE images SET sync_key = ? WHERE id = ?", (new_sync_key(), image_id),
        )
    if LEGACY_RECOVERY_MARKER_COLUMN in image_columns:
        cursor.execute(
            f"UPDATE images SET {LEGACY_RECOVERY_MARKER_COLUMN} = 0 WHERE id = ?", (image_id,),
        )
    if "cloud_id" in measurement_columns:
        cursor.execute(
            "UPDATE spore_measurements SET cloud_id = NULL WHERE image_id = ?", (image_id,),
        )
    if LEGACY_RECOVERY_MARKER_COLUMN in measurement_columns:
        cursor.execute(
            f"UPDATE spore_measurements SET {LEGACY_RECOVERY_MARKER_COLUMN} = 0 "
            f"WHERE image_id = ?",
            (image_id,),
        )
    if "sync_key" in measurement_columns:
        measurement_ids = [
            row[0] for row in cursor.execute(
                "SELECT id FROM spore_measurements WHERE image_id = ?", (image_id,),
            ).fetchall()
        ]
        cursor.executemany(
            "UPDATE spore_measurements SET sync_key = ? WHERE id = ?",
            [(new_sync_key(), measurement_id) for measurement_id in measurement_ids],
        )


def update_observation_sync_state(
    cursor,
    observation_id: int | None,
    *,
    cloud_id: str | object = _UNSET,
    sync_status: str | object = _UNSET,
    synced_at: str | object = _UNSET,
    clear_sync_error_state: bool = False,
    sync_error_code: str | object = _UNSET,
    sync_error_message: str | object = _UNSET,
    sync_blocked_reason: str | object = _UNSET,
    sync_blocked_at: str | object = _UNSET,
) -> None:
    """Update sync metadata fields on one observation when the columns exist."""
    try:
        obs_id = int(observation_id or 0)
    except (TypeError, ValueError):
        return
    if obs_id <= 0:
        return

    columns = _table_columns(cursor, "observations")
    updates: list[str] = []
    values: list[object] = []

    if cloud_id is not _UNSET and "cloud_id" in columns:
        updates.append("cloud_id = ?")
        values.append(cloud_id)
    if sync_status is not _UNSET and "sync_status" in columns:
        updates.append("sync_status = ?")
        values.append(sync_status)
    if synced_at is not _UNSET and "synced_at" in columns:
        updates.append("synced_at = ?")
        values.append(synced_at)

    error_fields = (
        ("sync_error_code", sync_error_code),
        ("sync_error_message", sync_error_message),
        ("sync_blocked_reason", sync_blocked_reason),
        ("sync_blocked_at", sync_blocked_at),
    )
    for column_name, value in error_fields:
        if column_name not in columns:
            continue
        if clear_sync_error_state:
            updates.append(f"{column_name} = NULL")
        elif value is not _UNSET:
            updates.append(f"{column_name} = ?")
            values.append(value)

    if not updates:
        return

    values.append(obs_id)
    cursor.execute(
        f"UPDATE observations SET {', '.join(updates)} WHERE id = ?",
        values,
    )


def reset_cloud_sync_state() -> dict[str, int]:
    """Remove all local cloud links so the DB can bind to a new account."""
    conn = get_connection()
    try:
        cursor = conn.cursor()
        observations_cols = _table_columns(cursor, "observations")
        images_cols = _table_columns(cursor, "images")
        measurements_cols = _table_columns(cursor, "spore_measurements")
        settings_cols = _table_columns(cursor, "settings")

        observation_count = 0
        image_count = 0
        measurement_count = 0
        settings_count = 0

        if {"cloud_id", "sync_status"}.issubset(observations_cols):
            # One transaction: a new link generation for every row, no link,
            # no intents, reviews or baselines of the old account (B2). A
            # sync still running for the old account cannot put any back.
            observation_count = forget_cloud_binding(cursor, status="dirty")

        if "cloud_id" in images_cols:
            set_parts = ["cloud_id = NULL"]
            if "synced_at" in images_cols:
                set_parts.append("synced_at = NULL")
            cursor.execute(f"UPDATE images SET {', '.join(set_parts)}")
            image_count = cursor.rowcount if cursor.rowcount is not None else 0

        if "cloud_id" in measurements_cols:
            cursor.execute("UPDATE spore_measurements SET cloud_id = NULL")
            measurement_count = cursor.rowcount if cursor.rowcount is not None else 0

        if {"key", "value"}.issubset(settings_cols):
            for key in sorted(_CLOUD_SQLITE_SETTING_KEYS):
                cursor.execute("DELETE FROM settings WHERE key = ?", (key,))
                settings_count += max(0, cursor.rowcount or 0)
            for prefix in _CLOUD_SQLITE_SETTING_PREFIXES:
                cursor.execute("DELETE FROM settings WHERE key LIKE ?", (f"{prefix}%",))
                settings_count += max(0, cursor.rowcount or 0)

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    removed_app_settings = 0
    with APP_SETTINGS_LOCK:  # no other write may land between the read and the save
        app_settings = get_app_settings()
        for key in sorted(_CLOUD_APP_SETTING_KEYS):
            if key in app_settings:
                removed_app_settings += 1
                app_settings.pop(key, None)
        if removed_app_settings:
            save_app_settings(app_settings)

    return {
        "observations": observation_count,
        "images": image_count,
        "measurements": measurement_count,
        "settings": settings_count,
        "app_settings": removed_app_settings,
    }


def _transform_multiline_notes(notes, fx, fy):
    """Apply ``fx`` / ``fy`` to a multiline path stored as JSON in ``notes``.

    Uses the same ``{"multiline"`` marker the renderer looks for. Anything else
    (Q text, free text, unreadable JSON, a path that is not a list of numeric
    ``[x, y]`` pairs) is returned unchanged.
    """
    if not notes or '{"multiline"' not in str(notes):
        return notes
    try:
        data = json.loads(notes)
    except (ValueError, TypeError):
        return notes
    path = data.get("multiline") if isinstance(data, dict) else None
    if not isinstance(path, list):
        return notes
    for point in path:
        if (
            not isinstance(point, (list, tuple))
            or len(point) != 2
            or not all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in point)
        ):
            return notes
    try:
        data["multiline"] = [[fx(float(x)), fy(float(y))] for x, y in path]
    except (OverflowError, ValueError):
        return notes
    return json.dumps(data)


def _rescale_measurements_on_cursor(cursor, image_id: int, ratio: float) -> int:
    """Multiply an image's measured lengths and widths by ``ratio``.

    The single rescale rule: the scale-bar calibration record keeps its
    labelled length, and notes are never rewritten (Q does not change when
    length and width scale together, and notes also hold multiline paths).
    """
    cursor.execute(
        """
        UPDATE spore_measurements
        SET length_um = length_um * ?,
            width_um = CASE WHEN width_um IS NOT NULL THEN width_um * ? ELSE NULL END
        WHERE image_id = ?
          AND length_um IS NOT NULL
          AND COALESCE(LOWER(measurement_type), '') != 'calibration'
        """,
        (ratio, ratio, image_id),
    )
    return cursor.rowcount or 0


def _touch_observation(
    cursor, observation_id: int | None, *, mark_dirty: bool = True, unit: str | None = None,
) -> None:
    """Record a user edit on an observation (B2): of its children, or of the
    observation column ``unit`` the caller just wrote."""
    try:
        obs_id = int(observation_id or 0)
    except (TypeError, ValueError):
        return
    if obs_id <= 0:
        return
    has_updated_at = _observations_has_updated_at(cursor)
    if mark_dirty:
        if has_updated_at:
            cursor.execute(
                """
                UPDATE observations
                SET updated_at = ?
                WHERE id = ?
                """,
                (_sqlite_now_text(), obs_id),
            )
        if unit:
            record_local_unit_edit(cursor, obs_id, [unit])
        else:
            record_local_child_edit(cursor, obs_id)
    else:
        if has_updated_at:
            cursor.execute(
                "UPDATE observations SET updated_at = ? WHERE id = ?",
                (_sqlite_now_text(), obs_id),
            )


def _upsert_image_tombstone(
    cursor,
    *,
    deleted_cloud_id: str,
    deleted_at: str | None = None,
    delete_synced_at: str | None = None,
    deleted_storage_path: str | None = None,
    deleted_observation_cloud_id: str | None = None,
    local_observation_id: int | None = None,
    local_image_id: int | None = None,
    image_type: str | None = None,
    filepath: str | None = None,
    original_filepath: str | None = None,
    intent: str,
) -> None:
    """Record a photo removal and whose intent it is (redesign §10.5 (b)).

    ``intent='local'``: the user removed the photo (or its cloud copy, or
    moved it away) here: pending (to be sent), even over an earlier record
    of the same cloud row that was synced or observed, with this removal's
    time. ``intent='observed'``: a removal read in the cloud: recorded as
    done (``delete_synced_at``), never sent; it does not change the intent
    of an earlier local record (only one whose intent is unknown)."""
    cloud_id = str(deleted_cloud_id or "").strip()
    if not cloud_id:
        return
    if intent not in ("local", "observed"):
        raise ValueError(f"unknown removal intent {intent!r}")
    fresh_intent = intent == "local"
    def _clean_text(value) -> str | None:
        text = str(value or "").strip()
        return text or None

    deleted_at_text = _normalize_timestamp_text(deleted_at) or _sqlite_now_text()
    cursor.execute(
        """
        INSERT INTO image_tombstones (
            deleted_cloud_id,
            deleted_at,
            delete_synced_at,
            deleted_storage_path,
            deleted_observation_cloud_id,
            local_observation_id,
            local_image_id,
            image_type,
            filepath,
            original_filepath,
            intent
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(deleted_cloud_id) DO UPDATE SET
        """ + (
            "intent = 'local'," if fresh_intent
            else "intent = CASE WHEN intent = 'unknown' THEN excluded.intent ELSE intent END,"
        ) + (
            # A fresh removal over an earlier record: pending again (over a
            # synced or observed record, with this removal's time) and where
            # the photo is now.
            """
            deleted_at = CASE
                WHEN delete_synced_at IS NOT NULL OR deleted_at IS NULL OR excluded.deleted_at < deleted_at
                THEN excluded.deleted_at
                ELSE deleted_at
            END,
            delete_synced_at = NULL,
            deleted_observation_cloud_id = COALESCE(excluded.deleted_observation_cloud_id, deleted_observation_cloud_id),
            local_observation_id = COALESCE(excluded.local_observation_id, local_observation_id),
            local_image_id = COALESCE(excluded.local_image_id, local_image_id),
            """ if fresh_intent else """
            deleted_at = CASE
                WHEN deleted_at IS NULL OR excluded.deleted_at < deleted_at
                THEN excluded.deleted_at
                ELSE deleted_at
            END,
            delete_synced_at = COALESCE(delete_synced_at, excluded.delete_synced_at),
            deleted_observation_cloud_id = COALESCE(deleted_observation_cloud_id, excluded.deleted_observation_cloud_id),
            local_observation_id = COALESCE(local_observation_id, excluded.local_observation_id),
            local_image_id = COALESCE(local_image_id, excluded.local_image_id),
            """
        ) + """
            deleted_storage_path = COALESCE(deleted_storage_path, excluded.deleted_storage_path),
            image_type = COALESCE(image_type, excluded.image_type),
            filepath = COALESCE(filepath, excluded.filepath),
            original_filepath = COALESCE(original_filepath, excluded.original_filepath)
        """,
        (
            cloud_id,
            deleted_at_text,
            _clean_text(delete_synced_at),
            _clean_text(deleted_storage_path),
            _clean_text(deleted_observation_cloud_id),
            local_observation_id,
            local_image_id,
            _clean_text(image_type),
            _clean_text(filepath),
            _clean_text(original_filepath),
            intent,
        ),
    )


def get_image_tombstones_by_deleted_cloud_id(
    deleted_cloud_ids: list[str] | tuple[str, ...] | set[str] | None = None,
) -> dict[str, dict]:
    """Return local image tombstones keyed by deleted cloud image id.

    When `deleted_cloud_ids` is provided, the lookup is limited to those ids.
    Missing tombstone tables are treated as empty so callers can use this during
    older test setups and partially migrated databases.
    """
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        normalized_ids: list[str] = []
        seen: set[str] = set()
        if isinstance(deleted_cloud_ids, (str, bytes)):
            deleted_iterable = [deleted_cloud_ids]
        else:
            deleted_iterable = deleted_cloud_ids or []
        for value in deleted_iterable:
            cloud_id = str(value or "").strip()
            if not cloud_id or cloud_id in seen:
                continue
            seen.add(cloud_id)
            normalized_ids.append(cloud_id)

        try:
            if normalized_ids:
                placeholders = ", ".join("?" for _ in normalized_ids)
                cursor.execute(
                    f"""
                    SELECT *
                    FROM image_tombstones
                    WHERE deleted_cloud_id IN ({placeholders})
                    """,
                    normalized_ids,
                )
            else:
                cursor.execute("SELECT * FROM image_tombstones")
        except sqlite3.OperationalError:
            return {}

        rows = cursor.fetchall()
        return {
            str(row["deleted_cloud_id"] or "").strip(): dict(row)
            for row in rows
            if str(row["deleted_cloud_id"] or "").strip()
        }
    finally:
        conn.close()


def get_image_tombstones_by_local_image_id(
    local_image_ids: list[int] | tuple[int, ...] | set[int] | None = None,
) -> dict[int, dict]:
    """Return local image tombstones keyed by deleted local image id."""
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        normalized_ids: list[int] = []
        seen: set[int] = set()
        if isinstance(local_image_ids, (str, bytes)):
            local_iterable = [local_image_ids]
        else:
            local_iterable = local_image_ids or []
        for value in local_iterable:
            try:
                image_id = int(value)
            except (TypeError, ValueError):
                continue
            if image_id <= 0 or image_id in seen:
                continue
            seen.add(image_id)
            normalized_ids.append(image_id)

        try:
            if normalized_ids:
                placeholders = ", ".join("?" for _ in normalized_ids)
                cursor.execute(
                    f"""
                    SELECT *
                    FROM image_tombstones
                    WHERE local_image_id IN ({placeholders})
                    """,
                    normalized_ids,
                )
            else:
                cursor.execute("SELECT * FROM image_tombstones")
        except sqlite3.OperationalError:
            return {}

        rows = cursor.fetchall()
        return {
            int(row["local_image_id"]): dict(row)
            for row in rows
            if row["local_image_id"] is not None
        }
    finally:
        conn.close()


def _filter_tombstoned_image_rows(rows: list[sqlite3.Row]) -> list[sqlite3.Row]:
    image_ids: list[int] = []
    for row in rows or []:
        try:
            image_id = int(row["id"])
        except Exception:
            continue
        if image_id > 0:
            image_ids.append(image_id)
    tombstoned_ids = set(get_image_tombstones_by_local_image_id(image_ids))
    if not tombstoned_ids:
        return rows
    return [row for row in rows if int(row["id"]) not in tombstoned_ids]


def list_pending_image_tombstones() -> list[dict]:
    """Return local image tombstones that still need to be synced to cloud."""
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        try:
            cursor.execute(
                """
                SELECT *
                FROM image_tombstones
                WHERE delete_synced_at IS NULL
                ORDER BY deleted_at ASC, id ASC
                """
            )
        except sqlite3.OperationalError:
            return []
        return [dict(row) for row in cursor.fetchall()]
    finally:
        conn.close()


def mark_image_tombstone_synced(
    deleted_cloud_id: str,
    delete_synced_at: str | None = None,
) -> bool:
    """Mark one image tombstone as synced to the cloud."""
    cloud_id = str(deleted_cloud_id or "").strip()
    if not cloud_id:
        return False
    synced_at = str(delete_synced_at or "").strip() or _sqlite_now_text()

    conn = get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            UPDATE image_tombstones
            SET delete_synced_at = COALESCE(delete_synced_at, ?)
            WHERE deleted_cloud_id = ?
            """,
            (synced_at, cloud_id),
        )
        conn.commit()
        return bool(cursor.rowcount and cursor.rowcount > 0)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def reconcile_legacy_publish_exclusion_tombstones() -> dict[str, int]:
    """Remove tombstones created by the former publish-exclusion behavior.

    Older desktop releases treated the external-publish checkbox as a cloud
    deletion request. Those tombstones are identifiable because the queue
    helper retained the active image row, omitted ``local_image_id``, and
    stored the local source path as ``deleted_storage_path``. Real local
    deletions retain ``local_image_id``; remote tombstones use a cloud storage
    path. This deliberately narrow match avoids reinterpreting either.

    If the obsolete tombstone was already synced, unlink the active local
    image so normal cloud sync restores it as a new upload. Pending obsolete
    tombstones can simply be removed before they reach the server.
    """
    conn = get_connection()
    recovered_pending = 0
    recovered_synced = 0
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        table_names = {
            str(row[0])
            for row in cursor.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        if not {"image_tombstones", "images"}.issubset(table_names):
            return {"pending": 0, "synced": 0}

        rows = cursor.execute(
            """
            SELECT
                t.id AS tombstone_id,
                t.delete_synced_at,
                i.id AS image_id,
                i.observation_id
            FROM image_tombstones AS t
            JOIN images AS i
              ON i.cloud_id = t.deleted_cloud_id
            WHERE t.local_image_id IS NULL
              AND (
                    (t.deleted_storage_path IS NOT NULL AND t.deleted_storage_path = i.filepath)
                 OR (t.deleted_storage_path IS NOT NULL AND t.deleted_storage_path = i.original_filepath)
              )
            """ + (
                # The review rule: reviewed children are not unlinked here.
                " AND NOT EXISTS (SELECT 1 FROM observation_sync_reviews r WHERE r.observation_id = "
                "i.observation_id AND " + CHILD_REVIEW_SQL + ")"
                if "observation_sync_reviews" in table_names else ""
            )
        ).fetchall()

        image_columns = _table_columns(cursor, "images")
        for row in rows:
            was_synced = bool(str(row["delete_synced_at"] or "").strip())
            cursor.execute(
                "DELETE FROM image_tombstones WHERE id = ?",
                (int(row["tombstone_id"]),),
            )
            if was_synced:
                updates = ["cloud_id = NULL"]
                if "synced_at" in image_columns:
                    updates.append("synced_at = NULL")
                cursor.execute(
                    f"UPDATE images SET {', '.join(updates)} WHERE id = ?",
                    (int(row["image_id"]),),
                )
                mark_child_pending(cursor, row["observation_id"])
                recovered_synced += 1
            else:
                recovered_pending += 1
        conn.commit()
    except sqlite3.OperationalError:
        conn.rollback()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {"pending": recovered_pending, "synced": recovered_synced}


def _normalize_taxon_key(genus: str | None, species: str | None) -> tuple[str, str] | None:
    if not genus or not species:
        return None
    genus = genus.strip()
    species = species.strip()
    if not genus or not species:
        return None
    genus = genus[0].upper() + genus[1:]
    species = species.lower()
    return genus, species


def _normalize_reference_metadata(value) -> dict:
    if isinstance(value, dict):
        return dict(value)
    text = str(value or "").strip()
    if not text:
        return {}
    try:
        data = json.loads(text)
    except Exception:
        return {}
    return dict(data) if isinstance(data, dict) else {}


def _normalize_json_object(value) -> dict:
    if isinstance(value, dict):
        return dict(value)
    text = str(value or "").strip()
    if not text:
        return {}
    try:
        data = json.loads(text)
    except Exception:
        return {}
    return dict(data) if isinstance(data, dict) else {}


def _serialize_json_object(value) -> str | None:
    data = _normalize_json_object(value)
    return json.dumps(data, ensure_ascii=False, sort_keys=True) if data else None


def _normalize_timestamp_text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    to_python = getattr(value, "toPython", None)
    if callable(to_python):
        try:
            converted = to_python()
        except Exception:
            converted = None
        if isinstance(converted, datetime):
            return converted.strftime("%Y-%m-%d %H:%M:%S")
    text = str(value or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def _normalize_lab_metadata(value) -> dict:
    return _normalize_json_object(value)


def _hydrate_image_row(row) -> dict | None:
    if not row:
        return None
    data = dict(row)
    if "lab_metadata" in data:
        data["lab_metadata"] = _normalize_lab_metadata(data.get("lab_metadata"))
    return data


def _hydrate_session_log_row(row) -> dict | None:
    if not row:
        return None
    data = dict(row)
    if "metadata_json" in data:
        data["metadata_json"] = _normalize_json_object(data.get("metadata_json"))
    return data


def _lookup_adb_taxon_id_from_db(genus: str, species: str) -> int | None:
    """Return the Artsdatabanken/NorTaxa taxon id for genus+epithet, or None.

    Only destination ids are returned (``norwegian_taxon_id``, an
    ``artsdatabanken`` accepted external id, or a legacy ``AdbTaxonId``
    column); the internal Sporely ``taxon_id`` is never a fallback. When a
    source matches more than one distinct id the lookup stops and returns
    None, so the caller's unresolved path (picker search) decides.
    """
    class _Ambiguous(Exception):
        pass

    def _single_positive_int(rows) -> int | None:
        values: set[int] = set()
        for row in rows:
            if not row or row[0] is None:
                continue
            try:
                value = int(row[0])
            except (TypeError, ValueError):
                continue
            if value > 0:
                values.add(value)
        if len(values) > 1:
            raise _Ambiguous()
        return next(iter(values)) if values else None

    try:
        from utils.vernacular_utils import resolve_vernacular_db_path
    except Exception:
        return None
    db_path = resolve_vernacular_db_path()
    if not db_path or not db_path.exists():
        return None
    try:
        conn = sqlite3.connect(db_path)
    except Exception:
        return None
    try:
        cur = conn.execute("PRAGMA table_info(taxon_min)")
        columns = {(row[1] or "").lower() for row in cur.fetchall()}
        cur = conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = {str(row[0] or "") for row in cur.fetchall()}

        if {"canonical_scientific_name", "taxon_rank"} <= columns:
            # Taxonomy-v2 release: match the species concept by its canonical
            # binomial (the genus column can lag a recombination) and read the
            # NorTaxa ids of exactly that concept. A subgenus or variety that
            # shares genus/epithet text never answers a binomial. A species
            # whose canonical name is the binomial plus a trailing qualifier
            # (NorTaxa's "nom. dub.") is the same species name and matches too.
            # Canonical names are "Genus epithet"; normalise the genus case so
            # the indexed exact match is case-insensitive in effect.
            concept_ids = _species_concept_ids(conn, genus, species, tables)
            if not concept_ids:
                return None
            # NorTaxa's own concept ids first (as before), then legacy
            # Artsdatabanken ids; several distinct ids at a tier refuse.
            for tier in ("nortaxa", "artsdatabanken"):
                resolved = _single_positive_int(
                    [(v,) for v in _adb_ids_for_concepts(conn, concept_ids, columns, tables, tier=tier,
                                                  name=f"{genus} {species}")])
                if resolved:
                    return resolved
            return None

        if "norwegian_taxon_id" in columns:
            rows = conn.execute(
                """
                SELECT norwegian_taxon_id
                FROM taxon_min
                WHERE genus = ? COLLATE NOCASE
                  AND specific_epithet = ? COLLATE NOCASE
                  AND norwegian_taxon_id IS NOT NULL
                """,
                (genus, species),
            ).fetchall()
            resolved = _single_positive_int(rows)
            if resolved:
                return resolved

        if "taxon_external_id_min" in tables:
            rows = conn.execute(
                """
                SELECT e.external_id
                FROM taxon_min t
                JOIN taxon_external_id_min e
                  ON e.taxon_id = t.taxon_id
                 AND e.source_system = 'artsdatabanken'
                 AND e.id_role = 'accepted'
                WHERE t.genus = ? COLLATE NOCASE
                  AND t.specific_epithet = ? COLLATE NOCASE
                """,
                (genus, species),
            ).fetchall()
            resolved = _single_positive_int(rows)
            if resolved:
                return resolved

        if "adbtaxonid" in columns:
            rows = conn.execute(
                """
                SELECT AdbTaxonId
                FROM taxon_min
                WHERE genus = ? COLLATE NOCASE
                  AND specific_epithet = ? COLLATE NOCASE
                  AND AdbTaxonId IS NOT NULL
                """,
                (genus, species),
            ).fetchall()
            return _single_positive_int(rows)
        return None
    except _Ambiguous:
        return None
    finally:
        conn.close()


def _species_concept_ids(conn, genus: str, species: str, tables: set[str]) -> list[int]:
    """The taxonomy-v2 species concepts a genus+epithet names."""
    binomial = f"{genus[:1].upper()}{genus[1:].lower()} {species}"
    concept_ids = [int(r[0]) for r in conn.execute(
        "SELECT taxon_id FROM taxon_min WHERE canonical_scientific_name IN "
        f"({','.join('?' * (1 + len(_SPECIES_NAME_QUALIFIERS)))}) "
        "AND lower(taxon_rank) = 'species'",
        (binomial, *(f"{binomial} {q}" for q in _SPECIES_NAME_QUALIFIERS)),
    )]
    if not concept_ids and "scientific_name_min" in tables:
        # Names whose canonical form differs from the genus/epithet
        # columns (e.g. authorship kept in the epithet column) still
        # match by those columns, at species rank only.
        # The concept's own names must include the queried binomial,
        # so an unrelated concept sharing column text never answers.
        concept_ids = [int(r[0]) for r in conn.execute(
            "SELECT t.taxon_id FROM taxon_min t WHERE t.genus = ? COLLATE NOCASE "
            "AND t.specific_epithet = ? COLLATE NOCASE AND lower(t.taxon_rank) = 'species' "
            "AND EXISTS (SELECT 1 FROM scientific_name_min n WHERE n.taxon_id = t.taxon_id "
            "AND n.scientific_name = ? COLLATE NOCASE)",
            (genus, species, f"{genus} {species}"))]
    return concept_ids


def _adb_taxon_id_from_name_association(
    adb_taxon_id, sporely_taxon_id, genus: str | None, species: str | None,
) -> bool:
    """Whether a resolved Artsdatabanken id reaches the observation only
    through rows a release name association copied onto its concept.

    The concept is the observation's Sporely concept when ``sporely_taxon_id``
    is given (a retired id follows ``taxon_supersession_min``), otherwise the
    species concepts genus+epithet names. Such an id is not one the concept
    carries itself, so it is used only once Artsobservasjoner confirms it. A
    release without association notes, or any read failure, answers False.
    """
    key = _normalize_taxon_key(genus, species)
    try:
        adb_id = int(adb_taxon_id)
        from utils.vernacular_utils import resolve_vernacular_db_path
        db_path = resolve_vernacular_db_path()
        if not key or not db_path or not db_path.exists():
            return False
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    except Exception:
        return False
    try:
        columns = {(r[1] or "").lower() for r in conn.execute("PRAGMA table_info(taxon_min)")}
        tables = {str(r[0] or "") for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "taxon_association_min" not in tables or "canonical_scientific_name" not in columns:
            return False
        if sporely_taxon_id is not None:
            concept = int(sporely_taxon_id)
            if conn.execute("SELECT 1 FROM taxon_min WHERE taxon_id = ?", (concept,)).fetchone() is None \
                    and "taxon_supersession_min" in tables:
                mapped = conn.execute("SELECT current_taxon_id FROM taxon_supersession_min "
                                      "WHERE retired_taxon_id = ?", (concept,)).fetchone()
                concept = int(mapped[0]) if mapped else concept
            concept_ids = [concept]
        else:
            concept_ids = _species_concept_ids(conn, *key, tables)
        if not concept_ids:
            return False
        carried = _adb_ids_for_concepts(conn, concept_ids, columns, tables, name=f"{key[0]} {key[1]}")
        own = _adb_ids_for_concepts(conn, concept_ids, columns, tables, own_rows_only=True)
        return adb_id in carried and adb_id not in own
    except (sqlite3.Error, TypeError, ValueError):
        return False
    finally:
        conn.close()


def _table_has_column(conn, table: str, column: str) -> bool:
    return any(row[1] == column for row in conn.execute(f"PRAGMA table_info({table})"))


def _adb_ids_for_concepts(conn, concept_ids, columns: set[str], tables: set[str],
                          tier: str | None = None, name: str | None = None,
                          own_rows_only: bool = False) -> set[int]:
    """Accepted NorTaxa (Artsdatabanken) ids carried by the given concepts.

    ``tier="nortaxa"`` reads only NorTaxa's own concept ids
    (``norwegian_taxon_id`` and reviewed NorTaxa bridges);
    ``tier="artsdatabanken"`` only the accepted Artsdatabanken external ids;
    ``None`` reads both. An id a release name association copied onto a
    concept counts only when NorTaxa's name for it is ``name``: under another
    name it is NorTaxa's id for that name, not one confirmed for this one.
    ``own_rows_only`` leaves out every association row: the ids the concepts
    carry without any association.
    """
    ids: set[int] = set()
    placeholders = ",".join("?" for _ in concept_ids)
    association = (
        " AND (COALESCE(note, '') NOT LIKE 'name_association:%' OR external_name = ? COLLATE NOCASE)")

    def scoped(table: str):
        if own_rows_only and _table_has_column(conn, table, "note"):
            return " AND COALESCE(note, '') NOT LIKE 'name_association:%'", list(concept_ids)
        if _table_has_column(conn, table, "note") and _table_has_column(conn, table, "external_name"):
            return association, [*concept_ids, str(name or "")]
        return "", list(concept_ids)

    queries = []
    if "norwegian_taxon_id" in columns and tier in (None, "nortaxa"):
        queries.append((f"SELECT norwegian_taxon_id FROM taxon_min WHERE taxon_id IN ({placeholders})",
                        list(concept_ids)))
    if "taxon_external_id_min" in tables and tier in (None, "artsdatabanken"):
        clause, query_params = scoped("taxon_external_id_min")
        queries.append((
            "SELECT external_id FROM taxon_external_id_min WHERE source_system = 'artsdatabanken' "
            f"AND id_role = 'accepted' AND taxon_id IN ({placeholders})" + clause, query_params))
    if "taxon_external_id_text_min" in tables and tier in (None, "nortaxa"):
        clause, query_params = scoped("taxon_external_id_text_min")
        queries.append((
            "SELECT external_id FROM taxon_external_id_text_min WHERE source_system = 'nortaxa' "
            "AND namespace = 'nortaxa_taxon_id' AND id_role = 'accepted' "
            f"AND taxon_id IN ({placeholders})" + clause, query_params))
    for query, query_params in queries:
        for (value,) in conn.execute(query, query_params):
            try:
                number = int(value)
            except (TypeError, ValueError):
                continue
            if number > 0:
                ids.add(number)
    return ids


#: Trailing qualifiers a species' canonical name may carry and still be that
#: binomial (NorTaxa publishes doubtful names as "<binomial> nom. dub.").
_SPECIES_NAME_QUALIFIERS = ("nom. dub.",)

#: Ranks an Artsobservasjoner taxon id may be taken from for an observation.
_ADB_CONCEPT_RANKS = {"species", "subspecies", "variety", "form"}


def _lookup_adb_taxon_id_for_concept(
    sporely_taxon_id, genus: str | None, species: str | None,
) -> tuple[str, int | None]:
    """Artsdatabanken id for an observation's Sporely concept.

    Returns ``(status, id)``: ``("found", id)`` for exactly one accepted
    NorTaxa id on the concept; ``("unresolved", None)`` when the concept is
    known but has no, or more than one, accepted NorTaxa id, or a rank an
    observation cannot be published at; ``("unknown", None)`` when there is no
    usable concept (no id, not in the installed release, or the concept's
    names do not include the observation's genus/epithet), so the caller keeps
    its name-based path. A retired id follows ``taxon_supersession_min``.
    """
    try:
        concept = int(sporely_taxon_id)
    except (TypeError, ValueError):
        return "unknown", None
    key = _normalize_taxon_key(genus, species)
    if concept <= 0 or not key:
        return "unknown", None
    try:
        from utils.vernacular_utils import resolve_vernacular_db_path
        db_path = resolve_vernacular_db_path()
        if not db_path or not db_path.exists():
            return "unknown", None
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    except Exception:
        return "unknown", None
    try:
        columns = {(r[1] or "").lower() for r in conn.execute("PRAGMA table_info(taxon_min)")}
        tables = {str(r[0] or "") for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {"canonical_scientific_name", "taxon_rank"} <= columns:
            return "unknown", None
        row = conn.execute("SELECT taxon_rank FROM taxon_min WHERE taxon_id = ?", (concept,)).fetchone()
        if row is None and "taxon_supersession_min" in tables:
            mapped = conn.execute(
                "SELECT current_taxon_id FROM taxon_supersession_min WHERE retired_taxon_id = ?",
                (concept,)).fetchone()
            if mapped:
                concept = int(mapped[0])
                row = conn.execute("SELECT taxon_rank FROM taxon_min WHERE taxon_id = ?", (concept,)).fetchone()
        if row is None:
            return "unknown", None
        binomial = f"{key[0]} {key[1]}".casefold()
        names = {str(r[0] or "").casefold() for r in conn.execute(
            "SELECT canonical_scientific_name FROM taxon_min WHERE taxon_id = ?", (concept,))}
        if "scientific_name_min" in tables:
            names |= {str(r[0] or "").casefold() for r in conn.execute(
                "SELECT scientific_name FROM scientific_name_min WHERE taxon_id = ?", (concept,))}
        if str(row[0] or "").lower() not in _ADB_CONCEPT_RANKS:
            return "unresolved", None
        if not any(name == binomial or name.startswith(binomial + " ") for name in names):
            return "unknown", None
        ids = _adb_ids_for_concepts(conn, [concept], columns, tables, name=f"{key[0]} {key[1]}")
        if len(ids) != 1:
            return "unresolved", None
        return "found", next(iter(ids))
    except sqlite3.Error:
        return "unknown", None
    finally:
        conn.close()


def _lookup_external_taxon_id_from_db(genus: str, species: str, source_system: str) -> int | None:
    try:
        from utils.vernacular_utils import resolve_vernacular_db_path
    except Exception:
        return None
    db_path = resolve_vernacular_db_path()
    if not db_path or not db_path.exists():
        return None
    scientific_name = f"{genus} {species}".strip()
    try:
        conn = sqlite3.connect(db_path)
    except Exception:
        return None
    try:
        cur = conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = {str(row[0] or "") for row in cur.fetchall()}
        cur = conn.execute("PRAGMA table_info(taxon_min)")
        columns = {(row[1] or "").lower() for row in cur.fetchall()}

        if source_system == "artportalen":
            if "taxon_external_id_min" in tables:
                e_note = "e.note" if _table_has_column(conn, "taxon_external_id_min", "note") else "NULL"
                e_name = ("e.external_name" if _table_has_column(conn, "taxon_external_id_min", "external_name")
                          else "NULL")
                s_note = ("s.note" if "scientific_name_min" in tables
                          and _table_has_column(conn, "scientific_name_min", "note") else "NULL")
                # Reached only through what a release name association added
                # (an id copied from a member, or a member's name listed on its
                # primary): such an id answers only when nothing else does, and
                # only when Artportalen's name for it is the queried name.
                via_association = (
                    f"(COALESCE({e_note}, '') LIKE 'name_association:%' "
                    f"OR (COALESCE({s_note}, '') LIKE 'name_association:%' "
                    "AND s.scientific_name = ? COLLATE NOCASE "
                    "AND NOT (t.genus = ? COLLATE NOCASE AND t.specific_epithet = ? COLLATE NOCASE) "
                    "AND NOT t.canonical_scientific_name = ? COLLATE NOCASE))"
                )
                via_params = (scientific_name, genus, species, scientific_name)
                row = conn.execute(
                    f"""
                    SELECT e.external_id
                    FROM taxon_min t
                    JOIN taxon_external_id_min e
                      ON e.taxon_id = t.taxon_id
                     AND e.source_system = ?
                    LEFT JOIN scientific_name_min s
                      ON s.taxon_id = t.taxon_id
                    WHERE (
                            (t.genus = ? COLLATE NOCASE AND t.specific_epithet = ? COLLATE NOCASE)
                         OR t.canonical_scientific_name = ? COLLATE NOCASE
                         OR s.scientific_name = ? COLLATE NOCASE
                    )
                      AND (NOT {via_association} OR {e_name} = ? COLLATE NOCASE)
                    ORDER BY CASE WHEN {via_association} THEN 1 ELSE 0 END,
                        e.is_preferred DESC, s.is_preferred_name DESC, e.external_id
                    LIMIT 1
                    """,
                    (source_system, genus, species, scientific_name, scientific_name,
                     *via_params, scientific_name, *via_params),
                ).fetchone()
                if row and row[0] is not None:
                    try:
                        return int(row[0])
                    except (TypeError, ValueError):
                        return None
            if "swedish_taxon_id" in columns:
                row = conn.execute(
                    """
                    SELECT swedish_taxon_id
                    FROM taxon_min
                    WHERE genus = ? COLLATE NOCASE
                      AND specific_epithet = ? COLLATE NOCASE
                      AND swedish_taxon_id IS NOT NULL
                    LIMIT 1
                    """,
                    (genus, species),
                ).fetchone()
                if row and row[0] is not None:
                    try:
                        return int(row[0])
                    except (TypeError, ValueError):
                        return None

        if source_system == "inaturalist" and "inaturalist_taxon_id" in columns:
            # A release name association copies a member's iNaturalist id onto
            # its primary. Under another name that id is iNaturalist's taxon
            # for the member's name, not one iNaturalist confirmed for this
            # name: leave it out, and the upload sends the name instead.
            association_copy = (
                "AND NOT EXISTS (SELECT 1 FROM taxon_association_min a "
                "JOIN taxon_min m ON m.taxon_id = a.member_taxon_id "
                "WHERE a.primary_taxon_id = taxon_min.taxon_id "
                "AND m.inaturalist_taxon_id = taxon_min.inaturalist_taxon_id "
                "AND a.member_scientific_name <> a.primary_scientific_name)"
                if "taxon_association_min" in tables else ""
            )
            row = conn.execute(
                f"""
                SELECT inaturalist_taxon_id
                FROM taxon_min
                WHERE genus = ? COLLATE NOCASE
                  AND specific_epithet = ? COLLATE NOCASE
                  AND inaturalist_taxon_id IS NOT NULL
                  {association_copy}
                LIMIT 1
                """,
                (genus, species),
            ).fetchone()
            if row and row[0] is not None:
                try:
                    return int(row[0])
                except (TypeError, ValueError):
                    return None

        return None
    finally:
        conn.close()


def _resolve_adb_taxon_id(genus: str | None, species: str | None) -> int | None:
    key = _normalize_taxon_key(genus, species)
    if not key:
        return None
    return _lookup_adb_taxon_id_from_db(*key)


def _resolve_external_taxon_id(genus: str | None, species: str | None, source_system: str) -> int | None:
    key = _normalize_taxon_key(genus, species)
    if not key:
        return None
    return _lookup_external_taxon_id_from_db(*key, source_system=source_system)


def _lookup_external_taxon_text_id_from_db(
    genus: str, species: str, source_system: str,
) -> str | None:
    """Stage 3B.2 companion of :func:`_lookup_external_taxon_id_from_db` for
    non-integer external identifiers (e.g. COL usage IDs like ``9Z2GC``).

    Never coerces the value to ``int``. Callers that need text external
    identifiers must consume the string directly.
    """
    try:
        from utils.vernacular_utils import resolve_vernacular_db_path
    except Exception:
        return None
    db_path = resolve_vernacular_db_path()
    if not db_path or not db_path.exists():
        return None
    scientific_name = f"{genus} {species}".strip()
    try:
        conn = sqlite3.connect(db_path)
    except Exception:
        return None
    try:
        cur = conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = {str(row[0] or "") for row in cur.fetchall()}
        if "taxon_external_id_text_min" not in tables:
            return None
        row = conn.execute(
            """
            SELECT e.external_id
            FROM taxon_min t
            JOIN taxon_external_id_text_min e
              ON e.taxon_id = t.taxon_id
             AND e.source_system = ?
            LEFT JOIN scientific_name_min s
              ON s.taxon_id = t.taxon_id
            WHERE (t.genus = ? COLLATE NOCASE
                   AND t.specific_epithet = ? COLLATE NOCASE)
               OR (t.canonical_scientific_name = ? COLLATE NOCASE)
               OR (s.scientific_name = ? COLLATE NOCASE)
            ORDER BY e.is_preferred DESC, s.is_preferred_name DESC, e.external_id
            LIMIT 1
            """,
            (source_system, genus, species, scientific_name, scientific_name),
        ).fetchone()
        if row and row[0] is not None:
            return str(row[0])
        return None
    finally:
        conn.close()


def _resolve_external_taxon_text_id(
    genus: str | None, species: str | None, source_system: str,
) -> str | None:
    key = _normalize_taxon_key(genus, species)
    if not key:
        return None
    return _lookup_external_taxon_text_id_from_db(*key, source_system=source_system)


def sanitize_folder_name(name: str) -> str:
    """Sanitize a string for use as a folder name."""
    if not name:
        return "unknown"
    # Remove or replace invalid characters
    name = re.sub(r'[<>:"/\\|?*]', '', name)
    name = name.strip('. ')
    return name if name else "unknown"


class ObservationDB:
    """Handle observation database operations"""

    @staticmethod
    def _normalize_sharing_scope(value: str | None, fallback: str = "public") -> str:
        normalized = str(value or fallback or "public").strip().lower()
        return normalized if normalized in {"private", "friends", "public"} else "public"

    @staticmethod
    def _normalize_location_precision(value: str | None, fallback: str = "exact") -> str:
        # 'region'/'hidden' are valid server levels (set on the web); keep
        # them rather than silently widening them to 'exact'.
        normalized = str(value or fallback or "exact").strip().lower()
        return normalized if normalized in {"exact", "fuzzed", "region", "hidden"} else "exact"

    @staticmethod
    def _build_observation_folder_path(
        genus: str | None,
        species: str | None,
        date: str | None,
    ) -> Path:
        genus_folder = sanitize_folder_name(genus) if genus else "unknown"
        species_name = sanitize_folder_name(species) if species else "sp"
        # The date can come from an imported bundle: keep it one folder name.
        date_part = (
            date.replace(':', '-').replace('/', '-').replace('\\', '-')
            if date else datetime.now().strftime('%Y-%m-%d %H-%M')
        )
        folder_name = f"{species_name} - {date_part}"
        return _images_dir() / genus_folder / folder_name

    @staticmethod
    def _ensure_unique_observation_folder_path(
        cursor,
        desired_path: Path,
        exclude_observation_id: int | None = None,
    ) -> Path:
        desired_path = Path(desired_path)
        parent = desired_path.parent
        stem = desired_path.name
        suffix = 2
        candidate = desired_path
        while True:
            query = 'SELECT id FROM observations WHERE folder_path = ?'
            params: list[object] = [str(candidate)]
            if exclude_observation_id is not None:
                query += ' AND id != ?'
                params.append(int(exclude_observation_id))
            row = cursor.execute(query, tuple(params)).fetchone()
            if not row and not candidate.exists():
                return candidate
            candidate = parent / f"{stem} ({suffix})"
            suffix += 1

    @staticmethod
    def resolve_adb_taxon_id(genus: str | None, species: str | None) -> int | None:
        return _resolve_adb_taxon_id(genus, species)

    @staticmethod
    def adb_taxon_id_from_name_association(
        adb_taxon_id, sporely_taxon_id, genus: str | None, species: str | None,
    ) -> bool:
        return _adb_taxon_id_from_name_association(adb_taxon_id, sporely_taxon_id, genus, species)

    @staticmethod
    def resolve_adb_taxon_id_for_concept(
        sporely_taxon_id, genus: str | None, species: str | None,
    ) -> tuple[str, int | None]:
        return _lookup_adb_taxon_id_for_concept(sporely_taxon_id, genus, species)

    @staticmethod
    def resolve_external_taxon_id(genus: str | None, species: str | None, source_system: str) -> int | None:
        return _resolve_external_taxon_id(genus, species, source_system)

    @staticmethod
    def resolve_external_taxon_text_id(
        genus: str | None, species: str | None, source_system: str,
    ) -> str | None:
        """Stage 3B.2 companion resolver for text-form external identifiers
        such as COL usage IDs. Returns ``None`` when no text row matches."""
        return _resolve_external_taxon_text_id(genus, species, source_system)

    @staticmethod
    def _infer_image_folder(cursor, observation_id: int) -> Optional[str]:
        """Infer the observation folder from stored image paths."""
        cursor.execute('SELECT filepath FROM images WHERE observation_id = ?', (observation_id,))
        rows = cursor.fetchall()
        if not rows:
            return None
        parents = set()
        for row in rows:
            path = row[0]
            if not path:
                continue
            parents.add(str(Path(path).resolve().parent))
        if len(parents) == 1:
            return parents.pop()
        return None

    @staticmethod
    def _move_observation_folder(cursor, observation_id: int, old_folder: str, new_folder: str):
        """Move an observation folder and update image paths."""
        old_path = Path(old_folder)
        new_path = Path(new_folder)
        new_path.parent.mkdir(parents=True, exist_ok=True)

        if not new_path.exists():
            shutil.move(str(old_path), str(new_path))
            ObservationDB._update_image_paths(cursor, observation_id, str(old_path), str(new_path))
            return

        # Merge files into existing folder, updating filepaths individually.
        for item in old_path.iterdir():
            dest = new_path / item.name
            if dest.exists():
                counter = 1
                while dest.exists():
                    dest = new_path / f"{item.stem}_{counter}{item.suffix}"
                    counter += 1
            shutil.move(str(item), str(dest))
            if item.is_file():
                cursor.execute(
                    'UPDATE images SET filepath = ? WHERE filepath = ?',
                    (str(dest), str(item))
                )

        try:
            old_path.rmdir()
        except OSError:
            pass

    @staticmethod
    def create_observation(date: str, genus: str = None, species: str = None,
                          common_name: str = None, location: str = None, habitat: str = None,
                          species_guess: str = None, notes: str = None,
                          open_comment: str = None, private_comment: str = None, interesting_comment: bool = False,
                          is_draft: bool | None = None,
                          sharing_scope: str | None = None, location_public: bool | None = None,
                          location_precision: str | None = None,
                          spore_data_visibility: str | None = None,
                          uncertain: bool = False, inaturalist_id: int = None,
                          artportalen_id: int | None = None,
                          gps_latitude: float = None, gps_longitude: float = None,
                          author: str = None, source_type: str = "personal",
                          citation: str = None, data_provider: str = None,
                          artsdata_id: int | None = None,
                          inaturalist_taxon_id: int | None = None,
                          red_list_category: str | None = None,
                          red_list_categories_json: str | None = None,
                          publish_target: str | None = None,
                          unspontaneous: bool = False,
                          determination_method: int | None = None,
                          habitat_nin2_path: str | None = None,
                          habitat_substrate_path: str | None = None,
                          habitat_host_genus: str | None = None,
                          habitat_host_species: str | None = None,
                          habitat_host_common_name: str | None = None,
                          habitat_nin2_note: str | None = None,
                          habitat_substrate_note: str | None = None,
                          habitat_grows_on_note: str | None = None,
                          ai_state_json: str | None = None,
                          ai_selected_service: str | None = None,
                          ai_selected_taxon_id: str | None = None,
                          ai_selected_scientific_name: str | None = None,
                          ai_selected_probability: float | None = None,
                          ai_selected_at: str | None = None,
                          country_code: str | None = None,
                          region_id: str | None = None,
                          location_source: str | None = None,
                          location_status: str | None = None,
                          scientific_name_snapshot: str | None = None,
                          taxon_rank_snapshot: str | None = None,
                          sporely_taxon_id: int | None = None,
                          taxon_identity_state: str | None = None,
                          taxon_identity_proof: str | None = None,
                          taxon_identity_source_system: str | None = None,
                          taxon_identity_namespace: str | None = None,
                          taxon_identity_external_id: str | None = None,
                          taxon_identity_raw_external_id: str | None = None,
                          taxon_identity_provenance: str | None = None,
                          sync_key: str | None | object = MINT_SYNC_KEY) -> int:
        """Create a new observation and return its ID.

        ``sync_key`` omitted mints a fresh key; pull passes the remote key
        explicitly (None included) so it never mints.
        """
        conn = get_connection()
        cursor = conn.cursor()
        # Stage 3B.3: whitelist the rank_snapshot at write time.
        taxon_rank_snapshot = _sanitize_taxon_rank_snapshot(taxon_rank_snapshot)
        scientific_name_snapshot = _sanitize_scientific_name_snapshot(scientific_name_snapshot)
        # Taxonomy-v2 closeout Stage 2: resolve the identity as ONE coherent
        # value, exactly as `update_observation` does. A bare positive integer
        # with no provenance is refused rather than stored: the stage's
        # objective is that an unqualified integer cannot become
        # `sporely_taxon_id`, and storing it unverified would still be
        # assigning it.
        _identity = coherent_identity_columns(
            sporely_taxon_id=sporely_taxon_id,
            taxon_identity_state=taxon_identity_state,
            taxon_identity_proof=taxon_identity_proof,
            taxon_identity_source_system=taxon_identity_source_system,
            taxon_identity_namespace=taxon_identity_namespace,
            taxon_identity_external_id=taxon_identity_external_id,
            taxon_identity_raw_external_id=taxon_identity_raw_external_id,
            taxon_identity_provenance=taxon_identity_provenance,
        ) or {}
        sporely_taxon_id = _identity.get('sporely_taxon_id')
        taxon_identity_state = _identity.get('taxon_identity_state')
        taxon_identity_proof = _identity.get('taxon_identity_proof')
        taxon_identity_source_system = _identity.get('taxon_identity_source_system')
        taxon_identity_namespace = _identity.get('taxon_identity_namespace')
        taxon_identity_external_id = _identity.get('taxon_identity_external_id')
        taxon_identity_raw_external_id = _identity.get('taxon_identity_raw_external_id')
        taxon_identity_provenance = _identity.get('taxon_identity_provenance')

        # Build species_guess from genus/species if not provided
        if not species_guess and (genus or species):
            parts = []
            if genus:
                parts.append(genus)
            if species:
                parts.append(species)
            species_guess = ' '.join(parts)

        # Create folder path: genus/species date-time
        folder_path = str(
            ObservationDB._ensure_unique_observation_folder_path(
                cursor,
                ObservationDB._build_observation_folder_path(genus, species, date),
            )
        )
        resolved_publish_target = normalize_publish_target(
            publish_target,
            fallback=(
                infer_publish_target_from_coords(gps_latitude, gps_longitude)
                or PUBLISH_TARGET_ARTSOBS_NO
            ),
        )
        resolved_is_draft = True if is_draft is None else bool(is_draft)
        resolved_sharing_scope = ObservationDB._normalize_sharing_scope(sharing_scope)
        resolved_location_public = (
            bool(location_public)
            if location_public is not None
            else resolved_sharing_scope != "private"
        )
        resolved_location_precision = ObservationDB._normalize_location_precision(location_precision)
        resolved_spore_visibility = str(spore_data_visibility or "public").strip().lower()
        if resolved_spore_visibility not in {"private", "friends", "public"}:
            resolved_spore_visibility = "public"
        resolved_country_code = normalize_country_code(country_code)
        resolved_region_id = str(region_id).strip() if isinstance(region_id, str) and region_id.strip() else None

        cursor.execute('''
            INSERT INTO observations (date, genus, species, common_name, location, habitat,
                                     artsdata_id, artportalen_id, publish_target, species_guess, notes, uncertain, unspontaneous,
                                     is_draft, sharing_scope, location_public, location_precision, spore_data_visibility,
                                     determination_method,
                                     folder_path, inaturalist_id, inaturalist_taxon_id,
                                     red_list_category, red_list_categories_json,
                                     gps_latitude, gps_longitude,
                                     author, source_type, citation, data_provider,
                                     habitat_nin2_path, habitat_substrate_path,
                                     habitat_host_genus, habitat_host_species, habitat_host_common_name,
                                     habitat_nin2_note, habitat_substrate_note, habitat_grows_on_note,
                                     open_comment, private_comment, interesting_comment, ai_state_json,
                                     ai_selected_service, ai_selected_taxon_id, ai_selected_scientific_name,
                                     ai_selected_probability, ai_selected_at,
                                     country_code, region_id,
                                     location_source, location_status,
                                     scientific_name_snapshot, taxon_rank_snapshot, sporely_taxon_id,
                                     taxon_identity_state, taxon_identity_proof,
                                     taxon_identity_source_system, taxon_identity_namespace,
                                     taxon_identity_external_id, taxon_identity_raw_external_id,
                                     taxon_identity_provenance, sync_key)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (date, genus, species, common_name, location, habitat, artsdata_id,
              artportalen_id, resolved_publish_target, species_guess, notes, 1 if uncertain else 0, 1 if unspontaneous else 0,
              1 if resolved_is_draft else 0, resolved_sharing_scope, 1 if resolved_location_public else 0,
              resolved_location_precision, resolved_spore_visibility,
              determination_method,
              folder_path,
              inaturalist_id, inaturalist_taxon_id, red_list_category, red_list_categories_json,
              gps_latitude, gps_longitude, author, source_type,
              citation, data_provider,
              habitat_nin2_path, habitat_substrate_path,
              habitat_host_genus, habitat_host_species, habitat_host_common_name,
              habitat_nin2_note, habitat_substrate_note, habitat_grows_on_note,
              open_comment, private_comment, 1 if interesting_comment else 0, ai_state_json,
              ai_selected_service, ai_selected_taxon_id, ai_selected_scientific_name,
              ai_selected_probability, ai_selected_at,
              resolved_country_code, resolved_region_id,
              provenance_text(location_source), provenance_text(location_status),
              scientific_name_snapshot, taxon_rank_snapshot, sporely_taxon_id,
              _sanitize_identity_text(taxon_identity_state),
              _sanitize_identity_text(taxon_identity_proof),
              _sanitize_identity_text(taxon_identity_source_system),
              _sanitize_identity_text(taxon_identity_namespace),
              _sanitize_identity_text(taxon_identity_external_id),
              _sanitize_identity_text(taxon_identity_raw_external_id),
              _sanitize_identity_text(taxon_identity_provenance),
              _resolve_sync_key(sync_key)))

        obs_id = cursor.lastrowid
        conn.commit()
        conn.close()
        return obs_id

    @staticmethod
    def _write_observation_columns(cursor, observation_id: int, genus: str | object = _UNSET, species: str | object = _UNSET,
                           common_name: str | object = _UNSET, location: str | object = _UNSET, habitat: str | object = _UNSET,
                           notes: str | object = _UNSET, uncertain: bool | object = _UNSET,
                           open_comment: str | object = _UNSET, private_comment: str | object = _UNSET, interesting_comment: bool | object = _UNSET,
                           is_draft: bool | object = _UNSET,
                           sharing_scope: str | object = _UNSET, location_public: bool | object = _UNSET,
                           location_precision: str | object = _UNSET,
                           spore_data_visibility: str | object = _UNSET,
                           species_guess: str | object = _UNSET, date: str | object = _UNSET,
                           gps_latitude: float | object = _UNSET, gps_longitude: float | object = _UNSET,
                           allow_nulls: bool = False,
                           artsdata_id: int | None | object = _UNSET,
                           artportalen_id: int | None | object = _UNSET,
                           inaturalist_taxon_id: int | None | object = _UNSET,
                           red_list_category: str | None | object = _UNSET,
                           red_list_categories_json: str | None | object = _UNSET,
                           publish_target: str | object = _UNSET,
                           unspontaneous: bool | object = _UNSET,
                           determination_method: int | None | object = _UNSET,
                           habitat_nin2_path: str | object = _UNSET,
                           habitat_substrate_path: str | object = _UNSET,
                           habitat_host_genus: str | object = _UNSET,
                           habitat_host_species: str | object = _UNSET,
                           habitat_host_common_name: str | object = _UNSET,
                           habitat_nin2_note: str | object = _UNSET,
                           habitat_substrate_note: str | object = _UNSET,
                           habitat_grows_on_note: str | object = _UNSET,
                           ai_state_json: str | object = _UNSET,
                           ai_selected_service: str | object = _UNSET,
                           ai_selected_taxon_id: str | object = _UNSET,
                           ai_selected_scientific_name: str | object = _UNSET,
                           ai_selected_probability: float | object = _UNSET,
                           ai_selected_at: str | object = _UNSET,
                           country_code: str | None | object = _UNSET,
                           region_id: str | None | object = _UNSET,
                           location_source: str | None | object = _UNSET,
                           location_status: str | None | object = _UNSET,
                           scientific_name_snapshot: str | None | object = _UNSET,
                           taxon_rank_snapshot: str | None | object = _UNSET,
                           sporely_taxon_id: int | None | object = _UNSET,
                           taxon_identity_state: str | None | object = _UNSET,
                           taxon_identity_proof: str | None | object = _UNSET,
                           taxon_identity_source_system: str | None | object = _UNSET,
                           taxon_identity_namespace: str | None | object = _UNSET,
                           taxon_identity_external_id: str | None | object = _UNSET,
                           taxon_identity_raw_external_id: str | None | object = _UNSET,
                           taxon_identity_provenance: str | None | object = _UNSET) -> Optional[str]:
        """Write observation columns in the caller's transaction, nothing else.

        The shared body of the user writer (``update_observation``) and the
        sync-owned apply (``apply_sync_owned_observation_values``). It records
        no edit: the caller decides whether the write is the user's.
        """
        # Get current observation
        cursor.execute('SELECT * FROM observations WHERE id = ?', (observation_id,))
        row = cursor.fetchone()
        if not row:
            return None

        current = dict(row)
        old_folder_path = current.get('folder_path')

        # Check if genus/species changed
        new_folder_path = None
        genus_changed = genus is not _UNSET and genus != current.get('genus')
        species_changed = species is not _UNSET and species != current.get('species')

        if genus_changed or species_changed:
            # Build new folder path
            new_genus = current.get('genus') if genus is _UNSET else genus
            new_species = current.get('species') if species is _UNSET else species

            new_folder_path = str(
                ObservationDB._ensure_unique_observation_folder_path(
                    cursor,
                    ObservationDB._build_observation_folder_path(
                        new_genus,
                        new_species,
                        current['date'],
                    ),
                    exclude_observation_id=observation_id,
                )
            )

        if new_folder_path and not _path_strictly_under_root(Path(new_folder_path), _images_dir()):
            print(f"Warning: Not using observation folder outside the images folder: {new_folder_path}")
            new_folder_path = None

        # Rename folder if it exists (or infer it from image paths)
        inferred_folder = None
        if not old_folder_path or not Path(old_folder_path).exists():
            inferred_folder = ObservationDB._infer_image_folder(cursor, observation_id)
        folder_to_move = old_folder_path if old_folder_path and Path(old_folder_path).exists() else inferred_folder

        if (
            new_folder_path
            and folder_to_move
            and folder_to_move != new_folder_path
            and (
                not _observation_folder_move_is_managed(folder_to_move, new_folder_path)
                or _folder_used_by_other_observation(cursor, observation_id, folder_to_move)
            )
        ):
            # The stored or inferred folder is not one Sporely manages
            # (for example a path from an imported bundle), or it also
            # holds another observation's files: never move it.
            print(f"Warning: Not moving observation folder: {folder_to_move}")
            new_folder_path = old_folder_path
        elif new_folder_path and folder_to_move and folder_to_move != new_folder_path:
            try:
                ObservationDB._move_observation_folder(cursor, observation_id, folder_to_move, new_folder_path)
            except Exception as e:
                print(f"Warning: Could not rename folder: {e}")
                new_folder_path = old_folder_path or folder_to_move  # Keep old path on error

        # Build update query
        updates = []
        values = []

        if genus is not _UNSET and (allow_nulls or genus is not None):
            updates.append('genus = ?')
            values.append(genus)
        if species is not _UNSET and (allow_nulls or species is not None):
            updates.append('species = ?')
            values.append(species)
        if common_name is not _UNSET and (allow_nulls or common_name is not None):
            updates.append('common_name = ?')
            values.append(common_name)
        if location is not _UNSET and (allow_nulls or location is not None):
            updates.append('location = ?')
            values.append(location)
        if habitat is not _UNSET and (allow_nulls or habitat is not None):
            updates.append('habitat = ?')
            values.append(habitat)
        if date is not _UNSET and (allow_nulls or date is not None):
            date_value = date
            updates.append('date = ?')
            values.append(date_value)
        if notes is not _UNSET and (allow_nulls or notes is not None):
            updates.append('notes = ?')
            values.append(notes)
        if open_comment is not _UNSET and (allow_nulls or open_comment is not None):
            updates.append('open_comment = ?')
            values.append(open_comment)
        if private_comment is not _UNSET and (allow_nulls or private_comment is not None):
            updates.append('private_comment = ?')
            values.append(private_comment)
        if interesting_comment is not _UNSET and (allow_nulls or interesting_comment is not None):
            updates.append('interesting_comment = ?')
            values.append(1 if interesting_comment else 0)
        if artsdata_id is not _UNSET and (allow_nulls or artsdata_id is not None):
            updates.append('artsdata_id = ?')
            values.append(artsdata_id)
        if artportalen_id is not _UNSET and (allow_nulls or artportalen_id is not None):
            updates.append('artportalen_id = ?')
            values.append(artportalen_id)
        if inaturalist_taxon_id is not _UNSET and (allow_nulls or inaturalist_taxon_id is not None):
            updates.append('inaturalist_taxon_id = ?')
            values.append(inaturalist_taxon_id)
        if red_list_category is not _UNSET and (allow_nulls or red_list_category is not None):
            updates.append('red_list_category = ?')
            values.append(red_list_category)
        if red_list_categories_json is not _UNSET and (allow_nulls or red_list_categories_json is not None):
            updates.append('red_list_categories_json = ?')
            values.append(red_list_categories_json)
        if publish_target is not _UNSET and (allow_nulls or publish_target is not None):
            updates.append('publish_target = ?')
            values.append(normalize_publish_target(str(publish_target) if publish_target is not None else None))
        if is_draft is not _UNSET and (allow_nulls or is_draft is not None):
            updates.append('is_draft = ?')
            values.append(1 if is_draft else 0)
        if sharing_scope is not _UNSET and (allow_nulls or sharing_scope is not None):
            normalized_scope = ObservationDB._normalize_sharing_scope(str(sharing_scope) if sharing_scope is not None else None)
            updates.append('sharing_scope = ?')
            values.append(normalized_scope)
        if location_public is not _UNSET and (allow_nulls or location_public is not None):
            updates.append('location_public = ?')
            values.append(1 if location_public else 0)
        if location_precision is not _UNSET and (allow_nulls or location_precision is not None):
            updates.append('location_precision = ?')
            values.append(ObservationDB._normalize_location_precision(str(location_precision) if location_precision is not None else None))
        if spore_data_visibility is not _UNSET and (allow_nulls or spore_data_visibility is not None):
            normalized_vis = str(spore_data_visibility or "public").strip().lower()
            if normalized_vis not in {"private", "friends", "public"}:
                normalized_vis = "public"
            updates.append('spore_data_visibility = ?')
            values.append(normalized_vis)
        if uncertain is not _UNSET and (allow_nulls or uncertain is not None):
            updates.append('uncertain = ?')
            values.append(1 if uncertain else 0)
        if unspontaneous is not _UNSET and (allow_nulls or unspontaneous is not None):
            updates.append('unspontaneous = ?')
            values.append(1 if unspontaneous else 0)
        if determination_method is not _UNSET and (allow_nulls or determination_method is not None):
            updates.append('determination_method = ?')
            values.append(determination_method)
        if gps_latitude is not _UNSET and (allow_nulls or gps_latitude is not None):
            updates.append('gps_latitude = ?')
            values.append(gps_latitude)
        if gps_longitude is not _UNSET and (allow_nulls or gps_longitude is not None):
            updates.append('gps_longitude = ?')
            values.append(gps_longitude)
        # Location provenance belongs to the coordinate bundle. An explicit
        # pair (even NULL) is stored as given; a coordinate change without
        # one invalidates the stored pair, mirroring the cloud trigger, so
        # a stale attribution never describes new coordinates.
        new_lat = gps_latitude if gps_latitude is not _UNSET and (allow_nulls or gps_latitude is not None) else current.get('gps_latitude')
        new_lon = gps_longitude if gps_longitude is not _UNSET and (allow_nulls or gps_longitude is not None) else current.get('gps_longitude')
        if location_source is not _UNSET or location_status is not _UNSET:
            updates.append('location_source = ?')
            values.append(provenance_text(
                current.get('location_source') if location_source is _UNSET else location_source
            ))
            updates.append('location_status = ?')
            values.append(provenance_text(
                current.get('location_status') if location_status is _UNSET else location_status
            ))
        elif not coordinates_match(
            current.get('gps_latitude'), current.get('gps_longitude'), new_lat, new_lon,
        ):
            updates.append('location_source = ?')
            values.append(None)
            updates.append('location_status = ?')
            values.append(None)
        if species_guess is not _UNSET and (allow_nulls or species_guess is not None):
            updates.append('species_guess = ?')
            values.append(species_guess)
        if habitat_nin2_path is not _UNSET and (allow_nulls or habitat_nin2_path is not None):
            updates.append('habitat_nin2_path = ?')
            values.append(habitat_nin2_path)
        if habitat_substrate_path is not _UNSET and (allow_nulls or habitat_substrate_path is not None):
            updates.append('habitat_substrate_path = ?')
            values.append(habitat_substrate_path)
        if habitat_host_genus is not _UNSET and (allow_nulls or habitat_host_genus is not None):
            updates.append('habitat_host_genus = ?')
            values.append(habitat_host_genus)
        if habitat_host_species is not _UNSET and (allow_nulls or habitat_host_species is not None):
            updates.append('habitat_host_species = ?')
            values.append(habitat_host_species)
        if habitat_host_common_name is not _UNSET and (allow_nulls or habitat_host_common_name is not None):
            updates.append('habitat_host_common_name = ?')
            values.append(habitat_host_common_name)
        if habitat_nin2_note is not _UNSET and (allow_nulls or habitat_nin2_note is not None):
            updates.append('habitat_nin2_note = ?')
            values.append(habitat_nin2_note)
        if habitat_substrate_note is not _UNSET and (allow_nulls or habitat_substrate_note is not None):
            updates.append('habitat_substrate_note = ?')
            values.append(habitat_substrate_note)
        if habitat_grows_on_note is not _UNSET and (allow_nulls or habitat_grows_on_note is not None):
            updates.append('habitat_grows_on_note = ?')
            values.append(habitat_grows_on_note)
        if ai_state_json is not _UNSET and (allow_nulls or ai_state_json is not None):
            updates.append('ai_state_json = ?')
            values.append(ai_state_json)
        if ai_selected_service is not _UNSET and (allow_nulls or ai_selected_service is not None):
            updates.append('ai_selected_service = ?')
            values.append(ai_selected_service)
        if ai_selected_taxon_id is not _UNSET and (allow_nulls or ai_selected_taxon_id is not None):
            updates.append('ai_selected_taxon_id = ?')
            values.append(ai_selected_taxon_id)
        if ai_selected_scientific_name is not _UNSET and (allow_nulls or ai_selected_scientific_name is not None):
            updates.append('ai_selected_scientific_name = ?')
            values.append(ai_selected_scientific_name)
        if ai_selected_probability is not _UNSET and (allow_nulls or ai_selected_probability is not None):
            updates.append('ai_selected_probability = ?')
            values.append(ai_selected_probability)
        if ai_selected_at is not _UNSET and (allow_nulls or ai_selected_at is not None):
            updates.append('ai_selected_at = ?')
            values.append(ai_selected_at)
        if country_code is not _UNSET and (allow_nulls or country_code is not None):
            updates.append('country_code = ?')
            # Never fabricate a country: NULL/blank/malformed -> None.
            values.append(normalize_country_code(country_code))
        if region_id is not _UNSET and (allow_nulls or region_id is not None):
            updates.append('region_id = ?')
            # Desktop preserves whatever cloud provided; only accept string values here.
            if region_id is None:
                values.append(None)
            elif isinstance(region_id, str):
                text = region_id.strip()
                values.append(text or None)
            else:
                values.append(str(region_id).strip() or None)

        # Stage 3B.3 snapshots follow the same _UNSET / allow_nulls
        # convention as the AI-selected fields above.
        if scientific_name_snapshot is not _UNSET and (
            allow_nulls or scientific_name_snapshot is not None
        ):
            updates.append('scientific_name_snapshot = ?')
            values.append(
                _sanitize_scientific_name_snapshot(scientific_name_snapshot)
            )
        if taxon_rank_snapshot is not _UNSET and (
            allow_nulls or taxon_rank_snapshot is not None
        ):
            updates.append('taxon_rank_snapshot = ?')
            values.append(_sanitize_taxon_rank_snapshot(taxon_rank_snapshot))

        # Taxonomy-v2 closeout Stage 2: the identity is ONE value.
        # `coherent_identity_columns` rewrites all seven columns together
        # whenever any of them is touched, so a partial write cannot leave
        # a replacement integer wearing the previous row's proof, and a
        # provenance-only write cannot strand the previous integer.
        _identity = coherent_identity_columns(
            sporely_taxon_id=sporely_taxon_id,
            taxon_identity_state=taxon_identity_state,
            taxon_identity_proof=taxon_identity_proof,
            taxon_identity_source_system=taxon_identity_source_system,
            taxon_identity_namespace=taxon_identity_namespace,
            taxon_identity_external_id=taxon_identity_external_id,
            taxon_identity_raw_external_id=taxon_identity_raw_external_id,
            taxon_identity_provenance=taxon_identity_provenance,
        )
        if _identity is not None:
            for _column, _value in _identity.items():
                updates.append(f'{_column} = ?')
                values.append(_value)

        if new_folder_path:
            updates.append('folder_path = ?')
            values.append(new_folder_path)

        # Update species_guess based on new genus/species if not explicitly provided
        if not allow_nulls and species_guess is _UNSET and (genus is not _UNSET or species is not _UNSET):
            new_genus = current.get('genus') if genus is _UNSET else genus
            new_species = current.get('species') if species is _UNSET else species
            parts = []
            if new_genus:
                parts.append(new_genus)
            if new_species:
                parts.append(new_species)
            updates.append('species_guess = ?')
            values.append(' '.join(parts) if parts else 'Unknown')

        if updates:
            if _observations_has_updated_at(cursor):
                updates.append('updated_at = ?')
                values.append(_sqlite_now_text())
            values.append(observation_id)
            cursor.execute(f'''
                UPDATE observations SET {', '.join(updates)} WHERE id = ?
            ''', values)
        return new_folder_path

    @staticmethod
    def update_observation(observation_id: int, *, shown: dict | None = None, **columns) -> Optional[str]:
        """Update an observation as the user's edit. Returns the new folder path
        if genus/species changed.

        In the same transaction it records the edit (sync-integrity B2): one
        intent per changed unit and a new revision (``record_local_edit``).
        ``shown`` is what the editor showed, when the caller knows it. Takes
        the keyword arguments of ``_write_observation_columns``.
        """
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        try:
            # The write lock first: the row compared for the intent is the row
            # written, so no sync commit can land between the read and the
            # write and leave an edit unrecorded.
            cursor.execute('BEGIN IMMEDIATE')
            cursor.execute('SELECT * FROM observations WHERE id = ?', (observation_id,))
            row = cursor.fetchone()
            if not row:
                conn.rollback()
                return None
            before = dict(row)
            new_folder_path = ObservationDB._write_observation_columns(cursor, observation_id, **columns)
            cursor.execute('SELECT * FROM observations WHERE id = ?', (observation_id,))
            after = dict(cursor.fetchone() or {})
            record_local_edit(cursor, int(observation_id), before, after, shown=shown)
            conn.commit()
            return new_folder_path
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def apply_sync_owned_observation_values(cursor, observation_id: int, **columns) -> Optional[str]:
        """A sync-owned write of observation columns (the pull's apply, an
        adoption): never an intent, never a new revision. Only
        ``commit_sync_result`` calls it, inside its guarded transaction."""
        cursor.row_factory = sqlite3.Row if cursor.row_factory is None else cursor.row_factory
        return ObservationDB._write_observation_columns(cursor, observation_id, **columns)

    @staticmethod
    def clear_observation_identification(
        observation_id: int,
    ) -> Optional[str]:
        """Clear the selected identification while retaining raw AI evidence.

        ``ai_state_json`` is intentionally not cleared: it contains the raw AI
        candidates that may still be useful after an incorrect selection is
        removed.

        Taxonomy-v2 closeout Stage 2 also clears the identity and its
        provenance. An explicit "unidentified" is a decision by the observer,
        not a failure to resolve, so leaving a preserved external identifier
        behind would leave the row claiming an identity question that the
        observer has just answered.
        """
        identification_fields = {
            'sporely_taxon_id': None,
            'scientific_name_snapshot': None,
            'taxon_rank_snapshot': None,
            'taxon_identity_state': None,
            'taxon_identity_proof': None,
            'taxon_identity_source_system': None,
            'taxon_identity_namespace': None,
            'taxon_identity_external_id': None,
            'taxon_identity_raw_external_id': None,
            'taxon_identity_provenance': None,
            'genus': None,
            'species': None,
            'common_name': None,
            'species_guess': None,
            'uncertain': False,
            'determination_method': None,
            'inaturalist_taxon_id': None,
            'red_list_category': None,
            'red_list_categories_json': None,
            'ai_selected_service': None,
            'ai_selected_taxon_id': None,
            'ai_selected_scientific_name': None,
            'ai_selected_probability': None,
            'ai_selected_at': None,
        }
        return ObservationDB.update_observation(
            observation_id,
            **identification_fields,
            allow_nulls=True,
        )

    @staticmethod
    def _update_image_paths(cursor, observation_id: int, old_folder: str, new_folder: str):
        """Update image filepaths when folder is renamed."""
        cursor.execute('SELECT id, filepath FROM images WHERE observation_id = ?', (observation_id,))
        rows = cursor.fetchall()

        for row in rows:
            old_path = row[1]
            if old_path and old_folder in old_path:
                new_path = old_path.replace(old_folder, new_folder)
                cursor.execute('UPDATE images SET filepath = ? WHERE id = ?', (new_path, row[0]))
    
    @staticmethod
    def get_all_observations() -> List[dict]:
        """Get all observations"""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('SELECT * FROM observations ORDER BY date DESC')
        rows = cursor.fetchall()
        conn.close()

        return [dict(row) for row in rows]

    @staticmethod
    def get_personal_observations_for_species(
        genus: str,
        species: str = "",
        exclude_observation_id: int | None = None,
    ) -> List[dict]:
        """Return personal observations for a taxon that have spore measurements.

        An empty *species* browses the whole genus instead of one species,
        matching the genus-only search the Community tab already supports
        (``search_community_spore_datasets`` treats an empty species as "any
        species"). Callers that pass a species keep the previous
        exact-taxon behaviour unchanged.

        ``genus`` and ``species`` are compared exactly, not case-folded:
        both are written from the same taxonomy source as the rows being
        matched, so folding here would only widen the match without making
        any currently-missed row reachable.
        """
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        where = ["o.genus = ?"]
        params: list = [genus]
        species_text = str(species or "").strip()
        if species_text:
            where.append("o.species = ?")
            params.append(species_text)
        where.append("o.source_type = 'personal'")
        where.append(
            "EXISTS (SELECT 1 FROM spore_measurements m JOIN images i ON m.image_id = i.id"
            " WHERE i.observation_id = o.id AND m.length_um IS NOT NULL AND m.width_um IS NOT NULL)"
        )
        if exclude_observation_id:
            where.append("o.id != ?")
            params.append(exclude_observation_id)
        cursor.execute(
            "SELECT id, date, author, genus, species FROM observations o"
            f" WHERE {' AND '.join(where)} ORDER BY date DESC",
            tuple(params),
        )
        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def get_observation(observation_id: int) -> Optional[dict]:
        """Get a single observation by ID"""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('SELECT * FROM observations WHERE id = ?', (observation_id,))
        row = cursor.fetchone()
        conn.close()

        return dict(row) if row else None

    @staticmethod
    def update_spore_statistics(observation_id: int, spore_statistics: str = None, *, sync_owned: bool = False):
        """Update stored spore statistics string for an observation."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute('SELECT spore_statistics FROM observations WHERE id = ?', (observation_id,))
        row = cursor.fetchone()
        current_value = None if not row else row['spore_statistics']
        if (current_value or None) == (spore_statistics or None):
            conn.close()
            return

        if _observations_has_updated_at(cursor):
            cursor.execute('''
                UPDATE observations
                SET spore_statistics = ?,
                    updated_at = ?
                WHERE id = ?
            ''', (spore_statistics, _sqlite_now_text(), observation_id))
        else:
            cursor.execute('''
                UPDATE observations
                SET spore_statistics = ?
                WHERE id = ?
            ''', (spore_statistics, observation_id))
        _touch_observation(cursor, observation_id, mark_dirty=not sync_owned, unit='spore_statistics')

        conn.commit()
        conn.close()

    @staticmethod
    def clear_artsdata_id(observation_id: int) -> None:
        """Clear Artsobservasjoner ID without touching other observation fields."""
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            UPDATE observations
            SET artsdata_id = NULL
            WHERE id = ?
            ''',
            (observation_id,),
        )
        _touch_observation(cursor, observation_id, mark_dirty=True, unit='artsdata_id')
        conn.commit()
        conn.close()

    @staticmethod
    def clear_artportalen_id(observation_id: int) -> None:
        """Clear Artportalen ID without touching other observation fields."""
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            UPDATE observations
            SET artportalen_id = NULL
            WHERE id = ?
            ''',
            (observation_id,),
        )
        _touch_observation(cursor, observation_id, mark_dirty=True, unit='artportalen_id')
        conn.commit()
        conn.close()

    @staticmethod
    def set_artportalen_id(observation_id: int, artportalen_id: int | None) -> None:
        """Set Artportalen ID for an observation."""
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            UPDATE observations
            SET artportalen_id = ?
            WHERE id = ?
            ''',
            (artportalen_id, observation_id),
        )
        _touch_observation(cursor, observation_id, mark_dirty=True, unit='artportalen_id')
        conn.commit()
        conn.close()

    @staticmethod
    def set_publish_target(observation_id: int, publish_target: str | None) -> None:
        """Set the preferred Norway/Sweden reporting target for an observation."""
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            UPDATE observations
            SET publish_target = ?
            WHERE id = ?
            ''',
            (normalize_publish_target(publish_target), observation_id),
        )
        _touch_observation(cursor, observation_id, mark_dirty=True, unit='publish_target')
        conn.commit()
        conn.close()

    @staticmethod
    def set_inaturalist_id(observation_id: int, inaturalist_id: int | None) -> None:
        """Set iNaturalist ID for an observation."""
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            UPDATE observations
            SET inaturalist_id = ?
            WHERE id = ?
            ''',
            (inaturalist_id, observation_id),
        )
        _touch_observation(cursor, observation_id, mark_dirty=True, unit='inaturalist_id')
        conn.commit()
        conn.close()

    @staticmethod
    def set_mushroomobserver_id(observation_id: int, mushroomobserver_id: int | None) -> None:
        """Set Mushroom Observer ID for an observation."""
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            UPDATE observations
            SET mushroomobserver_id = ?
            WHERE id = ?
            ''',
            (mushroomobserver_id, observation_id),
        )
        _touch_observation(cursor, observation_id, mark_dirty=True, unit='mushroomobserver_id')
        conn.commit()
        conn.close()

    @staticmethod
    def set_auto_threshold(observation_id: int, auto_threshold: float = None):
        """Store the auto-measure threshold for an observation."""
        conn = get_connection()
        cursor = conn.cursor()

        cursor.execute('''
            UPDATE observations
            SET auto_threshold = ?
            WHERE id = ?
        ''', (auto_threshold, observation_id))

        _touch_observation(cursor, observation_id, mark_dirty=True, unit='auto_threshold')
        conn.commit()
        conn.close()

    @staticmethod
    def delete_observation(observation_id: int, progress_cb=None) -> list[str]:
        """Delete an observation and all associated images/measurements.

        Returns a list of file or folder paths that could not be deleted.
        """
        total_start = time.perf_counter() if _OBS_DEBUG_TIMING else None
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        folder_path = None
        image_rows = []
        thumbnail_paths: list[str] = []
        failed_paths: list[str] = []
        shared_file_refs: dict[str, bool] = {}
        shared_folder_ref = False
        try:
            # Collect image filepaths and observation folder before deleting rows
            fetch_start = time.perf_counter() if _OBS_DEBUG_TIMING else None
            cursor.execute('SELECT folder_path FROM observations WHERE id = ?', (observation_id,))
            obs_row = cursor.fetchone()
            if obs_row and obs_row[0]:
                folder_path = obs_row[0]

            cursor.execute(
                'SELECT id, filepath, original_filepath FROM images WHERE observation_id = ?',
                (observation_id,),
            )
            image_rows = cursor.fetchall()

            cursor.execute(
                '''
                SELECT t.filepath
                FROM thumbnails t
                JOIN images i ON i.id = t.image_id
                WHERE i.observation_id = ?
                ''',
                (observation_id,),
            )
            thumbnail_paths = [
                str(row[0] or '').strip()
                for row in cursor.fetchall()
                if str(row[0] or '').strip()
            ]
            _obs_timing_log(
                "delete_observation fetch related rows",
                fetch_start,
                detail=f"obs_id={observation_id} images={len(image_rows)} thumbs={len(thumbnail_paths)}",
            )

            shared_refs_start = time.perf_counter() if _OBS_DEBUG_TIMING else None
            for row in image_rows:
                for candidate in (row["filepath"], row["original_filepath"]):
                    if not candidate:
                        continue
                    ref_row = cursor.execute(
                        '''
                        SELECT 1
                        FROM images
                        WHERE observation_id != ?
                          AND (filepath = ? OR original_filepath = ?)
                        LIMIT 1
                        ''',
                        (observation_id, candidate, candidate),
                    ).fetchone()
                    shared_file_refs[str(candidate)] = bool(ref_row)

            if folder_path:
                shared_folder_row = cursor.execute(
                    '''
                    SELECT 1
                    FROM observations
                    WHERE id != ?
                      AND folder_path = ?
                    LIMIT 1
                    ''',
                    (observation_id, folder_path),
                ).fetchone()
                if shared_folder_row:
                    shared_folder_ref = True
                else:
                    folder_prefix = f"{folder_path.rstrip('/')}%"
                    shared_image_row = cursor.execute(
                        '''
                        SELECT 1
                        FROM images
                        WHERE observation_id != ?
                          AND (
                                filepath LIKE ?
                             OR original_filepath LIKE ?
                          )
                        LIMIT 1
                        ''',
                        (observation_id, folder_prefix, folder_prefix),
                    ).fetchone()
                    shared_folder_ref = bool(shared_image_row)
            _obs_timing_log(
                "delete_observation shared reference scan",
                shared_refs_start,
                detail=f"obs_id={observation_id} files={len(shared_file_refs)} folder_ref={shared_folder_ref}",
            )

            # Delete dependent rows first (annotations -> measurements -> thumbnails -> images -> session logs)
            db_delete_start = time.perf_counter() if _OBS_DEBUG_TIMING else None
            cursor.execute('''
                DELETE FROM spore_annotations
                WHERE image_id IN (SELECT id FROM images WHERE observation_id = ?)
            ''', (observation_id,))
            cursor.execute('''
                DELETE FROM spore_annotations
                WHERE measurement_id IN (
                    SELECT id FROM spore_measurements
                    WHERE image_id IN (SELECT id FROM images WHERE observation_id = ?)
                )
            ''', (observation_id,))
            cursor.execute('''
                DELETE FROM spore_measurements
                WHERE image_id IN (SELECT id FROM images WHERE observation_id = ?)
            ''', (observation_id,))
            cursor.execute('''
                DELETE FROM thumbnails
                WHERE image_id IN (SELECT id FROM images WHERE observation_id = ?)
            ''', (observation_id,))

            # Delete all images for this observation
            cursor.execute('DELETE FROM images WHERE observation_id = ?', (observation_id,))

            # Remove retrospective/live session history tied to this observation.
            cursor.execute('DELETE FROM session_logs WHERE observation_id = ?', (observation_id,))

            # Delete the observation itself
            cursor.execute('DELETE FROM observations WHERE id = ?', (observation_id,))

            conn.commit()
            _obs_timing_log("delete_observation database transaction", db_delete_start, detail=f"obs_id={observation_id}")
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        # Remove thumbnails and image files from disk
        file_cleanup_start = time.perf_counter() if _OBS_DEBUG_TIMING else None
        images_root = _images_dir()
        thumbnails_root = _thumbnails_dir()
        for thumb_path in sorted(set(thumbnail_paths)):
            failed = _remove_file_under_root(thumb_path, thumbnails_root)
            if failed:
                failed_paths.append(failed)

        total_images = len(image_rows)
        for index, (image_id, filepath, original_filepath) in enumerate(image_rows, start=1):
            for candidate in (filepath, original_filepath):
                if not candidate:
                    continue
                if shared_file_refs.get(str(candidate)):
                    continue
                failed = _remove_file_under_root(candidate, images_root)
                if failed:
                    failed_paths.append(failed)
            if callable(progress_cb):
                try:
                    progress_cb(index, total_images, int(image_id or 0))
                except Exception:
                    pass

        # Remove observation folder if it lives under images root
        if folder_path:
            try:
                obs_folder = Path(folder_path).resolve()
                if (
                    not shared_folder_ref
                    and obs_folder.exists()
                    and _path_under_root(obs_folder, images_root)
                ):
                    failed_paths.extend(_prune_empty_dirs(obs_folder, images_root))
            except Exception as e:
                print(f"Warning: Could not delete observation folder {folder_path}: {e}")
                failed_paths.append(str(folder_path))
        for row in image_rows:
            for candidate in (row["filepath"], row["original_filepath"]):
                if candidate:
                    failed_paths.extend(_prune_empty_dirs(Path(candidate).parent, images_root))
        _obs_timing_log(
            "delete_observation filesystem cleanup",
            file_cleanup_start,
            detail=f"obs_id={observation_id} failed={len(failed_paths)}",
        )
        _obs_timing_log("TOTAL delete_observation", total_start, detail=f"obs_id={observation_id}")
        return failed_paths

class ImageDB:
    """Handle image database operations"""

    # Microscope image categories
    MICRO_CATEGORIES = [
        'spores',
        'basidia',
        'pleurocystidia',
        'cheilocystidia',
        'caulocystidia',
        'pileipellis',
        'stipitipellis',
        'clamp_connections',
        'other'
    ]

    @staticmethod
    def add_image(observation_id: int, filepath: str, image_type: str,
                  scale: float = None, notes: str = None,
                  micro_category: str = None, objective_name: str = None,
                  measure_color: str = None, mount_medium: str = None,
                  stain: str = None,
                  sample_type: str = None, sample_source: str = None,
                  contrast: str = None,
                  sort_order: int | None = None,
                  captured_at: object = None,
                  calibration_id: int = None,
                  ai_crop_box: tuple[float, float, float, float] | None = None,
                  ai_crop_source_size: tuple[int, int] | None = None,
                  ai_crop_is_custom: bool | None = None,
                  crop_mode: str | None = None,
                  gps_source: bool | None = None,
                  resample_scale_factor: float | None = None,
                  original_filepath: str | None = None,
                  lab_metadata: dict | str | None = None,
                  copy_to_folder: bool = True,
                  mark_observation_dirty: bool = True,
                  source_role: str | None = None,
                  file_purpose: str | None = None,
                  original_mime_type: str | None = None,
                  working_mime_type: str | None = None,
                  sync_key: str | None | object = MINT_SYNC_KEY) -> int:
        """Add an image and return its ID.

        Args:
            observation_id: ID of the observation
            filepath: Source filepath of the image
            image_type: 'field' or 'microscope'
            scale: Scale in microns per pixel
            notes: Optional notes
            micro_category: Category for microscope images
            objective_name: Name of the objective used
            copy_to_folder: If True, copy image to observation folder
            sync_key: Omitted mints a fresh key; pull passes the remote key
                explicitly (None included) so it never mints.
        """
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        final_filepath = filepath
        final_original_filepath = original_filepath
        artsobs_web_unpublished = 0

        if observation_id:
            cursor.execute('SELECT artsdata_id, publish_target FROM observations WHERE id = ?', (observation_id,))
            obs_row = cursor.fetchone()
            try:
                target = normalize_publish_target(obs_row["publish_target"] if obs_row else None)
                if obs_row and target == PUBLISH_TARGET_ARTSOBS_NO and int(obs_row["artsdata_id"] or 0) > 0:
                    artsobs_web_unpublished = 1
            except (TypeError, ValueError):
                artsobs_web_unpublished = 0
            if sort_order is None:
                cursor.execute(
                    'SELECT COALESCE(MAX(sort_order), -1) + 1 FROM images WHERE observation_id = ?',
                    (observation_id,),
                )
                row = cursor.fetchone()
                try:
                    sort_order = int(row[0] if row else 0)
                except (TypeError, ValueError):
                    sort_order = 0
        elif sort_order is None:
            sort_order = 0

        # Copy image to observation folder if requested
        if copy_to_folder and observation_id:
            cursor.execute('SELECT folder_path FROM observations WHERE id = ?', (observation_id,))
            row = cursor.fetchone()
            if row and row['folder_path']:
                folder_path = Path(row['folder_path'])
                folder_path.mkdir(parents=True, exist_ok=True)

                source_path = Path(filepath)
                if source_path.exists():
                    # Generate unique filename if needed
                    dest_path = folder_path / source_path.name
                    counter = 1
                    while dest_path.exists():
                        dest_path = folder_path / f"{source_path.stem}_{counter}{source_path.suffix}"
                        counter += 1

                    try:
                        shutil.copy2(filepath, dest_path)
                        final_filepath = str(dest_path)
                    except Exception as e:
                        print(f"Warning: Could not copy image: {e}")

        storage_mode = SettingsDB.get_setting("original_storage_mode", "observation")
        if not storage_mode:
            storage_mode = "observation"
        if storage_mode == "none":
            original_filepath = None

        if original_filepath:
            original_path = Path(original_filepath)
            if original_path.exists():
                target_dir = None
                if storage_mode == "global":
                    global_dir = SettingsDB.get_setting("originals_dir") or str(get_database_path().parent / "originals")
                    target_dir = Path(global_dir)
                    if observation_id:
                        cursor.execute('SELECT folder_path FROM observations WHERE id = ?', (observation_id,))
                        row = cursor.fetchone()
                        if row and row['folder_path']:
                            obs_folder = Path(row['folder_path'])
                            try:
                                rel = obs_folder.resolve().relative_to(_images_dir().resolve())
                                target_dir = target_dir / rel
                            except Exception:
                                target_dir = target_dir / obs_folder.name
                        else:
                            target_dir = target_dir / f"observation_{observation_id}"
                else:
                    if copy_to_folder and observation_id:
                        cursor.execute('SELECT folder_path FROM observations WHERE id = ?', (observation_id,))
                        row = cursor.fetchone()
                        if row and row['folder_path']:
                            target_dir = Path(row['folder_path']) / "originals"
                if target_dir:
                    target_dir.mkdir(parents=True, exist_ok=True)
                    dest_original = target_dir / original_path.name
                    counter = 1
                    while dest_original.exists():
                        dest_original = target_dir / f"{original_path.stem}_{counter}{original_path.suffix}"
                        counter += 1
                    try:
                        shutil.copy2(original_filepath, dest_original)
                        final_original_filepath = str(dest_original)
                    except Exception as e:
                        print(f"Warning: Could not copy original image: {e}")

        captured_at_text = _normalize_timestamp_text(captured_at)
        if not captured_at_text:
            for candidate_path in (original_filepath, filepath, final_original_filepath, final_filepath):
                candidate = str(candidate_path or "").strip()
                if not candidate:
                    continue
                try:
                    detected = get_image_datetime(candidate)
                except Exception:
                    detected = None
                captured_at_text = _normalize_timestamp_text(detected)
                if captured_at_text:
                    break

        crop_x1 = crop_y1 = crop_x2 = crop_y2 = None
        if ai_crop_box and len(ai_crop_box) == 4:
            crop_x1, crop_y1, crop_x2, crop_y2 = ai_crop_box
        crop_w = crop_h = None
        if ai_crop_source_size and len(ai_crop_source_size) == 2:
            crop_w, crop_h = ai_crop_source_size
        gps_source_value = None if gps_source is None else (1 if gps_source else 0)
        ai_crop_is_custom_value = 1 if ai_crop_is_custom else 0
        lab_metadata_json = _serialize_json_object(lab_metadata)
        image_columns = _table_columns(cursor, "images")
        insert_columns = [
            "observation_id",
            "filepath",
            "image_type",
            "micro_category",
            "objective_name",
            "scale_microns_per_pixel",
            "resample_scale_factor",
            "mount_medium",
            "stain",
            "sample_type",
            "contrast",
            "measure_color",
            "notes",
            "lab_metadata",
            "calibration_id",
            "captured_at",
            "ai_crop_x1",
            "ai_crop_y1",
            "ai_crop_x2",
            "ai_crop_y2",
            "ai_crop_source_w",
            "ai_crop_source_h",
            "ai_crop_is_custom",
            "crop_mode",
            "gps_source",
            "original_filepath",
            "sort_order",
            "artsobs_web_unpublished",
            "sync_key",
        ]
        insert_values = [
            observation_id,
            final_filepath,
            image_type,
            micro_category,
            objective_name,
            scale,
            resample_scale_factor,
            mount_medium,
            stain,
            sample_type,
            contrast,
            measure_color,
            notes,
            lab_metadata_json,
            calibration_id,
            captured_at_text,
            crop_x1,
            crop_y1,
            crop_x2,
            crop_y2,
            crop_w,
            crop_h,
            ai_crop_is_custom_value,
            crop_mode,
            gps_source_value,
            final_original_filepath,
            sort_order,
            artsobs_web_unpublished,
            _resolve_sync_key(sync_key),
        ]
        for column_name, column_value in (
            ("source_role", source_role),
            ("file_purpose", file_purpose),
            ("original_mime_type", original_mime_type),
            ("working_mime_type", working_mime_type),
            ("sample_source", sample_source),
        ):
            if column_name not in image_columns:
                continue
            insert_columns.append(column_name)
            insert_values.append(column_value)

        cursor.execute('''
            INSERT INTO images ({})
            VALUES ({})
        '''.format(
            ", ".join(insert_columns),
            ", ".join("?" for _ in insert_columns),
        ), insert_values)

        img_id = cursor.lastrowid
        if mark_observation_dirty and observation_id:
            _touch_observation(cursor, observation_id, mark_dirty=True)
        conn.commit()
        conn.close()
        return img_id

    @staticmethod
    def get_image(image_id: int) -> Optional[dict]:
        """Get a single image by ID"""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('SELECT * FROM images WHERE id = ?', (image_id,))
        row = cursor.fetchone()
        conn.close()

        if row is None:
            return None
        if get_image_tombstones_by_local_image_id([image_id]):
            return None
        return _hydrate_image_row(row)

    @staticmethod
    def get_image_tombstone_by_deleted_cloud_id(deleted_cloud_id: str) -> dict | None:
        """Return the local tombstone record for one deleted cloud image, if any."""
        cloud_id = str(deleted_cloud_id or "").strip()
        if not cloud_id:
            return None
        return get_image_tombstones_by_deleted_cloud_id([cloud_id]).get(cloud_id)

    @staticmethod
    def get_image_cloud_states(image_ids) -> dict[int, dict]:
        """Return canonical cloud state records for the requested image IDs."""
        requested: list[int] = []
        seen: set[int] = set()
        for raw_id in image_ids or []:
            try:
                image_id = int(raw_id)
            except (TypeError, ValueError):
                continue
            if image_id <= 0 or image_id in seen:
                continue
            seen.add(image_id)
            requested.append(image_id)
        if not requested:
            return {}

        conn = get_connection()
        try:
            conn.row_factory = sqlite3.Row
            placeholders = ", ".join("?" for _ in requested)
            rows = conn.execute(
                f"SELECT id, observation_id, cloud_id FROM images WHERE id IN ({placeholders})",
                requested,
            ).fetchall()
            metadata_only_ids: set[int] = set()
            observation_ids = {
                int(row["observation_id"])
                for row in rows
                if row["observation_id"] is not None
            }
            for observation_id in observation_ids:
                setting_row = conn.execute(
                    "SELECT value FROM settings WHERE key = ?",
                    (f"sporely_cloud_metadata_only_image_ids_{observation_id}",),
                ).fetchone()
                if setting_row is None:
                    continue
                try:
                    values = json.loads(setting_row[0] or "[]")
                except (TypeError, ValueError, json.JSONDecodeError):
                    continue
                if isinstance(values, list):
                    for value in values:
                        try:
                            metadata_only_ids.add(int(value))
                        except (TypeError, ValueError):
                            continue
        finally:
            conn.close()

        cloud_ids = {
            str(row["cloud_id"] or "").strip()
            for row in rows
            if str(row["cloud_id"] or "").strip()
        }
        tombstones = get_image_tombstones_by_deleted_cloud_id(cloud_ids)
        states: dict[int, dict] = {}
        for row in rows:
            image_id = int(row["id"])
            cloud_id = str(row["cloud_id"] or "").strip() or None
            tombstone = tombstones.get(cloud_id) if cloud_id else None
            states[image_id] = {
                "image_id": image_id,
                "cloud_id": cloud_id,
                "cloud_state": derive_image_cloud_state(
                    cloud_id,
                    tombstone,
                    metadata_only=image_id in metadata_only_ids,
                ),
                "tombstone": tombstone,
            }
        return states

    @staticmethod
    def queue_image_tombstone_for_local_image(image_id: int) -> str | None:
        """Queue a cloud tombstone for one synced local image without deleting it."""
        try:
            parsed = int(image_id)
        except (TypeError, ValueError):
            return None
        if parsed <= 0:
            return None
        return ImageDB.queue_image_tombstones_for_local_images([parsed]).get(parsed)

    @staticmethod
    def queue_image_tombstones_for_local_images(
        image_ids,
    ) -> dict[int, str | None]:
        """Queue cloud tombstones for multiple local images in one transaction.

        Returns a map from the input image id to the queued cloud id (or None
        when the image is unknown, has no cloud copy, or the id is invalid).
        Local image rows are preserved — only the cloud copy is scheduled for
        deletion. The mapping preserves every requested id so callers can
        report per-item outcomes without a second round-trip.

        The queued row deliberately leaves ``local_image_id`` and
        ``deleted_storage_path`` NULL. This is what distinguishes a
        cloud-copy-only tombstone from both a full local deletion (which
        carries ``local_image_id``) and the historical external-publish
        tombstone that ``reconcile_legacy_publish_exclusion_tombstones``
        removes (which set ``local_image_id NULL`` AND put the active
        image's local filepath in ``deleted_storage_path``). Server-side
        deletion only needs ``deleted_cloud_id``; the local ``filepath`` and
        ``original_filepath`` columns still capture where the byte source
        lived, for audit and possible future restore.
        """
        requested: list[int] = []
        seen: set[int] = set()
        for raw_id in image_ids or []:
            try:
                parsed = int(raw_id)
            except (TypeError, ValueError):
                continue
            if parsed <= 0 or parsed in seen:
                continue
            seen.add(parsed)
            requested.append(parsed)

        if not requested:
            return {}

        result: dict[int, str | None] = {image_id: None for image_id in requested}
        conn = get_connection()
        try:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            image_columns = _table_columns(cursor, "images")
            observation_columns = _table_columns(cursor, "observations")
            has_image_cloud_id = "cloud_id" in image_columns
            if not has_image_cloud_id:
                return result

            select_columns = [
                "id",
                "observation_id",
                "filepath",
                "original_filepath",
                "image_type",
                "cloud_id",
            ]
            placeholders = ", ".join("?" for _ in requested)
            cursor.execute(
                f'SELECT {", ".join(select_columns)} FROM images WHERE id IN ({placeholders})',
                requested,
            )
            image_rows = {int(row["id"]): row for row in cursor.fetchall()}

            observation_cloud_ids: dict[int, str | None] = {}
            if "cloud_id" in observation_columns:
                observation_ids = sorted({
                    int(row["observation_id"])
                    for row in image_rows.values()
                    if row["observation_id"] is not None
                })
                if observation_ids:
                    obs_placeholders = ", ".join("?" for _ in observation_ids)
                    cursor.execute(
                        f"SELECT id, cloud_id FROM observations WHERE id IN ({obs_placeholders})",
                        observation_ids,
                    )
                    for obs_row in cursor.fetchall():
                        obs_cloud_id = str(obs_row["cloud_id"] or "").strip() or None
                        observation_cloud_ids[int(obs_row["id"])] = obs_cloud_id

            touched_observations: set[int] = set()
            for image_id in requested:
                row = image_rows.get(image_id)
                if row is None:
                    continue
                cloud_id = str(row["cloud_id"] or "").strip()
                if not cloud_id:
                    continue
                try:
                    observation_id = (
                        int(row["observation_id"]) if row["observation_id"] is not None else None
                    )
                except Exception:
                    observation_id = None
                filepath = str(row["filepath"] or "").strip() or None
                original_filepath = str(row["original_filepath"] or "").strip() or None
                _upsert_image_tombstone(
                    cursor,
                    deleted_cloud_id=cloud_id,
                    # deleted_storage_path stays NULL — see the docstring for
                    # why this diverges from the legacy publish-exclusion
                    # tombstone shape.
                    deleted_storage_path=None,
                    deleted_observation_cloud_id=observation_cloud_ids.get(observation_id or 0),
                    local_observation_id=observation_id,
                    intent="local",
                    image_type=str(row["image_type"] or "").strip() or None,
                    filepath=filepath,
                    original_filepath=original_filepath,
                )
                if observation_id:
                    touched_observations.add(observation_id)
                result[image_id] = cloud_id

            for observation_id in touched_observations:
                _touch_observation(cursor, observation_id, mark_dirty=True)
            conn.commit()
            return result
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def clear_image_tombstone_by_deleted_cloud_id(deleted_cloud_id: str) -> bool:
        """Forget one pending or synced cloud-image tombstone."""
        cloud_id = str(deleted_cloud_id or "").strip()
        if not cloud_id:
            return False
        conn = get_connection()
        try:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    "DELETE FROM image_tombstones WHERE deleted_cloud_id = ?",
                    (cloud_id,),
                )
            except sqlite3.OperationalError:
                return False
            conn.commit()
            return bool(cursor.rowcount and cursor.rowcount > 0)
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def clear_image_cloud_sync_state(image_id: int) -> bool:
        """Clear the cloud link from a local image so it can be republished.

        Republishing creates new cloud rows: the deleted cloud image keeps its
        immutable ``sync_key`` and its measurements, so the image and its
        measurements become forks with fresh keys and no ``cloud_id``, like an
        image move. They are never legacy-recovery candidates.
        """
        try:
            image_id = int(image_id)
        except (TypeError, ValueError):
            return False
        if image_id <= 0:
            return False

        conn = get_connection()
        try:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            cursor.execute("SELECT observation_id FROM images WHERE id = ?", (image_id,))
            image_row = cursor.fetchone()
            if image_row is None:
                return False
            try:
                observation_id = int(image_row["observation_id"]) if image_row["observation_id"] is not None else None
            except Exception:
                observation_id = None
            cursor.execute("PRAGMA table_info(images)")
            image_columns = {row[1] for row in cursor.fetchall()}
            updates: list[str] = []
            if "cloud_id" in image_columns:
                updates.append("cloud_id = NULL")
            if "synced_at" in image_columns:
                updates.append("synced_at = NULL")
            if not updates:
                return False
            cursor.execute(
                f'UPDATE images SET {", ".join(updates)} WHERE id = ?',
                (image_id,),
            )
            changed = bool(cursor.rowcount and cursor.rowcount > 0)
            _fork_image_sync_identity(cursor, image_id)
            if observation_id:
                _touch_observation(cursor, observation_id, mark_dirty=True)
            conn.commit()
            return changed
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def move_images_to_observation(
        image_ids: list[int],
        source_observation_id: int,
        target_observation_id: int,
    ) -> int:
        """Move images locally and republish cloud-linked rows at the target.

        Measurements retain their local image_id and therefore move with the
        image. Existing cloud image/measurement ids are reset because their
        remote rows belong to the source observation.
        """
        clean_ids = list(dict.fromkeys(
            int(image_id) for image_id in image_ids if int(image_id) > 0
        ))
        source_id = int(source_observation_id)
        target_id = int(target_observation_id)
        if not clean_ids or source_id <= 0 or target_id <= 0 or source_id == target_id:
            return 0

        conn = get_connection()
        try:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            next_sort_order_row = cursor.execute(
                "SELECT COALESCE(MAX(sort_order), -1) + 1 FROM images WHERE observation_id = ?",
                (target_id,),
            ).fetchone()
            next_sort_order = int(next_sort_order_row[0] or 0)
            source_cloud_row = cursor.execute(
                "SELECT cloud_id FROM observations WHERE id = ?",
                (source_id,),
            ).fetchone()
            source_cloud_id = str(source_cloud_row[0] or "").strip() if source_cloud_row else ""

            moved = 0
            for image_id in clean_ids:
                image = cursor.execute(
                    "SELECT * FROM images WHERE id = ? AND observation_id = ?",
                    (image_id, source_id),
                ).fetchone()
                if image is None:
                    continue
                cloud_id = str(image["cloud_id"] or "").strip()
                if cloud_id:
                    _upsert_image_tombstone(
                        cursor,
                        deleted_cloud_id=cloud_id,
                        deleted_storage_path=image["filepath"] or image["original_filepath"],
                        deleted_observation_cloud_id=source_cloud_id or None,
                        local_observation_id=source_id,
                        local_image_id=None,
                        image_type=image["image_type"],
                        filepath=image["filepath"],
                        original_filepath=image["original_filepath"],
                        intent="local",
                    )
                    # This tombstone tracks only the old remote row. It must
                    # not hide the still-active local image at its destination.
                    cursor.execute(
                        """
                        UPDATE image_tombstones
                        SET local_image_id = NULL,
                            local_observation_id = ?,
                            deleted_observation_cloud_id = ?,
                            delete_synced_at = NULL
                        WHERE deleted_cloud_id = ?
                        """,
                        (source_id, source_cloud_id or None, cloud_id),
                    )

                cursor.execute(
                    """
                    UPDATE images
                    SET observation_id = ?, sort_order = ?, cloud_id = NULL, synced_at = NULL
                    WHERE id = ?
                    """,
                    (target_id, next_sort_order, image_id),
                )
                # The moved image and its measurements become new cloud rows,
                # so they are forks: each gets a fresh sync key.
                _fork_image_sync_identity(cursor, image_id)
                next_sort_order += 1
                moved += 1

            if moved:
                _touch_observation(cursor, source_id, mark_dirty=True)
                _touch_observation(cursor, target_id, mark_dirty=True)
            conn.commit()
            return moved
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def get_images_for_observation(observation_id: int) -> List[dict]:
        """Get all images for an observation, oldest-first by capture order."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        # SQLite sorts NULL sort_order rows before any numeric value, so
        # legacy images predating the sort_order column stay ahead of newer
        # rows (which always get MAX+1 via add_image). id ASC breaks ties
        # deterministically, preserving insertion order.
        cursor.execute('''
            SELECT * FROM images
            WHERE observation_id = ?
            ORDER BY sort_order ASC, id ASC
        ''', (observation_id,))

        rows = cursor.fetchall()
        conn.close()
        return [_hydrate_image_row(row) for row in _filter_tombstoned_image_rows(rows)]

    @staticmethod
    def get_images_by_type(observation_id: int, image_type: str) -> List[dict]:
        """Get images of a specific type for an observation"""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('''
            SELECT * FROM images
            WHERE observation_id = ? AND image_type = ?
            ORDER BY sort_order ASC, id ASC
        ''', (observation_id, image_type))

        rows = cursor.fetchall()
        conn.close()
        return [_hydrate_image_row(row) for row in _filter_tombstoned_image_rows(rows)]

    @staticmethod
    def get_pending_artsobs_web_uploads() -> List[dict]:
        """Get images marked as pending upload for Artsobservasjoner web."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute('''
            SELECT
                i.id AS image_id,
                i.observation_id,
                i.filepath,
                i.original_filepath,
                i.created_at,
                o.artsdata_id
            FROM images i
            JOIN observations o ON o.id = i.observation_id
            WHERE COALESCE(i.artsobs_web_unpublished, 0) = 1
              AND COALESCE(o.artsdata_id, 0) > 0
            ORDER BY
                CASE WHEN i.sort_order IS NULL THEN 1 ELSE 0 END,
                i.sort_order,
                i.created_at,
                i.id
        ''')
        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def get_pending_artsobs_web_upload_image_ids_for_observation(observation_id: int) -> list[int]:
        """Return the image ids pending an Artsobservasjoner web upload for one observation."""
        try:
            obs_id = int(observation_id)
        except (TypeError, ValueError):
            return []
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT i.id
            FROM images i
            JOIN observations o ON o.id = i.observation_id
            WHERE i.observation_id = ?
              AND COALESCE(i.artsobs_web_unpublished, 0) = 1
              AND COALESCE(o.artsdata_id, 0) > 0
            ORDER BY i.id
            ''',
            (obs_id,),
        )
        rows = cursor.fetchall()
        conn.close()
        return [int(row[0]) for row in rows]

    @staticmethod
    def mark_images_artsobs_web_uploaded(image_ids: List[int]) -> None:
        if not image_ids:
            return
        clean_ids: list[int] = []
        for value in image_ids:
            try:
                clean_ids.append(int(value))
            except (TypeError, ValueError):
                continue
        if not clean_ids:
            return
        placeholders = ",".join("?" for _ in clean_ids)
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            f"UPDATE images SET artsobs_web_unpublished = 0 WHERE id IN ({placeholders})",
            clean_ids,
        )
        conn.commit()
        conn.close()

    @staticmethod
    def mark_observation_images_artsobs_web_uploaded(observation_id: int) -> None:
        try:
            obs_id = int(observation_id)
        except (TypeError, ValueError):
            return
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE images SET artsobs_web_unpublished = 0 WHERE observation_id = ?",
            (obs_id,),
        )
        conn.commit()
        conn.close()

    @staticmethod
    def mark_observation_images_artsobs_web_pending(observation_id: int) -> None:
        try:
            obs_id = int(observation_id)
        except (TypeError, ValueError):
            return
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE images SET artsobs_web_unpublished = 1 WHERE observation_id = ?",
            (obs_id,),
        )
        conn.commit()
        conn.close()

    @staticmethod
    def update_image(image_id: int, micro_category: str = None,
                     scale: float = None, notes: str | None | object = _UNSET,
                     objective_name: str = None, filepath: str = None,
                     measure_color: str = None, image_type: str = None,
                     sort_order: int | None = None,
                     mount_medium: str = None, stain: str = None, sample_type: str = None,
                     sample_source: str | None | object = _UNSET,
                     contrast: str = None, calibration_id: int | None | object = _UNSET,
                     ai_crop_box: tuple[float, float, float, float] | None | object = _UNSET,
                     ai_crop_source_size: tuple[int, int] | None | object = _UNSET,
                     ai_crop_is_custom: bool | None | object = _UNSET,
                     crop_mode: str | None | object = _UNSET,
                     gps_source: bool | None | object = _UNSET,
                     resample_scale_factor: float | None | object = _UNSET,
                     original_filepath: str | None | object = _UNSET,
                     lab_metadata: dict | str | None | object = _UNSET,
                     scale_bar_selection: object = _UNSET,
                     sync_owned: bool = False):
        """Update image metadata.

        ``sync_owned``: a write the sync makes (media materialization, a
        cloud image edit adopted, a plan's presentation step), never the
        user's edit (B2): it records no edit on the observation, and it is
        skipped when the observation moved since the sync read it."""
        conn = get_connection()
        cursor = conn.cursor()
        if sync_owned:
            cursor.execute('BEGIN IMMEDIATE')
        cursor.execute('SELECT observation_id FROM images WHERE id = ?', (image_id,))
        image_row = cursor.fetchone()
        if sync_owned and image_row and image_row[0] is not None and not child_write_allowed(cursor, image_row[0]):
            conn.rollback()
            conn.close()
            return
        try:
            observation_id = int(image_row[0]) if image_row and image_row[0] is not None else None
        except Exception:
            observation_id = None
        cursor.execute("PRAGMA table_info(images)")
        image_columns = {row[1] for row in cursor.fetchall()}

        updates = []
        values = []

        if micro_category is not None:
            updates.append('micro_category = ?')
            values.append(micro_category)
        if scale is not None:
            updates.append('scale_microns_per_pixel = ?')
            values.append(scale)
        if objective_name is not None:
            updates.append('objective_name = ?')
            values.append(objective_name)
        if image_type is not None:
            updates.append('image_type = ?')
            values.append(image_type)
        if sort_order is not None and 'sort_order' in image_columns:
            updates.append('sort_order = ?')
            values.append(int(sort_order))
        if mount_medium is not None:
            updates.append('mount_medium = ?')
            values.append(mount_medium)
        if stain is not None:
            updates.append('stain = ?')
            values.append(stain)
        if sample_type is not None:
            updates.append('sample_type = ?')
            values.append(sample_type)
        if sample_source is not _UNSET and 'sample_source' in image_columns:
            updates.append('sample_source = ?')
            values.append(sample_source)
        if contrast is not None:
            updates.append('contrast = ?')
            values.append(contrast)
        if filepath is not None:
            updates.append('filepath = ?')
            values.append(filepath)
        if resample_scale_factor is not _UNSET:
            updates.append('resample_scale_factor = ?')
            values.append(resample_scale_factor)
        if original_filepath is not _UNSET:
            updates.append('original_filepath = ?')
            values.append(original_filepath)
        if notes is not _UNSET:
            updates.append('notes = ?')
            values.append(notes)
        if lab_metadata is not _UNSET and 'lab_metadata' in image_columns:
            updates.append('lab_metadata = ?')
            values.append(_serialize_json_object(lab_metadata))
        if measure_color is not None:
            updates.append('measure_color = ?')
            values.append(measure_color)
        if calibration_id is not _UNSET:
            updates.append('calibration_id = ?')
            values.append(calibration_id)
        if ai_crop_box is not _UNSET:
            crop_x1 = crop_y1 = crop_x2 = crop_y2 = None
            if ai_crop_box and len(ai_crop_box) == 4:
                crop_x1, crop_y1, crop_x2, crop_y2 = ai_crop_box
            updates.extend([
                'ai_crop_x1 = ?',
                'ai_crop_y1 = ?',
                'ai_crop_x2 = ?',
                'ai_crop_y2 = ?',
            ])
            values.extend([crop_x1, crop_y1, crop_x2, crop_y2])
        if ai_crop_source_size is not _UNSET:
            crop_w = crop_h = None
            if ai_crop_source_size and len(ai_crop_source_size) == 2:
                crop_w, crop_h = ai_crop_source_size
            updates.extend(['ai_crop_source_w = ?', 'ai_crop_source_h = ?'])
            values.extend([crop_w, crop_h])
        if ai_crop_is_custom is not _UNSET and 'ai_crop_is_custom' in image_columns:
            updates.append('ai_crop_is_custom = ?')
            values.append(None if ai_crop_is_custom is None else (1 if ai_crop_is_custom else 0))
        if crop_mode is not _UNSET and 'crop_mode' in image_columns:
            updates.append('crop_mode = ?')
            values.append(crop_mode)
        if gps_source is not _UNSET:
            gps_value = None if gps_source is None else (1 if gps_source else 0)
            updates.append('gps_source = ?')
            values.append(gps_value)
        if scale_bar_selection is not _UNSET:
            x1 = y1 = x2 = y2 = None
            if scale_bar_selection and len(scale_bar_selection) == 2:
                (x1, y1), (x2, y2) = scale_bar_selection
            if {"scale_bar_x1", "scale_bar_y1", "scale_bar_x2", "scale_bar_y2"}.issubset(image_columns):
                updates.extend(['scale_bar_x1 = ?', 'scale_bar_y1 = ?', 'scale_bar_x2 = ?', 'scale_bar_y2 = ?'])
                values.extend([x1, y1, x2, y2])

        if updates:
            values.append(image_id)
            cursor.execute(f'''
                UPDATE images SET {', '.join(updates)} WHERE id = ?
            ''', values)
            if observation_id:
                _touch_observation(cursor, observation_id, mark_dirty=not sync_owned)

        conn.commit()
        conn.close()

    @staticmethod
    def set_image_captured_at(image_id: int, captured_at: object) -> None:
        captured_at_text = _normalize_timestamp_text(captured_at)
        if not captured_at_text:
            return
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute("PRAGMA table_info(images)")
        image_columns = {row[1] for row in cursor.fetchall()}
        if "captured_at" not in image_columns:
            conn.close()
            return
        cursor.execute(
            '''
            UPDATE images
            SET captured_at = ?
            WHERE id = ? AND captured_at IS NULL
            ''',
            (captured_at_text, int(image_id)),
        )
        if cursor.rowcount:
            # Filling the capture time is a local child edit to push (B2).
            record_child_edits_for_images(cursor, [int(image_id)])
        conn.commit()
        conn.close()

    @staticmethod
    def reorder_images(observation_id: int, ordered_image_ids: List[int]) -> None:
        """Persist a new image order for one observation."""
        try:
            obs_id = int(observation_id)
        except (TypeError, ValueError):
            return

        normalized_ids: list[int] = []
        seen: set[int] = set()
        for value in ordered_image_ids or []:
            try:
                image_id = int(value)
            except (TypeError, ValueError):
                continue
            if image_id in seen:
                continue
            seen.add(image_id)
            normalized_ids.append(image_id)

        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            SELECT id FROM images
            WHERE observation_id = ?
            ORDER BY
                CASE WHEN sort_order IS NULL THEN 1 ELSE 0 END,
                sort_order,
                image_type,
                micro_category,
                created_at,
                id
            ''',
            (obs_id,),
        )
        existing_ids = [int(row[0]) for row in cursor.fetchall()]
        if not existing_ids:
            conn.close()
            return

        existing_set = set(existing_ids)
        ordered = [image_id for image_id in normalized_ids if image_id in existing_set]
        ordered.extend(image_id for image_id in existing_ids if image_id not in ordered)
        for index, image_id in enumerate(ordered):
            cursor.execute(
                'UPDATE images SET sort_order = ? WHERE id = ? AND observation_id = ?',
                (index, image_id, obs_id),
            )
        _touch_observation(cursor, obs_id, mark_dirty=True)
        conn.commit()
        conn.close()

    @staticmethod
    def delete_image(image_id: int, *, sync_owned: bool = False):
        """Delete an image, its measurements, thumbnails, and unshared local files.

        ``sync_owned``: the pull applying a cloud deletion; no user edit (B2)."""
        failed_paths: list[str] = []
        filepath = None
        original_filepath = None
        thumbnail_paths: list[str] = []
        shared_file_refs: dict[str, bool] = {}
        conn = get_connection()
        try:
            cursor = conn.cursor()
            image_columns = _table_columns(cursor, "images")
            observation_columns = _table_columns(cursor, "observations")
            select_columns = ["observation_id", "filepath", "original_filepath", "image_type"]
            has_image_cloud_id = "cloud_id" in image_columns
            if has_image_cloud_id:
                select_columns.append("cloud_id")
            cursor.execute(
                f'SELECT {", ".join(select_columns)} FROM images WHERE id = ?',
                (image_id,),
            )
            image_row = cursor.fetchone()
            try:
                observation_id = int(image_row[0]) if image_row and image_row[0] is not None else None
            except Exception:
                observation_id = None
            if sync_owned and observation_id and not child_write_allowed(cursor, observation_id):
                # The observation moved since the sync read it (B2): keep it.
                return failed_paths
            if image_row:
                filepath = image_row[1]
                original_filepath = image_row[2]
                image_type = image_row[3]
                cloud_id = image_row[4] if has_image_cloud_id else None
            else:
                image_type = None
                cloud_id = None

            if image_row and cloud_id and str(cloud_id).strip():
                deleted_observation_cloud_id = None
                if observation_id and "cloud_id" in observation_columns:
                    obs_row = cursor.execute(
                        "SELECT cloud_id FROM observations WHERE id = ?",
                        (observation_id,),
                    ).fetchone()
                    if obs_row:
                        deleted_observation_cloud_id = str(obs_row[0] or "").strip() or None
                _upsert_image_tombstone(
                    cursor,
                    deleted_cloud_id=str(cloud_id),
                    deleted_storage_path=filepath or original_filepath,
                    deleted_observation_cloud_id=deleted_observation_cloud_id,
                    local_observation_id=observation_id,
                    local_image_id=image_id,
                    # The user's deletion is a new removal; a pull applying a
                    # cloud deletion records the removal it observed.
                    intent="observed" if sync_owned else "local",
                    delete_synced_at=_sqlite_now_text() if sync_owned else None,
                    image_type=image_type,
                    filepath=filepath,
                    original_filepath=original_filepath,
                )

            cursor.execute('SELECT filepath FROM thumbnails WHERE image_id = ?', (image_id,))
            thumbnail_paths = [
                str(row[0] or '').strip()
                for row in cursor.fetchall()
                if str(row[0] or '').strip()
            ]

            for candidate in (filepath, original_filepath):
                if not candidate:
                    continue
                ref_row = cursor.execute(
                    '''
                    SELECT 1
                    FROM images
                    WHERE id != ?
                      AND (filepath = ? OR original_filepath = ?)
                    LIMIT 1
                    ''',
                    (image_id, candidate, candidate),
                ).fetchone()
                shared_file_refs[str(candidate)] = bool(ref_row)

            # Delete dependent rows first to satisfy foreign keys.
            cursor.execute(
                '''
                DELETE FROM spore_annotations
                WHERE image_id = ?
                ''',
                (image_id,),
            )
            cursor.execute(
                '''
                DELETE FROM spore_annotations
                WHERE measurement_id IN (
                    SELECT id FROM spore_measurements WHERE image_id = ?
                )
                ''',
                (image_id,),
            )
            cursor.execute(
                '''
                DELETE FROM spore_measurements
                WHERE image_id = ?
                ''',
                (image_id,),
            )
            cursor.execute(
                '''
                DELETE FROM thumbnails
                WHERE image_id = ?
                ''',
                (image_id,),
            )
            cursor.execute(
                '''
                DELETE FROM images
                WHERE id = ?
                ''',
                (image_id,),
            )
            if observation_id:
                _touch_observation(cursor, observation_id, mark_dirty=not sync_owned)

            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        thumbnails_root = _thumbnails_dir()
        for thumb_path in sorted(set(thumbnail_paths)):
            failed = _remove_file_under_root(thumb_path, thumbnails_root)
            if failed:
                failed_paths.append(failed)

        images_root = _images_dir()
        for candidate in (filepath, original_filepath):
            if not candidate or shared_file_refs.get(str(candidate)):
                continue
            failed = _remove_file_under_root(candidate, images_root)
            if failed:
                failed_paths.append(failed)
        for candidate in (filepath, original_filepath):
            if candidate:
                failed_paths.extend(_prune_empty_dirs(Path(candidate).parent, images_root))
        return failed_paths


class SessionLogDB:
    """Persist timestamped Live Lab / retrospective-session events."""

    @staticmethod
    def add_event(
        observation_id: int,
        session_id: str,
        event_type: str,
        *,
        session_kind: str = "live",
        attribute_name: str | None = None,
        value: str | None = None,
        metadata_json: dict | str | None = None,
        recorded_at: str | None = None,
    ) -> int:
        try:
            obs_id = int(observation_id)
        except (TypeError, ValueError):
            return 0
        session_key = str(session_id or "").strip()
        event_name = str(event_type or "").strip()
        if obs_id <= 0 or not session_key or not event_name:
            return 0

        kind = str(session_kind or "live").strip().lower()
        if kind not in {"live", "offline"}:
            kind = "live"

        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            INSERT INTO session_logs (
                observation_id,
                session_id,
                session_kind,
                event_type,
                attribute_name,
                value,
                metadata_json,
                recorded_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ''',
            (
                obs_id,
                session_key,
                kind,
                event_name,
                str(attribute_name or "").strip() or None,
                str(value or "").strip() or None,
                _serialize_json_object(metadata_json),
                str(recorded_at or "").strip() or _sqlite_now_text(),
            ),
        )
        row_id = int(cursor.lastrowid or 0)
        conn.commit()
        conn.close()
        return row_id

    @staticmethod
    def get_events(
        *,
        observation_id: int | None = None,
        session_id: str | None = None,
        session_kind: str | None = None,
        limit: int | None = None,
    ) -> List[dict]:
        clauses: list[str] = []
        values: list[object] = []
        if observation_id is not None:
            try:
                clauses.append("observation_id = ?")
                values.append(int(observation_id))
            except (TypeError, ValueError):
                return []
        session_key = str(session_id or "").strip()
        if session_key:
            clauses.append("session_id = ?")
            values.append(session_key)
        kind = str(session_kind or "").strip().lower()
        if kind:
            clauses.append("session_kind = ?")
            values.append(kind)

        sql = "SELECT * FROM session_logs"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY recorded_at ASC, id ASC"
        if limit is not None:
            try:
                sql += f" LIMIT {max(1, int(limit))}"
            except (TypeError, ValueError):
                pass

        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute(sql, values)
        rows = cursor.fetchall()
        conn.close()
        return [_hydrate_session_log_row(row) for row in rows]

    @staticmethod
    def get_latest_state(session_id: str) -> dict:
        state: dict[str, str] = {}
        for row in SessionLogDB.get_events(session_id=session_id):
            if str(row.get("event_type") or "").strip().lower() != "dropdown_change":
                continue
            attribute_name = str(row.get("attribute_name") or "").strip()
            if not attribute_name:
                continue
            state[attribute_name] = str(row.get("value") or "").strip()
        return state

    @staticmethod
    def delete_sessions_for_observation(
        observation_id: int,
        *,
        session_kind: str | None = None,
    ) -> int:
        try:
            obs_id = int(observation_id or 0)
        except (TypeError, ValueError):
            return 0
        if obs_id <= 0:
            return 0

        clauses = ["observation_id = ?"]
        values: list[object] = [obs_id]
        kind = str(session_kind or "").strip().lower()
        if kind:
            clauses.append("session_kind = ?")
            values.append(kind)

        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute(
            f"DELETE FROM session_logs WHERE {' AND '.join(clauses)}",
            values,
        )
        deleted = int(cursor.rowcount or 0)
        if deleted:
            _touch_observation(cursor, obs_id, mark_dirty=True)
        conn.commit()
        conn.close()
        return deleted


class MicroscopeSettingsChanged(ValueError):
    """The images changed between the preview the user confirmed and Apply."""


def _setting_key(value):
    """Stored settings compare without case ("dic" is "DIC")."""
    text = str(value).strip() if value is not None else ""
    return text.casefold() or None


def _objective_scale_for(objective: "ObjectiveChoice", resample_scale_factor) -> float:
    """The objective's scale for an image stored resized (as the import dialog does)."""
    scale = float(objective.scale)
    try:
        factor = float(resample_scale_factor) if resample_scale_factor is not None else None
    except (TypeError, ValueError):
        factor = None
    if factor is not None and 0 < factor < 0.999:
        scale /= factor
    return scale


class MicroscopeSettingsDB:
    """Change objective, contrast, mount or stain on many images at once (redesign plan stage 8)."""

    @staticmethod
    def _plan(cursor, image_ids, objective, fields: dict) -> tuple[list, int]:
        """(planned changes, field images skipped).

        Each planned change is the image row plus ``target_scale`` (the
        objective's scale for that image, ``None`` without a new objective).
        """
        ids = sorted({int(i) for i in image_ids})
        if not ids:
            return [], 0
        placeholders = ",".join("?" for _ in ids)
        rows = [
            dict(row) for row in cursor.execute(
                f"SELECT id, observation_id, image_type, objective_name, scale_microns_per_pixel, "
                f"calibration_id, resample_scale_factor, sync_key, {', '.join(MICROSCOPE_SETTING_COLUMNS)} "
                f"FROM images WHERE id IN ({placeholders})",
                ids,
            ).fetchall()
        ]
        skipped = sum(1 for row in rows if row["image_type"] != "microscope")
        planned = []
        for row in (row for row in rows if row["image_type"] == "microscope"):
            differs = any(_setting_key(row[column]) != _setting_key(value) for column, value in fields.items())
            row["target_scale"] = None
            if objective is not None:
                target = _objective_scale_for(objective, row["resample_scale_factor"])
                current = row["scale_microns_per_pixel"]
                row["target_scale"] = target
                differs = (
                    differs
                    or current is None
                    or not math.isclose(float(current), target, rel_tol=1e-9)
                    or row["objective_name"] != objective.key
                    or row["calibration_id"] != objective.calibration_id
                )
            if differs:
                planned.append(row)
        return planned, skipped

    @staticmethod
    def _fields(contrast, mount_medium, stain) -> dict:
        given = dict(zip(MICROSCOPE_SETTING_COLUMNS, (contrast, mount_medium, stain)))
        return {column: value for column, value in given.items() if value is not _UNSET}

    @staticmethod
    def preview(image_ids, *, objective: ObjectiveChoice | None = None, contrast=_UNSET,
                mount_medium=_UNSET, stain=_UNSET) -> MicroscopeSettingsOutcome:
        """What :meth:`apply` would change, without writing: for the confirmation.

        Counts exactly the measurements apply would rewrite.
        """
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        try:
            cursor = conn.cursor()
            fields = MicroscopeSettingsDB._fields(contrast, mount_medium, stain)
            planned, skipped = MicroscopeSettingsDB._plan(cursor, image_ids, objective, fields)
            measurements = sum(
                len(MeasurementDB._rescaled_rows(cursor, row["id"], row["scale_microns_per_pixel"], row["target_scale"]))
                for row in planned
                if row["target_scale"] is not None
            )
        finally:
            conn.close()
        return MicroscopeSettingsOutcome(tuple(row["id"] for row in planned), measurements, skipped)

    @staticmethod
    def apply(image_ids, *, objective: ObjectiveChoice | None = None, contrast=_UNSET,
              mount_medium=_UNSET, stain=_UNSET, expected: MicroscopeSettingsOutcome | None = None,
              ) -> MicroscopeSettingsOutcome:
        """Change the settings in one transaction, and log it.

        Only microscope images change. A new objective goes through the one
        rescale path (``MeasurementDB._apply_scale_changes_in``), at the
        objective's scale for each image (divided by its resize factor). Each
        changed observation is marked for sync and gets one session-log event
        (kind ``"edit"``) with each image's old and new values. With
        ``expected`` (the preview the user confirmed), nothing is written and
        :class:`MicroscopeSettingsChanged` is raised if the images changed
        since. Nothing is written if any part fails.
        """
        fields = MicroscopeSettingsDB._fields(contrast, mount_medium, stain)
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        try:
            cursor = conn.cursor()
            if conn.in_transaction:
                conn.commit()
            cursor.execute("BEGIN IMMEDIATE")
            planned, skipped = MicroscopeSettingsDB._plan(cursor, image_ids, objective, fields)
            if expected is not None:
                measurements = sum(
                    len(MeasurementDB._rescaled_rows(
                        cursor, row["id"], row["scale_microns_per_pixel"], row["target_scale"]))
                    for row in planned if row["target_scale"] is not None
                )
                now = MicroscopeSettingsOutcome(tuple(row["id"] for row in planned), measurements, skipped)
                if now != expected:
                    raise MicroscopeSettingsChanged("The images changed since the preview")
            touched: set[int] = set()
            recalculated: dict[int, int] = {}
            if objective is not None and planned:
                recalculated = MeasurementDB._apply_scale_changes_in(
                    cursor,
                    [
                        ScaleChange(row["id"], row["target_scale"], objective_name=objective.key,
                                    calibration_id=objective.calibration_id)
                        for row in planned
                    ],
                    touched,
                )
            for row in planned:
                assignments = [
                    (column, value) for column, value in fields.items()
                    if _setting_key(row[column]) != _setting_key(value)
                ]
                if assignments:
                    cursor.execute(
                        f"UPDATE images SET {', '.join(f'{c} = ?' for c, _v in assignments)} WHERE id = ?",
                        (*(v for _c, v in assignments), row["id"]),
                    )
                    if row["observation_id"] is not None:
                        touched.add(int(row["observation_id"]))
            for observation_id in touched:
                _touch_observation(cursor, observation_id, mark_dirty=True)
            MicroscopeSettingsDB._log(cursor, planned, objective, fields, recalculated)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return MicroscopeSettingsOutcome(
            tuple(row["id"] for row in planned), sum(recalculated.values()), skipped,
        )

    @staticmethod
    def _log(cursor, planned: list, objective, fields: dict, recalculated: dict) -> None:
        """One event per observation; each image by its sync key with its old and new values.

        Images are named by ``sync_key``, not the local id: an archive import
        reads ``image_id(s)`` in log metadata as references that must exist,
        and an image deleted later would make the archive unimportable.
        """
        by_observation: dict[int, list] = {}
        for row in planned:
            if row["observation_id"] is not None:
                by_observation.setdefault(int(row["observation_id"]), []).append(row)
        if not by_observation:
            return
        session_id = f"settings-{uuid.uuid4().hex}"
        now = _sqlite_now_text()
        logged = list(fields)
        if objective is not None:
            logged = ["objective_name", "scale_microns_per_pixel", "calibration_id", *logged]
        summary_values = dict(fields)
        if objective is not None:
            summary_values = {"objective_name": objective.key, **summary_values}
        summary = "; ".join(f"{column}={value}" for column, value in summary_values.items())
        for observation_id, rows in by_observation.items():
            images = []
            for row in rows:
                after = cursor.execute(
                    f"SELECT {', '.join(logged)} FROM images WHERE id = ?", (row["id"],)
                ).fetchone()
                images.append({
                    "sync_key": row["sync_key"],
                    "before": {column: row[column] for column in logged},
                    "after": {column: after[column] for column in logged},
                    "measurements_recalculated": recalculated.get(row["id"], 0),
                })
            cursor.execute(
                """
                INSERT INTO session_logs (
                    observation_id, session_id, session_kind, event_type,
                    attribute_name, value, metadata_json, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    observation_id, session_id, EDIT_SESSION_KIND, MICROSCOPE_SETTINGS_EVENT,
                    None, summary,
                    _serialize_json_object({
                        "images": images,
                        "measurements_recalculated": sum(image["measurements_recalculated"] for image in images),
                    }),
                    now,
                ),
            )


class MeasurementDB:
    """Handle spore measurement database operations"""

    @staticmethod
    def rescalable_count(image_id: int) -> int:
        """Measurements on the image that a scale change would recalculate (calibration excluded)."""
        conn = get_connection()
        try:
            row = conn.execute(
                "SELECT COUNT(*) FROM spore_measurements WHERE image_id = ? "
                "AND LOWER(COALESCE(measurement_type, '')) != 'calibration'",
                (int(image_id),),
            ).fetchone()
        finally:
            conn.close()
        return int(row[0] or 0) if row else 0

    @staticmethod
    def apply_scale_changes(changes) -> dict[int, int]:
        """Give images a new scale and recalculate their measurements, in one transaction.

        The one rescale path for a changed objective or scale (redesign plan
        stage 8). Each measurement is recomputed with
        :func:`rescaled_measurement_size`; calibration measurements are left
        alone. The image's scale (and, when given, objective and calibration)
        is written in the same transaction, and each changed observation is
        marked for sync. Returns the number of measurements updated per image.
        Nothing is written if any part fails.
        """
        changes = list(changes or [])
        if not changes:
            return {}
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        try:
            cursor = conn.cursor()
            # Hold the write lock from the first read, so a sync running at
            # the same time cannot change the rows between read and write.
            if conn.in_transaction:
                conn.commit()
            cursor.execute("BEGIN IMMEDIATE")
            touched: set[int] = set()
            updated = MeasurementDB._apply_scale_changes_in(cursor, changes, touched)
            for observation_id in touched:
                _touch_observation(cursor, observation_id, mark_dirty=True)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return updated

    @staticmethod
    def _rescaled_rows(cursor, image_id: int, old_scale, new_scale: float) -> list[tuple]:
        """(id, length_um, width_um) for each measurement a new scale would change."""
        if old_scale is not None and math.isclose(float(old_scale), float(new_scale), rel_tol=1e-9):
            return []
        result = []
        for row in cursor.execute(
            "SELECT * FROM spore_measurements WHERE image_id = ? "
            "AND LOWER(COALESCE(measurement_type, '')) != 'calibration'",
            (int(image_id),),
        ).fetchall():
            size = rescaled_measurement_size(dict(row), old_scale, new_scale)
            if size is None:
                continue
            length_um, width_um = size
            if _same_value(length_um, row["length_um"]) and _same_value(width_um, row["width_um"]):
                continue
            result.append((row["id"], length_um, width_um))
        return result

    @staticmethod
    def _apply_scale_changes_in(cursor, changes, touched: set) -> dict[int, int]:
        """``apply_scale_changes`` inside the caller's transaction (rows as ``sqlite3.Row``).

        Adds each observation it changed to ``touched``; the caller marks them.
        """
        updated: dict[int, int] = {}
        for change in changes:
            image_id = int(change.image_id)
            image = cursor.execute(
                "SELECT observation_id, scale_microns_per_pixel, objective_name, calibration_id "
                "FROM images WHERE id = ?",
                (image_id,),
            ).fetchone()
            if image is None:
                continue
            new_scale = float(change.scale)
            if not new_scale > 0:
                raise ValueError(f"Invalid scale {change.scale!r} for image {image_id}")
            old_scale = image["scale_microns_per_pixel"] if change.old_scale is _UNSET else change.old_scale
            rescaled = MeasurementDB._rescaled_rows(cursor, image_id, old_scale, new_scale)
            for measurement_id, length_um, width_um in rescaled:
                cursor.execute(
                    "UPDATE spore_measurements SET length_um = ?, width_um = ? WHERE id = ?",
                    (length_um, width_um, measurement_id),
                )
            count = len(rescaled)
            assignments: list[str] = []
            values: list = []
            current_scale = image["scale_microns_per_pixel"]
            if current_scale is None or not math.isclose(float(current_scale), new_scale, rel_tol=1e-9):
                assignments.append("scale_microns_per_pixel = ?")
                values.append(new_scale)
            if change.objective_name is not _UNSET and image["objective_name"] != change.objective_name:
                assignments.append("objective_name = ?")
                values.append(change.objective_name)
            if change.calibration_id is not _UNSET and image["calibration_id"] != change.calibration_id:
                assignments.append("calibration_id = ?")
                values.append(change.calibration_id)
            if assignments:
                cursor.execute(
                    f"UPDATE images SET {', '.join(assignments)} WHERE id = ?",
                    (*values, image_id),
                )
            updated[image_id] = count
            # Only a real change is pushed (no no-op sync writes).
            if (assignments or count) and image["observation_id"] is not None:
                touched.add(int(image["observation_id"]))
        return updated

    @staticmethod
    def add_measurement(image_id: int, length: float, width: float = None,
                       measurement_type: str = 'manual', notes: str = None,
                       points: list = None,
                       sync_key: str | None | object = MINT_SYNC_KEY) -> int:
        """Add a measurement and return its ID

        Args:
            image_id: ID of the image
            length: Length in microns
            width: Width in microns
            measurement_type: Type of measurement
            notes: Optional notes
            points: List of 4 QPointF objects [p1, p2, p3, p4]
            sync_key: Omitted mints a fresh key; an explicit value
                (None included) is stored as given.
        """
        coords = [(p.x(), p.y()) for p in points] if points else None
        conn = get_connection()
        try:
            cursor = conn.cursor()
            meas_id = MeasurementDB._insert_measurement(
                cursor,
                image_id,
                length,
                width,
                measurement_type,
                notes,
                coords,
                sync_key,
            )
            conn.commit()
        finally:
            conn.close()
        return meas_id

    @staticmethod
    def _insert_measurement(cursor, image_id: int, length: float, width: float | None,
                            measurement_type: str, notes: str | None,
                            coords: list[tuple[float, float]] | None,
                            sync_key: str | None | object = MINT_SYNC_KEY) -> int:
        """Insert one measurement on ``cursor`` and mark its observation dirty.

        ``coords`` holds 2 or 4 ``(x, y)`` pixel points, or nothing. The caller
        owns the transaction.
        """
        resolved_sync_key = _resolve_sync_key(sync_key)
        cursor.execute('SELECT observation_id FROM images WHERE id = ?', (image_id,))
        row = cursor.fetchone()
        try:
            observation_id = int(row[0]) if row and row[0] is not None else None
        except Exception:
            observation_id = None

        if coords and len(coords) == 4:
            cursor.execute('''
                INSERT INTO spore_measurements
                (image_id, length_um, width_um, measurement_type, notes,
                 p1_x, p1_y, p2_x, p2_y, p3_x, p3_y, p4_x, p4_y, sync_key)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (image_id, length, width, measurement_type, notes,
                  coords[0][0], coords[0][1],
                  coords[1][0], coords[1][1],
                  coords[2][0], coords[2][1],
                  coords[3][0], coords[3][1],
                  resolved_sync_key))
        elif coords and len(coords) == 2:
            cursor.execute('''
                INSERT INTO spore_measurements
                (image_id, length_um, width_um, measurement_type, notes,
                 p1_x, p1_y, p2_x, p2_y, sync_key)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (image_id, length, width, measurement_type, notes,
                  coords[0][0], coords[0][1],
                  coords[1][0], coords[1][1],
                  resolved_sync_key))
        else:
            cursor.execute('''
                INSERT INTO spore_measurements (image_id, length_um, width_um, measurement_type, notes, sync_key)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (image_id, length, width, measurement_type, notes, resolved_sync_key))

        meas_id = cursor.lastrowid
        if observation_id:
            _touch_observation(cursor, observation_id, mark_dirty=True)
        return meas_id

    @staticmethod
    def replace_calibration_measurement(
        image_id: int,
        scale_bar_selection,
        total_um: float,
    ) -> int | None:
        """Replace an image's scale-bar calibration measurement in one transaction.

        ``scale_bar_selection`` is ``((x1, y1), (x2, y2))`` in image pixels and
        ``total_um`` the bar's labelled length. The stored record is the bar
        itself (length ``total_um``) plus a cross tick at its midpoint, one
        tenth of the bar long (width ``total_um / 10``). Any existing
        calibration row is removed, whatever the case of its type. Returns the
        new measurement id, or ``None`` when the input cannot describe a bar.
        """
        if not image_id or not scale_bar_selection or len(scale_bar_selection) != 2:
            return None
        if total_um is None or total_um <= 0:
            return None
        (x1, y1), (x2, y2) = scale_bar_selection
        x1, y1, x2, y2 = float(x1), float(y1), float(x2), float(y2)
        dx = x2 - x1
        dy = y2 - y1
        length_px = (dx * dx + dy * dy) ** 0.5
        if length_px <= 0:
            return None
        perp_x = -dy / length_px
        perp_y = dx / length_px
        half_tick_px = length_px / 20.0
        mx = (x1 + x2) / 2
        my = (y1 + y2) / 2
        coords = [
            (x1, y1),
            (x2, y2),
            (mx - perp_x * half_tick_px, my - perp_y * half_tick_px),
            (mx + perp_x * half_tick_px, my + perp_y * half_tick_px),
        ]
        total_um = float(total_um)

        conn = get_connection()
        try:
            cursor = conn.cursor()
            cursor.execute("BEGIN IMMEDIATE")
            replaced = [row[0] for row in cursor.execute(
                "SELECT id FROM spore_measurements "
                "WHERE image_id = ? AND COALESCE(LOWER(measurement_type), '') = 'calibration'",
                (image_id,),
            ).fetchall()]
            queue_measurement_deletions(cursor, replaced)
            cursor.executemany("DELETE FROM spore_measurements WHERE id = ?", [(row_id,) for row_id in replaced])
            meas_id = MeasurementDB._insert_measurement(
                cursor,
                image_id,
                total_um,
                total_um / 10.0,
                "calibration",
                f"Scale bar: {total_um:.1f} µm",
                coords,
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return meas_id

    @staticmethod
    def scale_measurement_points(image_id: int, factor: float) -> None:
        """Scale an image's measurement geometry after the image is resampled.

        Multiplies the stored point columns and any multiline path (kept as
        JSON in ``notes``) by ``factor``. Lengths in µm are unchanged.
        """
        if not image_id or not factor or factor <= 0:
            return
        f = float(factor)
        MeasurementDB._transform_measurement_geometry(image_id, lambda x: x * f, lambda y: y * f)

    @staticmethod
    def translate_measurement_points(image_id: int, offset_x: float, offset_y: float) -> None:
        """Shift an image's measurement geometry after the image is cropped.

        Subtracts the crop origin from the stored point columns and any
        multiline path (kept as JSON in ``notes``).
        """
        if not image_id or (not offset_x and not offset_y):
            return
        ox = float(offset_x or 0.0)
        oy = float(offset_y or 0.0)
        MeasurementDB._transform_measurement_geometry(image_id, lambda x: x - ox, lambda y: y - oy)

    @staticmethod
    def _transform_measurement_geometry(image_id: int, fx, fy) -> None:
        """Apply per-axis ``fx`` / ``fy`` to every stored coordinate of an image's measurements."""
        conn = get_connection()
        try:
            cursor = conn.cursor()
            # Take the write lock before reading, so a concurrent write cannot
            # land between the read and the rewrite and be overwritten.
            cursor.execute("BEGIN IMMEDIATE")
            cursor.execute(
                "SELECT id, notes, p1_x, p1_y, p2_x, p2_y, p3_x, p3_y, p4_x, p4_y "
                "FROM spore_measurements WHERE image_id = ?",
                (image_id,),
            )
            for row in cursor.fetchall():
                measurement_id, notes = row[0], row[1]
                coords = list(row[2:])
                for i, value in enumerate(coords):
                    if value is not None:
                        coords[i] = (fx if i % 2 == 0 else fy)(float(value))
                new_notes = _transform_multiline_notes(notes, fx, fy)
                cursor.execute(
                    "UPDATE spore_measurements SET p1_x = ?, p1_y = ?, p2_x = ?, p2_y = ?, "
                    "p3_x = ?, p3_y = ?, p4_x = ?, p4_y = ?, notes = ? WHERE id = ?",
                    (*coords, new_notes, measurement_id),
                )
            # The crop or resample is the user's child edit (B2).
            record_child_edits_for_images(cursor, [image_id])
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def get_measurement_length(measurement_id: int) -> float | None:
        conn = get_connection()
        try:
            row = conn.execute(
                "SELECT length_um FROM spore_measurements WHERE id = ?", (measurement_id,)
            ).fetchone()
        finally:
            conn.close()
        return float(row[0]) if row and row[0] is not None else None

    @staticmethod
    def has_rescalable_measurements(measurements: list[dict] | None) -> bool:
        """True when ``rescale_image_measurements`` would change any of these rows."""
        return any(
            m.get("length_um") is not None
            and str(m.get("measurement_type") or "").strip().lower() != "calibration"
            for m in (measurements or [])
        )

    @staticmethod
    def rescale_image_measurements(
        image_id: int,
        old_scale: float | None,
        new_scale: float | None,
    ) -> int:
        """Rescale an image's measurements to ``new_scale`` µm/px and store that scale.

        The image's stored ``scale_microns_per_pixel`` is the scale its
        measurements were computed at, so it is the denominator; ``old_scale``
        is used only when the image has no stored scale. Using the caller's
        cached scale instead would rescale twice after another window already
        rescaled the image.

        Lengths and widths are multiplied by the ratio; notes (which hold Q
        values and multiline paths) and the scale-bar calibration record are
        left alone. The new scale is stored in the same transaction, and the
        observation is marked dirty only when a value changed. Returns the
        number of measurements rescaled.
        """
        if not image_id or not new_scale or new_scale <= 0:
            return 0
        new_scale = float(new_scale)
        conn = get_connection()
        try:
            cursor = conn.cursor()
            # The stored scale is the denominator; hold the write lock while
            # reading it so nothing changes it before the rescale is written.
            cursor.execute("BEGIN IMMEDIATE")
            cursor.execute(
                "SELECT observation_id, scale_microns_per_pixel FROM images WHERE id = ?",
                (image_id,),
            )
            row = cursor.fetchone()
            if not row:
                return 0
            observation_id, stored_scale = row[0], row[1]
            base_scale = stored_scale if stored_scale and stored_scale > 0 else old_scale
            if not base_scale or base_scale <= 0:
                return 0
            ratio = new_scale / float(base_scale)
            updated = 0
            if abs(ratio - 1.0) >= 1e-9:
                updated = _rescale_measurements_on_cursor(cursor, image_id, ratio)
            scale_changed = stored_scale is None or abs(float(stored_scale) - new_scale) >= 1e-12
            if scale_changed:
                cursor.execute(
                    "UPDATE images SET scale_microns_per_pixel = ? WHERE id = ?",
                    (new_scale, image_id),
                )
            if (updated or scale_changed) and observation_id is not None:
                _touch_observation(cursor, int(observation_id), mark_dirty=True)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return updated
    
    @staticmethod
    def get_measurements_for_image(image_id: int) -> List[dict]:
        """Get all measurements for an image"""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT * FROM spore_measurements 
            WHERE image_id = ?
            ORDER BY measured_at
        ''', (image_id,))
        
        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def get_measurements_for_observation(observation_id: int) -> List[dict]:
        """Get all measurements for all images in an observation"""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('''
            SELECT m.*, i.filepath AS image_filepath
            FROM spore_measurements m
            JOIN images i ON m.image_id = i.id
            WHERE i.observation_id = ?
            ORDER BY m.measured_at
        ''', (observation_id,))

        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def get_measurements_for_species(
        genus: str,
        species: str,
        source_type: str | None = None,
        measurement_category: str | None = None,
        exclude_observation_id: int | None = None,
    ) -> List[dict]:
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        where = [
            "o.genus = ?",
            "o.species = ?",
            "m.length_um IS NOT NULL",
            "m.width_um IS NOT NULL",
        ]
        params = [genus, species]
        if source_type:
            where.append("o.source_type = ?")
            params.append(source_type)
        if measurement_category:
            category = str(measurement_category).lower()
            if category in ("spore", "spores"):
                where.append(
                    "(m.measurement_type IS NULL OR m.measurement_type = '' "
                    "OR LOWER(m.measurement_type) IN ('manual', 'spore', 'spores'))"
                )
            else:
                where.append("LOWER(m.measurement_type) = ?")
                params.append(category)
        if exclude_observation_id:
            where.append("o.id != ?")
            params.append(exclude_observation_id)

        cursor.execute(
            f'''
            SELECT m.length_um, m.width_um, o.id as observation_id
            FROM spore_measurements m
            JOIN images i ON m.image_id = i.id
            JOIN observations o ON i.observation_id = o.id
            WHERE {' AND '.join(where)}
            ''',
            tuple(params),
        )
        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def get_statistics_for_observation(observation_id: int, measurement_category: str = 'spores') -> dict:
        """Calculate statistics for measurements of an observation."""
        return MeasurementDB.statistics_from_measurements(
            MeasurementDB.get_measurements_for_observation(observation_id), measurement_category)

    @staticmethod
    def shared_spore_measurements(cursor, observation_id: int) -> List[dict]:
        """The observation's measurements the statistics text may count:
        none kept only on this device, nor any of a photo kept here (owner
        decision 2026-12-23 A)."""
        result = cursor.execute(
            "SELECT m.* FROM spore_measurements m JOIN images i ON i.id = m.image_id WHERE i.observation_id = ?",
            (int(observation_id),))
        names = [column[0] for column in result.description]
        rows = [dict(zip(names, row)) for row in result.fetchall()]
        measurements, photos = kept_local_ids(cursor, "measurement"), kept_local_ids(cursor, "photo")
        return [row for row in rows if row["id"] not in measurements and row["image_id"] not in photos]

    @staticmethod
    def shared_spore_statistics(observation_id: int) -> dict:
        """The statistics published as text (:meth:`shared_spore_measurements`)."""
        conn = get_connection()
        try:
            rows = MeasurementDB.shared_spore_measurements(conn.cursor(), observation_id)
        finally:
            conn.close()
        return MeasurementDB.statistics_from_measurements(rows, 'spores')

    @staticmethod
    def shared_spore_statistics_text(cursor, observation_id: int) -> str | None:
        """The observation's statistics text as it should be now, under the
        label (a language) the stored one has."""
        stored = cursor.execute("SELECT spore_statistics FROM observations WHERE id = ?",
                                (int(observation_id),)).fetchone()
        return MeasurementDB.format_spore_statistics(
            MeasurementDB.shared_spore_measurements(cursor, observation_id),
            label=MeasurementDB._statistics_label(stored and stored[0]))

    @staticmethod
    def _statistics_label(stored) -> str:
        label = re.match(r"[^\W\d_]+:", str(stored or ""))
        return label.group() if label else "Spores:"

    @staticmethod
    def outgoing_spore_statistics(cursor, observation_id: int) -> str | None:
        """The statistics text that may leave this device now: the stored
        one, unless a spore kept only here counts in the observation's
        statistics; then the text without it. One statement, so the text, the
        rows and the choices are of one moment."""
        result = cursor.execute(
            "SELECT o.spore_statistics AS stored_text, "
            "(TRIM(COALESCE(m.cloud_id, '')) = '' AND m.id IN (SELECT measurement_id FROM sync_kept_local_measurements)) "
            "OR (TRIM(COALESCE(i.cloud_id, '')) = '' AND i.id IN (SELECT image_id FROM sync_kept_local_photos)) "
            "AS kept_here, m.* FROM observations o "
            "LEFT JOIN images i ON i.observation_id = o.id LEFT JOIN spore_measurements m ON m.image_id = i.id "
            "WHERE o.id = ?", (int(observation_id),))
        names = [column[0] for column in result.description]
        rows = [dict(zip(names, row)) for row in result.fetchall()]
        stored = rows[0]["stored_text"] if rows else None
        rows = [row for row in rows if row["id"] is not None]
        label = MeasurementDB._statistics_label(stored)
        shared = MeasurementDB.format_spore_statistics([row for row in rows if not row["kept_here"]], label=label)
        return (stored or None) if shared == MeasurementDB.format_spore_statistics(rows, label=label) else shared

    @staticmethod
    def refresh_kept_spore_statistics() -> list[int]:
        """Rewrite the statistics text of every observation holding a
        measurement kept only on this device whose text still counts it (a
        choice made before the text left them out, or a kept photo moved
        here). Recorded as this device's edit of that unit. Returns the
        observations changed."""
        conn = get_connection()
        try:
            cursor = conn.cursor()
            if not kept_local_ids(cursor, "measurement") and not kept_local_ids(cursor, "photo"):
                return []
            stored = {row[0]: row[1] for row in cursor.execute(
                "SELECT id, spore_statistics FROM observations WHERE COALESCE(spore_statistics, '') <> '' AND id IN ("
                "SELECT i.observation_id FROM images i JOIN spore_measurements m ON m.image_id = i.id "
                "WHERE m.id IN (SELECT measurement_id FROM sync_kept_local_measurements) "
                "OR i.id IN (SELECT image_id FROM sync_kept_local_photos))").fetchall()}
            wanted = {observation_id: MeasurementDB.outgoing_spore_statistics(cursor, observation_id)
                      for observation_id in stored}
        finally:
            conn.close()
        changed = sorted(key for key in stored if stored[key] != wanted[key])
        for observation_id in changed:
            ObservationDB.update_spore_statistics(observation_id, wanted[observation_id])
        return changed

    @staticmethod
    def format_spore_statistics(measurements, *, label: str = "Spores:") -> str | None:
        """The observation's spore statistics text from these measurement
        rows (``None`` without spore measurements)."""
        stats = MeasurementDB.statistics_from_measurements(list(measurements or []), 'spores')
        if not stats:
            return None
        text = (
            f"{label} ({stats['length_min']:.1f}-){stats['length_p5']:.1f}-"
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

    @staticmethod
    def statistics_from_measurements(measurements, measurement_category: str = 'spores') -> dict:
        """Statistics of these measurement rows (one category)."""
        if measurement_category:
            category = measurement_category.lower()
            if category in ('spore', 'spores'):
                measurements = [
                    m for m in measurements
                    if (m.get('measurement_type') in (None, '', 'manual', 'spore', 'spores'))
                ]
            else:
                measurements = [
                    m for m in measurements
                    if (m.get('measurement_type') or '').lower() == category
                ]

        if not measurements:
            return {}

        lengths = [m['length_um'] for m in measurements]
        widths = [m['width_um'] for m in measurements if m['width_um']]

        import numpy as np

        stats = {
            'count': len(lengths),
            'length_mean': np.mean(lengths),
            'length_std': np.std(lengths),
            'length_min': np.min(lengths),
            'length_max': np.max(lengths),
            'length_p5': np.percentile(lengths, 5),
            'length_p95': np.percentile(lengths, 95),
        }

        if widths:
            ratios = [l/w for l, w in zip(lengths, widths) if w > 0]
            stats.update({
                'width_mean': np.mean(widths),
                'width_std': np.std(widths),
                'width_min': np.min(widths),
                'width_max': np.max(widths),
                'width_p5': np.percentile(widths, 5),
                'width_p95': np.percentile(widths, 95),
                'ratio_mean': np.mean(ratios),
                'ratio_min': np.min(ratios),
                'ratio_max': np.max(ratios),
                'ratio_p5': np.percentile(ratios, 5),
                'ratio_p95': np.percentile(ratios, 95),
            })

        return stats

    @staticmethod
    def get_measurement_types_for_observation(observation_id: int) -> List[str]:
        """Get distinct measurement types for an observation"""
        conn = get_connection()
        cursor = conn.cursor()

        cursor.execute('''
            SELECT DISTINCT m.measurement_type
            FROM spore_measurements m
            JOIN images i ON m.image_id = i.id
            WHERE i.observation_id = ?
            ORDER BY m.measurement_type
        ''', (observation_id,))

        rows = cursor.fetchall()
        conn.close()
        return [row[0] for row in rows]
    
    @staticmethod
    def get_statistics_for_image(image_id: int, measurement_category: str = 'spores') -> dict:
        """Calculate statistics for measurements of an image"""
        measurements = MeasurementDB.get_measurements_for_image(image_id)

        if measurement_category:
            category = measurement_category.lower()
            if category in ('spore', 'spores'):
                measurements = [
                    m for m in measurements
                    if (m.get('measurement_type') in (None, '', 'manual', 'spore', 'spores'))
                ]
            else:
                measurements = [
                    m for m in measurements
                    if (m.get('measurement_type') or '').lower() == category
                ]

        if not measurements:
            return {}

        lengths = [m['length_um'] for m in measurements]
        widths = [m['width_um'] for m in measurements if m['width_um']]

        import numpy as np

        stats = {
            'count': len(lengths),
            'length_mean': np.mean(lengths),
            'length_std': np.std(lengths),
            'length_min': np.min(lengths),
            'length_max': np.max(lengths),
            'length_p5': np.percentile(lengths, 5),
            'length_p95': np.percentile(lengths, 95),
        }

        if widths:
            ratios = [l/w for l, w in zip(lengths, widths) if w > 0]
            stats.update({
                'width_mean': np.mean(widths),
                'width_std': np.std(widths),
                'width_min': np.min(widths),
                'width_max': np.max(widths),
                'width_p5': np.percentile(widths, 5),
                'width_p95': np.percentile(widths, 95),
                'ratio_mean': np.mean(ratios),
                'ratio_min': np.min(ratios),
                'ratio_max': np.max(ratios),
                'ratio_p5': np.percentile(ratios, 5),
                'ratio_p95': np.percentile(ratios, 95),
            })

        return stats

    @staticmethod
    def delete_measurement(measurement_id: int):
        """Delete a measurement by ID"""
        conn = get_connection()
        cursor = conn.cursor()
        try:
            cursor.execute("BEGIN")
            cursor.execute(
                '''
                SELECT i.observation_id
                FROM spore_measurements m
                JOIN images i ON i.id = m.image_id
                WHERE m.id = ?
                LIMIT 1
                ''',
                (measurement_id,),
            )
            row = cursor.fetchone()
            try:
                observation_id = int(row[0]) if row and row[0] is not None else None
            except Exception:
                observation_id = None
            # The user's own deletion: its cloud copy goes with the next sync.
            queue_measurement_deletions(cursor, [measurement_id])
            cursor.execute(
                'DELETE FROM spore_annotations WHERE measurement_id = ?',
                (measurement_id,)
            )
            cursor.execute(
                'DELETE FROM spore_measurements WHERE id = ?',
                (measurement_id,)
            )
            if observation_id:
                _touch_observation(cursor, observation_id, mark_dirty=True)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


class ReferenceDB:
    """Handle reference spore size values."""

    @staticmethod
    def get_reference(
        genus: str,
        species: str,
        source: str = None,
        mount_medium: str = None,
        stain: str = None,
    ) -> Optional[dict]:
        conn = get_reference_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        if source and mount_medium is not None and stain is not None:
            cursor.execute('''
                SELECT * FROM reference_values
                WHERE genus = ? AND species = ? AND source = ? AND mount_medium = ? AND stain = ?
                ORDER BY updated_at DESC
                LIMIT 1
            ''', (genus, species, source, mount_medium, stain))
        elif source and mount_medium is not None:
            cursor.execute('''
                SELECT * FROM reference_values
                WHERE genus = ? AND species = ? AND source = ? AND mount_medium = ?
                ORDER BY updated_at DESC
                LIMIT 1
            ''', (genus, species, source, mount_medium))
        elif source and stain is not None:
            cursor.execute('''
                SELECT * FROM reference_values
                WHERE genus = ? AND species = ? AND source = ? AND stain = ?
                ORDER BY updated_at DESC
                LIMIT 1
            ''', (genus, species, source, stain))
        elif source:
            cursor.execute('''
                SELECT * FROM reference_values
                WHERE genus = ? AND species = ? AND source = ?
                ORDER BY updated_at DESC
                LIMIT 1
            ''', (genus, species, source))
        else:
            cursor.execute('''
                SELECT * FROM reference_values
                WHERE genus = ? AND species = ?
                ORDER BY updated_at DESC
                LIMIT 1
            ''', (genus, species))
        row = cursor.fetchone()
        conn.close()
        if not row:
            return None
        data = dict(row)
        if "metadata_json" in data:
            data["metadata_json"] = _normalize_reference_metadata(data.get("metadata_json"))
        return data

    @staticmethod
    def set_reference(values: dict):
        conn = get_reference_connection()
        cursor = conn.cursor()
        metadata = _normalize_reference_metadata(values.get("metadata_json"))
        if values.get("source_type") and "source_type" not in metadata:
            metadata["source_type"] = values.get("source_type")
        if metadata and "imported_at" not in metadata:
            metadata["imported_at"] = datetime.now().isoformat(timespec="seconds")
        metadata_json = json.dumps(metadata, ensure_ascii=False, sort_keys=True) if metadata else None

        cursor.execute('''
            DELETE FROM reference_values
            WHERE genus = ? AND species = ?
              AND (source = ? OR (? IS NULL AND source IS NULL))
              AND (mount_medium = ? OR (? IS NULL AND mount_medium IS NULL))
              AND (stain = ? OR (? IS NULL AND stain IS NULL))
        ''', (
            values.get("genus"),
            values.get("species"),
            values.get("source"),
            values.get("source"),
            values.get("mount_medium"),
            values.get("mount_medium"),
            values.get("stain"),
            values.get("stain"),
        ))

        # NOTE: q_p05 / q_p95 are local-only at present. Cloud reference sync
        # (ui/cloud_reference_dialog.py) and the landing page still expose
        # only q_min / q_p50 / q_max for Q. Propagating the typical Q range
        # upstream requires a separate Supabase schema migration and a sync-
        # payload update — out of scope for this UI polish pass.
        cursor.execute('''
            INSERT INTO reference_values (
                genus, species, source, mount_medium, stain,
                plot_color,
                parmasto_length_mean, parmasto_width_mean, parmasto_q_mean,
                parmasto_v_sp_length, parmasto_v_sp_width, parmasto_v_sp_q,
                parmasto_v_ind_length, parmasto_v_ind_width, parmasto_v_ind_q,
                length_min, length_p05, length_p50, length_p95, length_max, length_avg,
                width_min, width_p05, width_p50, width_p95, width_max, width_avg,
                q_min, q_p05, q_p50, q_p95, q_max, q_avg,
                metadata_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            values.get("genus"),
            values.get("species"),
            values.get("source"),
            values.get("mount_medium"),
            values.get("stain"),
            values.get("plot_color"),
            values.get("parmasto_length_mean"),
            values.get("parmasto_width_mean"),
            values.get("parmasto_q_mean"),
            values.get("parmasto_v_sp_length"),
            values.get("parmasto_v_sp_width"),
            values.get("parmasto_v_sp_q"),
            values.get("parmasto_v_ind_length"),
            values.get("parmasto_v_ind_width"),
            values.get("parmasto_v_ind_q"),
            values.get("length_min"),
            values.get("length_p05"),
            values.get("length_p50"),
            values.get("length_p95"),
            values.get("length_max"),
            values.get("length_avg"),
            values.get("width_min"),
            values.get("width_p05"),
            values.get("width_p50"),
            values.get("width_p95"),
            values.get("width_max"),
            values.get("width_avg"),
            values.get("q_min"),
            values.get("q_p05"),
            values.get("q_p50"),
            values.get("q_p95"),
            values.get("q_max"),
            values.get("q_avg"),
            metadata_json,
        ))

        legacy_id = cursor.lastrowid
        conn.commit()
        conn.close()
        return int(legacy_id) if legacy_id else None

    @staticmethod
    def delete_reference(
        genus: str,
        species: str,
        source: str = None,
        mount_medium: str = None,
        stain: str = None,
    ) -> None:
        conn = get_reference_connection()
        cursor = conn.cursor()
        cursor.execute(
            '''
            DELETE FROM reference_values
            WHERE genus = ? AND species = ?
              AND (source = ? OR (? IS NULL AND source IS NULL))
              AND (mount_medium = ? OR (? IS NULL AND mount_medium IS NULL))
              AND (stain = ? OR (? IS NULL AND stain IS NULL))
            ''',
            (
                genus,
                species,
                source,
                source,
                mount_medium,
                mount_medium,
                stain,
                stain,
            ),
        )
        conn.commit()
        conn.close()

    @staticmethod
    def list_genera(prefix: str = "") -> List[str]:
        conn = get_reference_connection()
        cursor = conn.cursor()
        if prefix:
            cursor.execute('''
                SELECT DISTINCT genus FROM reference_values
                WHERE genus LIKE ?
                ORDER BY genus
            ''', (f"{prefix}%",))
        else:
            cursor.execute('''
                SELECT DISTINCT genus FROM reference_values
                ORDER BY genus
            ''')
        rows = cursor.fetchall()
        conn.close()
        return [row[0] for row in rows if row and row[0]]

    @staticmethod
    def list_species(genus: str, prefix: str = "") -> List[str]:
        conn = get_reference_connection()
        cursor = conn.cursor()
        if prefix:
            cursor.execute('''
                SELECT DISTINCT species FROM reference_values
                WHERE genus = ? AND species LIKE ?
                ORDER BY species
            ''', (genus, f"{prefix}%"))
        else:
            cursor.execute('''
                SELECT DISTINCT species FROM reference_values
                WHERE genus = ?
                ORDER BY species
            ''', (genus,))
        rows = cursor.fetchall()
        conn.close()
        return [row[0] for row in rows if row and row[0]]

    @staticmethod
    def list_sources(genus: str, species: str, prefix: str = "") -> List[str]:
        conn = get_reference_connection()
        cursor = conn.cursor()
        if prefix:
            cursor.execute('''
                SELECT DISTINCT source FROM reference_values
                WHERE genus = ? AND species = ? AND source LIKE ?
                ORDER BY source
            ''', (genus, species, f"{prefix}%"))
        else:
            cursor.execute('''
                SELECT DISTINCT source FROM reference_values
                WHERE genus = ? AND species = ?
                ORDER BY source
            ''', (genus, species))
        rows = cursor.fetchall()
        conn.close()
        return [row[0] for row in rows if row and row[0]]


class SpeciesDataAvailability:
    """Cache and query data availability for species."""

    DATA_POINT_EMOJI = "🔹"
    MINMAX_EMOJI = "📏"

    def __init__(self):
        self._cache = None
        self._last_update = None

    def _build_cache(self) -> dict:
        cache: dict[tuple[str, str], dict] = {}

        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute('''
            SELECT 
                o.id as obs_id,
                o.genus, 
                o.species,
                o.source_type,
                COUNT(DISTINCT sm.id) as measurement_count
            FROM observations o
            JOIN images i ON i.observation_id = o.id
            JOIN spore_measurements sm ON sm.image_id = i.id
            WHERE o.genus IS NOT NULL 
              AND o.species IS NOT NULL
              AND sm.length_um IS NOT NULL
              AND (
                    sm.measurement_type IS NULL
                    OR sm.measurement_type = ''
                    OR LOWER(sm.measurement_type) IN ('manual', 'spore', 'spores')
                  )
            GROUP BY o.id, o.genus, o.species, o.source_type
        ''')

        for row in cursor.fetchall():
            key = (row["genus"], row["species"])
            if key not in cache:
                cache[key] = {
                    "has_personal_points": False,
                    "has_shared_points": False,
                    "has_published_points": False,
                    "has_reference_minmax": False,
                    "personal_count": 0,
                    "shared_count": 0,
                    "published_count": 0,
                    "reference_count": 0,
                    "measurement_count": 0,
                    "obs_ids_by_source": {"personal": set(), "shared": set(), "published": set()},
                }

            source_type = row["source_type"] or "personal"
            if source_type not in ("personal", "shared", "published"):
                source_type = "personal"
            obs_id = row["obs_id"]
            cache[key]["obs_ids_by_source"][source_type].add(obs_id)
            cache[key]["measurement_count"] += row["measurement_count"] or 0

        for info in cache.values():
            info["personal_count"] = len(info["obs_ids_by_source"]["personal"])
            info["shared_count"] = len(info["obs_ids_by_source"]["shared"])
            info["published_count"] = len(info["obs_ids_by_source"]["published"])
            info["has_personal_points"] = info["personal_count"] > 0
            info["has_shared_points"] = info["shared_count"] > 0
            info["has_published_points"] = info["published_count"] > 0

        conn.close()

        ref_conn = get_reference_connection()
        ref_conn.row_factory = sqlite3.Row
        ref_cursor = ref_conn.cursor()
        ref_cursor.execute('''
            SELECT 
                genus, 
                species,
                COUNT(*) as ref_count
            FROM reference_values
            WHERE length_min IS NOT NULL 
               OR length_max IS NOT NULL
               OR length_p05 IS NOT NULL
               OR length_p50 IS NOT NULL
               OR length_p95 IS NOT NULL
               OR length_avg IS NOT NULL
               OR width_min IS NOT NULL
               OR width_max IS NOT NULL
               OR width_p05 IS NOT NULL
               OR width_p50 IS NOT NULL
               OR width_p95 IS NOT NULL
               OR width_avg IS NOT NULL
               OR q_min IS NOT NULL
               OR q_p50 IS NOT NULL
               OR q_max IS NOT NULL
               OR q_avg IS NOT NULL
               OR parmasto_length_mean IS NOT NULL
               OR parmasto_width_mean IS NOT NULL
               OR parmasto_q_mean IS NOT NULL
               OR parmasto_v_sp_length IS NOT NULL
               OR parmasto_v_sp_width IS NOT NULL
               OR parmasto_v_sp_q IS NOT NULL
               OR parmasto_v_ind_length IS NOT NULL
               OR parmasto_v_ind_width IS NOT NULL
               OR parmasto_v_ind_q IS NOT NULL
            GROUP BY genus, species
        ''')

        for row in ref_cursor.fetchall():
            key = (row["genus"], row["species"])
            if key not in cache:
                cache[key] = {
                    "has_personal_points": False,
                    "has_shared_points": False,
                    "has_published_points": False,
                    "has_reference_minmax": False,
                    "personal_count": 0,
                    "shared_count": 0,
                    "published_count": 0,
                    "reference_count": 0,
                    "measurement_count": 0,
                    "obs_ids_by_source": {"personal": set(), "shared": set(), "published": set()},
                }
            cache[key]["has_reference_minmax"] = True
            cache[key]["reference_count"] = row["ref_count"]

        ref_conn.close()
        return cache

    def get_cache(self, force_refresh: bool = False) -> dict:
        if force_refresh or self._cache is None:
            self._cache = self._build_cache()
            self._last_update = datetime.now()
        return self._cache

    def _apply_observation_exclusion(self, info: dict, exclude_observation_id: int | None) -> dict:
        if not exclude_observation_id:
            return info
        adjusted = dict(info)
        by_source = info.get("obs_ids_by_source") or {}
        personal_ids = by_source.get("personal", set())
        shared_ids = by_source.get("shared", set())
        published_ids = by_source.get("published", set())
        personal_count = len([obs_id for obs_id in personal_ids if obs_id != exclude_observation_id])
        shared_count = len([obs_id for obs_id in shared_ids if obs_id != exclude_observation_id])
        published_count = len([obs_id for obs_id in published_ids if obs_id != exclude_observation_id])
        adjusted["personal_count"] = personal_count
        adjusted["shared_count"] = shared_count
        adjusted["published_count"] = published_count
        adjusted["has_personal_points"] = personal_count > 0
        adjusted["has_shared_points"] = shared_count > 0
        adjusted["has_published_points"] = published_count > 0
        return adjusted

    def get_species_display_name(
        self,
        genus: str,
        species: str,
        exclude_observation_id: int | None = None,
    ) -> tuple[str, bool]:
        cache = self.get_cache()
        key = (genus, species)
        info = cache.get(
            key,
            {
                "has_personal_points": False,
                "has_shared_points": False,
                "has_published_points": False,
                "has_reference_minmax": False,
                "obs_ids_by_source": {"personal": set(), "shared": set(), "published": set()},
                "personal_count": 0,
                "shared_count": 0,
                "published_count": 0,
            },
        )
        info = self._apply_observation_exclusion(info, exclude_observation_id)

        emojis = []
        has_any_data = False

        if (
            info.get("has_personal_points")
            or info.get("has_shared_points")
            or info.get("has_published_points")
        ):
            emojis.append(self.DATA_POINT_EMOJI)
            has_any_data = True

        if info.get("has_reference_minmax"):
            emojis.append(self.MINMAX_EMOJI)
            has_any_data = True

        emoji_str = " ".join(emojis)
        display = f"{genus} {species} {emoji_str}".strip()
        return display, has_any_data

    def get_detailed_info(
        self,
        genus: str,
        species: str,
        exclude_observation_id: int | None = None,
    ) -> dict:
        cache = self.get_cache()
        info = cache.get((genus, species), {})
        return self._apply_observation_exclusion(info, exclude_observation_id)


class SettingsDB:
    """Store simple key/value settings."""

    @staticmethod
    def get_setting(key: str, default: str = None) -> str:
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        try:
            cursor = conn.cursor()
            try:
                cursor.execute('SELECT value FROM settings WHERE key = ?', (key,))
            except sqlite3.OperationalError as exc:
                # Fresh isolated profiles may read settings before init_database()
                # has created the settings table.
                if "no such table" in str(exc).lower():
                    return default
                raise
            row = cursor.fetchone()
            return row['value'] if row else default
        finally:
            conn.close()

    @staticmethod
    def set_setting(key: str, value: str) -> None:
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO settings (key, value)
            VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
        ''', (key, value))
        conn.commit()
        conn.close()

    @staticmethod
    def get_list_setting(key: str, default: list) -> list:
        raw = SettingsDB.get_setting(key)
        if not raw:
            return default
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return default
        return data if isinstance(data, list) else default

    @staticmethod
    def set_list_setting(key: str, values: list) -> None:
        SettingsDB.set_setting(key, json.dumps(values))

    @staticmethod
    def get_profile() -> dict:
        return {
            "name": SettingsDB.get_setting("profile_name", ""),
            "email": SettingsDB.get_setting("profile_email", ""),
            "bio": SettingsDB.get_setting("profile_bio", ""),
            "username": SettingsDB.get_setting("profile_username", ""),
            "avatar_url": SettingsDB.get_setting("profile_avatar_url", ""),
        }

    @staticmethod
    def set_profile(
        name: str,
        email: str,
        bio: str = "",
        username: str = "",
        avatar_url: str = "",
    ) -> None:
        SettingsDB.set_setting("profile_name", name or "")
        SettingsDB.set_setting("profile_email", email or "")
        SettingsDB.set_setting("profile_bio", bio or "")
        SettingsDB.set_setting("profile_username", username or "")
        SettingsDB.set_setting("profile_avatar_url", avatar_url or "")


class CalibrationDB:
    """Handle calibration database operations for microscope objectives."""

    @staticmethod
    def _estimate_calibration_megapixels(cal: dict) -> float | None:
        if not cal:
            return None
        values: list[float] = []

        def _add_from_path(path: str | None) -> None:
            if not path:
                return
            try:
                from PIL import Image
            except Exception:
                return
            try:
                with Image.open(path) as img:
                    if img.width > 0 and img.height > 0:
                        values.append((img.width * img.height) / 1_000_000.0)
            except Exception:
                return

        measurements_json = cal.get("measurements_json")
        if measurements_json:
            try:
                loaded = json.loads(measurements_json)
            except Exception:
                loaded = None
            if isinstance(loaded, dict):
                for info in loaded.get("images") or []:
                    crop_source = info.get("crop_source_size")
                    if crop_source and len(crop_source) == 2:
                        try:
                            source_w = float(crop_source[0])
                            source_h = float(crop_source[1])
                        except (TypeError, ValueError):
                            source_w = source_h = 0
                        if source_w > 0 and source_h > 0:
                            values.append((source_w * source_h) / 1_000_000.0)
                            continue
                    _add_from_path(info.get("path"))
        if not values:
            _add_from_path(cal.get("image_filepath"))
        if values:
            return float(sum(values) / len(values))
        return None

    @staticmethod
    def backfill_megapixels(diff_threshold: float = 0.01, force: bool = False) -> int:
        """Backfill calibration megapixels using full image sizes."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        cursor.execute("SELECT id, megapixels, measurements_json, image_filepath FROM calibrations")
        rows = cursor.fetchall()
        updated = 0
        for row in rows:
            cal = dict(row)
            estimate = CalibrationDB._estimate_calibration_megapixels(cal)
            if not estimate:
                continue
            mp_value = cal.get("megapixels")
            if isinstance(mp_value, (int, float)) and mp_value > 0:
                diff_ratio = abs(float(mp_value) - float(estimate)) / max(1e-6, float(estimate))
                if not force and diff_ratio <= diff_threshold:
                    continue
            cursor.execute(
                "UPDATE calibrations SET megapixels = ? WHERE id = ?",
                (float(estimate), cal.get("id")),
            )
            updated += 1
        conn.commit()
        conn.close()
        return updated

    @staticmethod
    def add_calibration(
        objective_key: str,
        microns_per_pixel: float,
        calibration_date: str = None,
        calibration_image_date: str | None = None,
        microns_per_pixel_std: float = None,
        confidence_interval_low: float = None,
        confidence_interval_high: float = None,
        num_measurements: int = None,
        measurements_json: str = None,
        image_filepath: str = None,
        camera: str = None,
        megapixels: float = None,
        target_sampling_pct: float | None = None,
        resample_scale_factor: float | None = None,
        calibration_image_width: int | None = None,
        calibration_image_height: int | None = None,
        notes: str = None,
        set_active: bool = True,
        calibration_uuid: str | None = None,
    ) -> int:
        """Add a new calibration record and return its ID."""
        conn = get_connection()
        cursor = conn.cursor()
        try:
            if calibration_date is None:
                calibration_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            # If setting as active, deactivate other calibrations for this objective
            if set_active:
                cursor.execute(
                    "UPDATE calibrations SET is_active = 0 WHERE objective_key = ?",
                    (objective_key,)
                )

            cursor.execute("PRAGMA table_info(calibrations)")
            columns = {row[1] for row in cursor.fetchall()}

            insert_cols = [
                "objective_key",
                "calibration_date",
                "calibration_image_date",
                "microns_per_pixel",
                "microns_per_pixel_std",
                "confidence_interval_low",
                "confidence_interval_high",
                "num_measurements",
                "measurements_json",
                "image_filepath",
            ]
            values = [
                objective_key,
                calibration_date,
                calibration_image_date,
                microns_per_pixel,
                microns_per_pixel_std,
                confidence_interval_low,
                confidence_interval_high,
                num_measurements,
                measurements_json,
                image_filepath,
            ]
            calibration_uuid_value = None

            if "calibration_uuid" in columns:
                insert_cols.append("calibration_uuid")
                normalized_uuid = str(calibration_uuid).strip() if calibration_uuid is not None else ""
                calibration_uuid_value = normalized_uuid or str(uuid.uuid4())
                values.append(calibration_uuid_value)
            if "camera" in columns:
                insert_cols.append("camera")
                values.append(camera)
            if "megapixels" in columns:
                insert_cols.append("megapixels")
                values.append(megapixels)
            if "target_sampling_pct" in columns:
                insert_cols.append("target_sampling_pct")
                values.append(target_sampling_pct)
            if "resample_scale_factor" in columns:
                insert_cols.append("resample_scale_factor")
                values.append(resample_scale_factor)
            if "calibration_image_width" in columns:
                insert_cols.append("calibration_image_width")
                values.append(calibration_image_width)
            if "calibration_image_height" in columns:
                insert_cols.append("calibration_image_height")
                values.append(calibration_image_height)

            insert_cols.extend(["notes", "is_active"])
            values.extend([notes, 1 if set_active else 0])

            placeholders = ", ".join(["?"] * len(insert_cols))
            cols_sql = ", ".join(insert_cols)
            cursor.execute(
                f"INSERT INTO calibrations ({cols_sql}) VALUES ({placeholders})",
                values,
            )

            calibration_id = cursor.lastrowid
            calibration_row = {
                "id": calibration_id,
                "calibration_uuid": calibration_uuid_value
                if calibration_uuid_value is not None
                else (str(calibration_uuid).strip() if calibration_uuid is not None else None),
                "objective_key": objective_key,
                "calibration_date": calibration_date,
                "calibration_image_date": calibration_image_date,
                "microns_per_pixel": microns_per_pixel,
                "microns_per_pixel_std": microns_per_pixel_std,
                "confidence_interval_low": confidence_interval_low,
                "confidence_interval_high": confidence_interval_high,
                "num_measurements": num_measurements,
                "measurements_json": measurements_json,
                "image_filepath": image_filepath,
                "camera": camera,
                "megapixels": megapixels,
                "target_sampling_pct": target_sampling_pct,
                "resample_scale_factor": resample_scale_factor,
                "calibration_image_width": calibration_image_width,
                "calibration_image_height": calibration_image_height,
                "notes": notes,
                "is_active": 1 if set_active else 0,
            }
            try:
                CalibrationAssetDB.upsert_assets_for_calibration(cursor, calibration_row)
            except Exception:
                pass
            conn.commit()
            return calibration_id
        except sqlite3.IntegrityError:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def get_calibration(calibration_id: int) -> Optional[dict]:
        """Get a single calibration by ID."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute("SELECT * FROM calibrations WHERE id = ?", (calibration_id,))
        row = cursor.fetchone()
        conn.close()

        return dict(row) if row else None

    @staticmethod
    def get_calibrations_for_objective(objective_key: str) -> List[dict]:
        """Get all calibrations for an objective, ordered by date descending."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('''
            SELECT * FROM calibrations
            WHERE objective_key = ?
            ORDER BY calibration_date DESC
        ''', (objective_key,))

        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def get_active_calibration(objective_key: str) -> Optional[dict]:
        """Get the active calibration for an objective."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('''
            SELECT * FROM calibrations
            WHERE objective_key = ? AND is_active = 1
            ORDER BY calibration_date DESC
            LIMIT 1
        ''', (objective_key,))

        row = cursor.fetchone()
        conn.close()

        return dict(row) if row else None

    @staticmethod
    def get_active_calibration_id(objective_key: str) -> Optional[int]:
        """Get the active calibration ID for an objective, or None if not set."""
        cal = CalibrationDB.get_active_calibration(objective_key)
        return cal.get("id") if cal else None

    @staticmethod
    def set_active_calibration(calibration_id: int) -> None:
        """Set a calibration as active, deactivating others for the same objective."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        # Get the objective key for this calibration
        cursor.execute("SELECT objective_key FROM calibrations WHERE id = ?", (calibration_id,))
        row = cursor.fetchone()
        if not row:
            conn.close()
            return

        objective_key = row["objective_key"]

        # Deactivate all calibrations for this objective
        cursor.execute(
            "UPDATE calibrations SET is_active = 0 WHERE objective_key = ?",
            (objective_key,)
        )

        # Activate the specified calibration
        cursor.execute(
            "UPDATE calibrations SET is_active = 1 WHERE id = ?",
            (calibration_id,)
        )

        conn.commit()
        conn.close()

    @staticmethod
    def get_calibration_history(objective_key: str) -> List[dict]:
        """Get calibration history with % difference from the first calibration."""
        calibrations = CalibrationDB.get_calibrations_for_objective(objective_key)
        if not calibrations:
            return []

        # Sort by date ascending to find the first calibration
        sorted_by_date = sorted(calibrations, key=lambda c: c.get("calibration_date", ""))
        first_calibration = sorted_by_date[0] if sorted_by_date else None
        first_value = first_calibration.get("microns_per_pixel") if first_calibration else None

        history = []
        for cal in calibrations:
            cal_copy = dict(cal)
            if first_value and first_value > 0:
                current_value = cal.get("microns_per_pixel", 0)
                if current_value and cal["id"] != first_calibration["id"]:
                    diff_percent = ((current_value - first_value) / first_value) * 100
                    cal_copy["diff_from_first_percent"] = diff_percent
                else:
                    cal_copy["diff_from_first_percent"] = None  # First calibration has no diff
            else:
                cal_copy["diff_from_first_percent"] = None
            history.append(cal_copy)

        return history

    @staticmethod
    def delete_calibration(calibration_id: int) -> list[str]:
        """Delete a calibration by ID.

        Returns a list of file or folder paths that could not be deleted.
        """
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        asset_rows = []
        try:
            cursor.execute(
                "SELECT local_path, original_path FROM calibration_assets WHERE calibration_id = ?",
                (calibration_id,),
            )
            asset_rows = cursor.fetchall()
        except sqlite3.OperationalError:
            asset_rows = []
        cursor.execute(
            "SELECT objective_key, image_filepath, measurements_json FROM calibrations WHERE id = ?",
            (calibration_id,),
        )
        row = cursor.fetchone()
        try:
            cursor.execute("DELETE FROM calibration_assets WHERE calibration_id = ?", (calibration_id,))
        except sqlite3.OperationalError:
            pass
        cursor.execute("DELETE FROM calibrations WHERE id = ?", (calibration_id,))
        conn.commit()
        conn.close()

        image_paths: set[Path] = set()
        failed_paths: list[str] = []
        if row:
            image_filepath = row["image_filepath"]
            if image_filepath:
                image_paths.add(Path(image_filepath))
            measurements_json = row["measurements_json"]
            if measurements_json:
                try:
                    loaded = json.loads(measurements_json)
                except Exception:
                    loaded = None
                if isinstance(loaded, dict):
                    for entry in loaded.get("images", []):
                        if isinstance(entry, dict):
                            path = entry.get("path")
                            if path:
                                image_paths.add(Path(path))
        for asset_row in asset_rows:
            try:
                local_path = asset_row["local_path"]
                original_path = asset_row["original_path"]
            except Exception:
                local_path = original_path = None
            for candidate in (local_path, original_path):
                if candidate:
                    image_paths.add(Path(candidate))

        if image_paths:
            images_root = get_images_dir().resolve()
            for path in image_paths:
                try:
                    target = path
                    if not target.is_absolute():
                        target = images_root / target
                    target = target.resolve()
                    if images_root in target.parents and target.exists():
                        target.unlink()
                except Exception:
                    failed_paths.append(str(path))
        objective_key = None
        if row:
            try:
                objective_key = row["objective_key"]
            except Exception:
                objective_key = None
        cal_dir = _objective_calibrations_dir(objective_key) if objective_key else None
        if cal_dir is not None:
            try:
                if cal_dir.exists() and not any(cal_dir.iterdir()):
                    cal_dir.rmdir()
            except Exception:
                failed_paths.append(str(cal_dir))
        return failed_paths

    @staticmethod
    def delete_calibrations_for_objective(objective_key: str) -> list[str]:
        """Delete all calibrations (and calibration images) for an objective.

        Returns a list of file or folder paths that could not be deleted.
        """
        if not objective_key:
            return []
        calibrations = CalibrationDB.get_calibrations_for_objective(objective_key)
        failed_paths: list[str] = []
        for cal in calibrations:
            cal_id = None
            if isinstance(cal, dict):
                cal_id = cal.get("id")
            else:
                try:
                    cal_id = cal["id"]
                except Exception:
                    cal_id = None
            if cal_id:
                failed_paths.extend(CalibrationDB.delete_calibration(cal_id))
        # The key may come from an imported bundle or archive: remove only a
        # folder strictly inside the calibrations folder.
        cal_dir = _objective_calibrations_dir(objective_key)
        if cal_dir is not None:
            try:
                if cal_dir.exists():
                    shutil.rmtree(cal_dir)
            except Exception:
                failed_paths.append(str(cal_dir))
        return failed_paths

    @staticmethod
    def clear_objective_usage(objective_key: str) -> None:
        """Clear objective usage from images tied to an objective."""
        if not objective_key:
            return
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT id FROM calibrations WHERE objective_key = ?", (objective_key,))
        cal_ids = [row[0] for row in cursor.fetchall()]
        placeholders = ",".join("?" for _ in cal_ids) or "NULL"
        cursor.execute(
            f"SELECT id FROM images WHERE objective_name = ? OR calibration_id IN ({placeholders})",
            [objective_key, *cal_ids],
        )
        cleared_image_ids = [row[0] for row in cursor.fetchall()]
        if cal_ids:
            placeholders = ",".join("?" for _ in cal_ids)
            params = [objective_key, *cal_ids]
            cursor.execute(
                f'''
                UPDATE images
                SET calibration_id = NULL,
                    scale_microns_per_pixel = NULL,
                    objective_name = NULL
                WHERE objective_name = ? OR calibration_id IN ({placeholders})
                ''',
                params,
            )
        else:
            cursor.execute(
                '''
                UPDATE images
                SET calibration_id = NULL,
                    scale_microns_per_pixel = NULL,
                    objective_name = NULL
                WHERE objective_name = ?
                ''',
                (objective_key,),
            )
        # Clearing the calibration of these images is the user's child edit (B2).
        record_child_edits_for_images(cursor, cleared_image_ids)
        conn.commit()
        conn.close()

    @staticmethod
    def clear_calibration_usage(calibration_id: int, clear_objective: bool = True) -> None:
        """Clear calibration usage from images tied to a calibration."""
        conn = get_connection()
        cursor = conn.cursor()
        updates = ["calibration_id = NULL", "scale_microns_per_pixel = NULL"]
        if clear_objective:
            updates.append("objective_name = NULL")
        cursor.execute("BEGIN IMMEDIATE")
        cleared_image_ids = [
            row[0] for row in cursor.execute(
                "SELECT id FROM images WHERE calibration_id = ?", (calibration_id,),
            ).fetchall()
        ]
        cursor.execute(
            f"UPDATE images SET {', '.join(updates)} WHERE calibration_id = ?",
            (calibration_id,),
        )
        # Clearing the calibration of these images is the user's child edit (B2).
        record_child_edits_for_images(cursor, cleared_image_ids)
        conn.commit()
        conn.close()

    @staticmethod
    def get_images_using_objective(objective_key: str) -> List[dict]:
        """Get all images that use a specific objective."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('''
            SELECT i.*, o.id AS observation_id, o.genus, o.species, o.common_name, o.date
            FROM images i
            LEFT JOIN observations o ON i.observation_id = o.id
            WHERE i.objective_name = ?
        ''', (objective_key,))

        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def get_images_by_calibration(calibration_id: int) -> List[dict]:
        """Get all images that used a specific calibration."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('''
            SELECT i.*, o.id AS observation_id, o.genus, o.species, o.common_name, o.date,
                   (SELECT COUNT(*) FROM spore_measurements WHERE image_id = i.id) AS measurement_count
            FROM images i
            LEFT JOIN observations o ON i.observation_id = o.id
            WHERE i.calibration_id = ?
            ORDER BY i.created_at DESC
        ''', (calibration_id,))

        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def get_calibration_usage_summary(objective_key: str) -> List[dict]:
        """Get summary of how many observations/images/measurements use each calibration for an objective."""
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute('''
            SELECT
                c.id AS calibration_id,
                c.calibration_date,
                c.microns_per_pixel,
                c.is_active,
                COUNT(DISTINCT i.observation_id) AS observation_count,
                COUNT(DISTINCT i.id) AS image_count,
                COALESCE(SUM(
                    (SELECT COUNT(*) FROM spore_measurements WHERE image_id = i.id)
                ), 0) AS measurement_count
            FROM calibrations c
            LEFT JOIN images i ON i.calibration_id = c.id
            WHERE c.objective_key = ?
            GROUP BY c.id
            ORDER BY c.calibration_date DESC
        ''', (objective_key,))

        rows = cursor.fetchall()
        conn.close()
        return [dict(row) for row in rows]

    @staticmethod
    def _recalibration_image_rows(cursor, calibration_id: int, since_date=None) -> list:
        """Images linked to ``calibration_id``, optionally only those dated ``since_date`` or later.

        The one place that decides which images a re-calibration touches; the
        dialog's preview and the update both read it. An image's date is the
        day it was taken (the date part of ``captured_at``, local camera time,
        whatever offset follows it) or, when that is unknown, the local day it
        was added (``created_at`` is stored in UTC). ``measurement_count`` is 0
        for an image with no stored scale: the update only relinks it.
        """
        since_text = None
        if since_date is not None:
            since_text = since_date.isoformat() if hasattr(since_date, "isoformat") else str(since_date)
        cursor.execute(
            """
            SELECT i.id AS image_id,
                   i.observation_id,
                   i.filepath,
                   i.scale_microns_per_pixel,
                   COALESCE(date(substr(i.captured_at, 1, 10)), date(i.created_at, 'localtime')) AS image_date,
                   CASE WHEN date(substr(i.captured_at, 1, 10)) IS NOT NULL THEN 'captured' ELSE 'added' END
                       AS image_date_source,
                   o.genus, o.species, o.common_name, o.date AS observation_date,
                   CASE WHEN COALESCE(i.scale_microns_per_pixel, 0) > 0 THEN (
                       SELECT COUNT(*) FROM spore_measurements m
                       WHERE m.image_id = i.id
                         AND m.length_um IS NOT NULL
                         AND COALESCE(LOWER(m.measurement_type), '') != 'calibration'
                   ) ELSE 0 END AS measurement_count
            FROM images i
            LEFT JOIN observations o ON o.id = i.observation_id
            WHERE i.calibration_id = ?
              AND (
                  ? IS NULL
                  OR COALESCE(date(substr(i.captured_at, 1, 10)), date(i.created_at, 'localtime')) >= ?
              )
            ORDER BY image_date DESC, i.observation_id, i.id
            """,
            (calibration_id, since_text, since_text),
        )
        return cursor.fetchall()

    @staticmethod
    def get_recalibration_images(calibration_id: int, since_date=None) -> List[dict]:
        """Images a re-calibration would update, with their observation and measurement count.

        ``since_date`` (a ``date`` or ``YYYY-MM-DD``) limits the list to images
        dated that day or later; ``None`` lists every image on the calibration.
        ``measurement_count`` counts the rows a rescale changes (not the
        scale-bar record).
        """
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        try:
            rows = CalibrationDB._recalibration_image_rows(conn.cursor(), calibration_id, since_date)
            return [dict(row) for row in rows]
        finally:
            conn.close()

    @staticmethod
    def recalculate_measurements_for_calibration(
        calibration_id: int,
        new_calibration_id: int,
        new_scale: float,
        since_date=None,
        image_ids=None,
    ) -> int:
        """Move images from ``calibration_id`` to the new calibration and rescale their measurements.

        ``since_date`` limits the update to images dated that day or later (see
        ``_recalibration_image_rows``); ``None`` updates every image on the old
        calibration. ``image_ids`` further limits it to those images (the ones
        a preview showed), so nothing that changed after the preview is pulled
        in. Images left out keep their calibration link and scale. Returns the
        number of measurements updated. One transaction.

        The correction is the calibration's own change, ``new_scale`` divided
        by the old calibration's stored scale. Each image's scale and
        measurements are multiplied by it, so an image whose scale differs from
        the old calibration (resampled on import, or carrying another
        calibration's scale) keeps that relation instead of being reset to
        ``new_scale``. Without a usable old calibration scale the images are
        only relinked.

        Also flags any linked observations as ``dirty`` so that cloud sync picks
        up the retroactive calibration reference change as a metadata-only patch
        (no image bytes need to change).
        """
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        try:
            cursor = conn.cursor()
            cursor.execute("BEGIN IMMEDIATE")
            images = CalibrationDB._recalibration_image_rows(cursor, calibration_id, since_date)
            if image_ids is not None:
                allowed = {int(image_id) for image_id in image_ids}
                images = [img for img in images if int(img["image_id"]) in allowed]

            cursor.execute(
                "SELECT microns_per_pixel FROM calibrations WHERE id = ?",
                (calibration_id,),
            )
            calibration_row = cursor.fetchone()
            old_calibration_scale = (
                float(calibration_row["microns_per_pixel"] or 0) if calibration_row else 0.0
            )
            new_scale = float(new_scale or 0)
            scale_ratio = (
                new_scale / old_calibration_scale
                if old_calibration_scale > 0 and new_scale > 0
                else None
            )
            if scale_ratio is not None and not (math.isfinite(scale_ratio) and scale_ratio > 0):
                scale_ratio = None

            total_updated = 0
            touched_observation_ids: set[int] = set()

            for img in images:
                image_id = img["image_id"]
                observation_id = img["observation_id"]
                old_scale = img["scale_microns_per_pixel"] or 0

                if old_scale <= 0 or scale_ratio is None:
                    # Even without a rescale we still want to reassign the
                    # calibration link so the metadata reflects the new UUID.
                    cursor.execute(
                        "UPDATE images SET calibration_id = ? WHERE id = ?",
                        (new_calibration_id, image_id),
                    )
                    if observation_id is not None:
                        touched_observation_ids.add(int(observation_id))
                    continue

                cursor.execute(
                    "UPDATE images SET calibration_id = ?, scale_microns_per_pixel = ? WHERE id = ?",
                    (new_calibration_id, float(old_scale) * scale_ratio, image_id)
                )
                if observation_id is not None:
                    touched_observation_ids.add(int(observation_id))

                total_updated += _rescale_measurements_on_cursor(cursor, image_id, scale_ratio)

            # The rescale is the user's edit of each touched observation's
            # children (B2: it counts as a local edit, audit §3).
            for touched_id in sorted(touched_observation_ids):
                record_local_child_edit(cursor, touched_id)

            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        return total_updated


class CalibrationAssetDB:
    """Handle calibration asset persistence and backfill."""

    _INSERT_COLUMNS = [
        "asset_uuid",
        "calibration_id",
        "calibration_uuid",
        "role",
        "source_role",
        "file_purpose",
        "local_path",
        "original_path",
        "cloud_storage_path",
        "mime_type",
        "width",
        "height",
        "bytes",
        "sha256",
        "metadata_json",
    ]

    @staticmethod
    def _table_ready(cursor) -> bool:
        return bool(_table_columns(cursor, "calibration_assets"))

    @staticmethod
    def _serialize_metadata(metadata: Any) -> str | None:
        if metadata is None:
            return None
        if isinstance(metadata, str):
            text = metadata.strip()
            return text or None
        if isinstance(metadata, (dict, list)):
            return json.dumps(metadata, ensure_ascii=False, sort_keys=True)
        return json.dumps(metadata, ensure_ascii=False, sort_keys=True)

    @staticmethod
    def _deserialize_metadata(metadata_json: Any) -> Any:
        if metadata_json is None:
            return None
        if isinstance(metadata_json, (dict, list)):
            return metadata_json
        text = str(metadata_json).strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except Exception:
            return text

    @staticmethod
    def _insert_or_update_asset(cursor, asset: dict) -> int:
        if not CalibrationAssetDB._table_ready(cursor):
            return 0

        record = dict(asset or {})
        asset_uuid = str(record.get("asset_uuid") or "").strip()
        if not asset_uuid:
            return 0

        columns = _table_columns(cursor, "calibration_assets")
        insert_cols: list[str] = [column for column in CalibrationAssetDB._INSERT_COLUMNS if column in columns]
        if "asset_uuid" not in insert_cols:
            insert_cols.insert(0, "asset_uuid")

        values: list[object] = []
        for column_name in insert_cols:
            value = record.get(column_name)
            if column_name == "metadata_json":
                value = CalibrationAssetDB._serialize_metadata(value)
            values.append(value)

        update_cols = [
            f"{column_name} = COALESCE(excluded.{column_name}, calibration_assets.{column_name})"
            for column_name in insert_cols
            if column_name != "asset_uuid"
        ]
        placeholders = ", ".join(["?"] * len(insert_cols))
        cursor.execute(
            f"""
            INSERT INTO calibration_assets ({', '.join(insert_cols)})
            VALUES ({placeholders})
            ON CONFLICT(asset_uuid) DO UPDATE SET
                {', '.join(update_cols)}
            """,
            values,
        )
        cursor.execute("SELECT id FROM calibration_assets WHERE asset_uuid = ?", (asset_uuid,))
        row = cursor.fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    @staticmethod
    def upsert_assets_for_calibration(cursor, calibration: dict | None) -> int:
        if not CalibrationAssetDB._table_ready(cursor):
            return 0
        assets = extract_calibration_asset_payloads(calibration)
        written = 0
        for asset in assets:
            if CalibrationAssetDB._insert_or_update_asset(cursor, asset):
                written += 1
        return written

    @staticmethod
    def get_assets_for_calibration(
        calibration_id: int | None = None,
        calibration_uuid: str | None = None,
    ) -> list[dict]:
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        try:
            if not CalibrationAssetDB._table_ready(cursor):
                return []
            clauses: list[str] = []
            values: list[object] = []
            if calibration_id is not None:
                clauses.append("calibration_id = ?")
                values.append(int(calibration_id))
            if calibration_uuid:
                clauses.append("calibration_uuid = ?")
                values.append(str(calibration_uuid).strip())
            if not clauses:
                return []
            cursor.execute(
                f"""
                SELECT *
                FROM calibration_assets
                WHERE {' AND '.join(clauses)}
                ORDER BY created_at, id
                """,
                values,
            )
            rows = cursor.fetchall()
        finally:
            conn.close()

        assets = []
        for row in rows:
            asset = dict(row)
            asset["metadata_json"] = CalibrationAssetDB._deserialize_metadata(asset.get("metadata_json"))
            assets.append(asset)
        return assets

    @staticmethod
    def record_reference_cache_asset(
        *,
        calibration_id: int | None = None,
        calibration_uuid: str | None = None,
        cache_path: str | Path,
        image_storage_path: str | None = None,
        original_path: str | None = None,
        metadata: dict | None = None,
    ) -> int:
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        try:
            if not CalibrationAssetDB._table_ready(cursor):
                return 0
            payload = build_reference_cache_asset_payload(
                calibration_id=calibration_id,
                calibration_uuid=calibration_uuid,
                cache_path=cache_path,
                image_storage_path=image_storage_path,
                original_path=original_path,
                metadata=metadata,
            )
            asset_id = CalibrationAssetDB._insert_or_update_asset(cursor, payload)
            conn.commit()
            return asset_id
        finally:
            conn.close()

    @staticmethod
    def _backfill_reference_cache_assets(cursor) -> int:
        if not CalibrationAssetDB._table_ready(cursor):
            return 0
        try:
            from app_identity import app_data_dir
        except Exception:
            return 0

        cache_root = app_data_dir() / "cloud_cache" / "calibrations"
        if not cache_root.exists():
            return 0

        written = 0
        for calibration_dir in cache_root.iterdir():
            if not calibration_dir.is_dir():
                continue
            calibration_uuid = str(calibration_dir.name or "").strip()
            if not calibration_uuid:
                continue
            try:
                uuid.UUID(calibration_uuid)
            except Exception:
                continue
            for cache_path in calibration_dir.glob("reference.*"):
                if not cache_path.is_file():
                    continue
                payload = build_reference_cache_asset_payload(
                    calibration_uuid=calibration_uuid,
                    cache_path=cache_path,
                    metadata={
                        "cache_root": str(cache_root),
                        "cache_directory": str(calibration_dir),
                    },
                )
                if CalibrationAssetDB._insert_or_update_asset(cursor, payload):
                    written += 1
        return written

    @staticmethod
    def backfill_all() -> int:
        conn = get_connection()
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        written = 0
        try:
            if not CalibrationAssetDB._table_ready(cursor):
                return 0
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='calibrations'")
            if not cursor.fetchone():
                return 0
            cursor.execute("SELECT * FROM calibrations ORDER BY id")
            calibrations = cursor.fetchall()
            for row in calibrations:
                written += CalibrationAssetDB.upsert_assets_for_calibration(cursor, dict(row))
            written += CalibrationAssetDB._backfill_reference_cache_assets(cursor)
            conn.commit()
            return written
        finally:
            conn.close()
