"""Helpers for exporting/importing shared database bundles."""
import json
import sqlite3
import shutil
import tempfile
import zipfile
import uuid
from collections.abc import Callable
from pathlib import Path, PureWindowsPath

from app_identity import app_data_dir, legacy_app_data_dir
from database.schema import (
    get_connection,
    get_database_path,
    get_images_dir,
    get_objectives_path,
    get_reference_database_path,
    get_reference_connection,
    load_objectives,
    new_sync_key,
    save_objectives,
)
from database.reference_library_schema import (
    init_observation_reference_uses_schema,
    init_reference_library_schema,
    reference_library_has_enhanced_rows,
)
from database.reference_sync_state import (
    record_library_mutation_intent,
    record_use_mutation_intent,
)
from database.curated_reference_forks import same_fork_provenance, validate_frozen_curated_provenance
from references.measurement_content import (
    MeasurementContentError,
    content_from_row,
    encode_measurement_details,
    import_decision,
    is_enhanced_row,
    scientific_content_equal,
    validate_measurement_content,
)
from references.measurement_content_gates import (
    ENHANCED_BUNDLE_BLOCKED_MESSAGE,
    enhanced_bundle_export_enabled,
)
from utils.heic_converter import build_local_image_provenance
from utils.objective_keys import (
    aliases_existing_key,
    fresh_objective_key,
    is_safe_objective_key,
)


_REFERENCE_LIBRARY_TABLES: tuple[str, ...] = (
    "reference_works",
    "reference_taxon_treatments",
    "reference_measurement_sets",
)

_REFERENCE_FORK_TABLE = "curated_reference_forks"

# Measurement-set import outcomes that write nothing and must be surfaced in
# the import report (contract section 8). ``skipped_same``/``skipped_stale``
# remain silent no-ops as for the other library tables.
_MEASUREMENT_SET_SURFACED_OUTCOMES: tuple[str, ...] = (
    "rejected_partial_extension",
    "rejected_unacknowledged_extension",
    "rejected_invalid_content",
    "skipped_unacknowledged",
    "conflict",
)


def _find_unresolved_ref_use_set_ids(
    main_conn: sqlite3.Connection,
    reference_conn: sqlite3.Connection,
) -> list[str]:
    """Return distinct measurement-set UUIDs referenced by observation
    uses in ``main_conn`` but missing from the library in
    ``reference_conn``. Order is deterministic (sorted)."""
    rows = main_conn.execute(
        "SELECT DISTINCT reference_measurement_set_id "
        "FROM observation_reference_uses"
    ).fetchall()
    set_ids = [str(row[0]) for row in rows if row and row[0]]
    if not set_ids:
        return []
    placeholders = ",".join("?" for _ in set_ids)
    existing_rows = reference_conn.execute(
        f"SELECT id FROM reference_measurement_sets WHERE id IN ({placeholders})",
        set_ids,
    ).fetchall()
    existing = {str(row[0]) for row in existing_rows}
    return sorted(sid for sid in set_ids if sid not in existing)


def _upsert_library_row_by_revision(
    src_row: dict,
    dest_conn: sqlite3.Connection,
    *,
    table: str,
) -> str:
    """Insert or revision-upgrade a normalized library row keyed by UUID.

    Returns one of ``"inserted"``, ``"updated"``, ``"skipped_same"``,
    ``"skipped_stale"`` for reporting/telemetry. For
    ``reference_measurement_sets`` the measurement content contract's import
    policy (section 8, ``import_decision``) applies first and may also return
    ``"rejected_partial_extension"``, ``"rejected_unacknowledged_extension"``,
    ``"rejected_invalid_content"``, ``"skipped_unacknowledged"`` or
    ``"conflict"``; every one of those writes nothing. Enhanced incoming
    content is validated in ``mode="authoritative"`` (an unsupported future
    details version is preserved opaquely) and its details text is stored in
    the contract's canonical codec form. Legacy rows keep their historical
    behaviour and acquire no new semantics.
    """
    row_id = src_row.get("id")
    if not row_id:
        return "skipped_stale"
    dest_cur = dest_conn.cursor()
    existing = dest_cur.execute(
        f"SELECT * FROM {table} WHERE id = ?", (row_id,)
    ).fetchone()
    existing_data = dict(existing) if existing is not None else None
    src_columns = [
        col
        for col in src_row.keys()
        if col in {row[1] for row in dest_cur.execute(f"PRAGMA table_info({table})").fetchall()}
    ]
    if table == "reference_measurement_sets":
        # Acknowledgement is read from key presence of the source row before
        # any normalization; a row from an old exporter has no extension keys.
        decision = import_decision(src_row, existing_data)
        if decision == "reject_partial_extension":
            return "rejected_partial_extension"
        if decision == "skip_stale":
            return "skipped_stale"
        if decision == "skip_unacknowledged":
            return "skipped_unacknowledged"
        if decision == "reject_unacknowledged_extension":
            return "rejected_unacknowledged_extension"
        if decision == "equivalent_if_content_equal":
            return (
                "skipped_same"
                if scientific_content_equal(src_row, existing_data)
                else "conflict"
            )
        assert decision == "replace", decision
        if is_enhanced_row(src_row):
            try:
                content = content_from_row(src_row)
                validate_measurement_content(content, mode="authoritative")
            except MeasurementContentError:
                return "rejected_invalid_content"
            src_row = dict(src_row)
            src_row["measurement_details_json"] = encode_measurement_details(
                content.details
            )
    if existing is None:
        placeholders = ", ".join("?" for _ in src_columns)
        values = [src_row.get(col) for col in src_columns]
        dest_cur.execute(
            f"INSERT INTO {table} ({', '.join(src_columns)}) VALUES ({placeholders})",
            values,
        )
        return "inserted"
    src_revision = int(src_row.get("revision") or 1)
    existing_revision = int(existing_data.get("revision") or 1)
    if src_revision > existing_revision:
        assignments = ", ".join(f"{col} = ?" for col in src_columns if col != "id")
        values = [src_row.get(col) for col in src_columns if col != "id"]
        values.append(row_id)
        dest_cur.execute(
            f"UPDATE {table} SET {assignments} WHERE id = ?",
            values,
        )
        entity_type = {
            "reference_works": "work",
            "reference_taxon_treatments": "treatment",
            "reference_measurement_sets": "measurement_set",
        }[table]
        record_library_mutation_intent(dest_conn, entity_type, str(row_id))
        return "updated"
    if src_revision == existing_revision:
        return "skipped_same"
    return "skipped_stale"


def _relativize_path(path_value: str | None, base_dir: Path) -> str | None:
    if not path_value:
        return path_value
    try:
        path = Path(path_value)
    except Exception:
        return path_value
    if path.is_absolute():
        path = _remap_known_local_path(path)
        try:
            return str(path.relative_to(base_dir))
        except ValueError:
            return str(path)
    return str(path)


def _remap_known_local_path(path: Path) -> Path:
    candidate = path
    if candidate.exists():
        return candidate
    try:
        legacy_root = legacy_app_data_dir().resolve()
        current_root = app_data_dir().resolve()
        rel = candidate.resolve(strict=False).relative_to(legacy_root)
    except Exception:
        return candidate
    remapped = current_root / rel
    return remapped if remapped.exists() else remapped


def _resolve_local_asset_path(path_value: str | None, base_dir: Path) -> Path | None:
    if not path_value:
        return None
    try:
        path = Path(path_value)
    except Exception:
        return None
    if path.is_absolute():
        return _remap_known_local_path(path)
    return base_dir / path


def _archive_image_arcname(path: Path, images_dir: Path) -> str:
    try:
        rel = path.relative_to(images_dir)
    except ValueError:
        rel = Path(path.name)
    return str(Path("images") / rel)


def _collect_calibration_asset_paths(
    src_conn: sqlite3.Connection | None,
    images_dir: Path,
) -> list[Path]:
    if src_conn is None:
        return []
    src_conn.row_factory = sqlite3.Row
    assets: dict[str, Path] = {}
    try:
        rows = src_conn.execute(
            "SELECT image_filepath, measurements_json FROM calibrations ORDER BY id"
        ).fetchall()
    except sqlite3.OperationalError:
        return []
    for row in rows:
        image_path = _resolve_local_asset_path(row["image_filepath"], images_dir)
        if image_path and image_path.exists() and image_path.is_file():
            assets[str(image_path.resolve())] = image_path
        measurements_json = row["measurements_json"]
        if not measurements_json:
            continue
        try:
            loaded = json.loads(measurements_json)
        except Exception:
            loaded = None
        if not isinstance(loaded, dict):
            continue
        for entry in loaded.get("images", []):
            if not isinstance(entry, dict):
                continue
            entry_path = _resolve_local_asset_path(entry.get("path"), images_dir)
            if entry_path and entry_path.exists() and entry_path.is_file():
                assets[str(entry_path.resolve())] = entry_path
        # The importer reads every path key of images[] and auto_images[];
        # pack the ones inside the images folder so they survive a round trip.
        for collection in ("images", "auto_images"):
            entries = loaded.get(collection)
            for entry in entries if isinstance(entries, list) else []:
                if isinstance(entry, dict):
                    _add_images_dir_files(assets, _metadata_path_values(entry), images_dir)

    try:
        asset_rows = src_conn.execute(
            "SELECT local_path, original_path, metadata_json FROM calibration_assets ORDER BY id"
        ).fetchall()
    except sqlite3.OperationalError:
        asset_rows = []
    for row in asset_rows:
        for path_value in (row["local_path"], row["original_path"]):
            asset_path = _resolve_local_asset_path(path_value, images_dir)
            if asset_path and asset_path.exists() and asset_path.is_file():
                assets[str(asset_path.resolve())] = asset_path
        try:
            metadata = json.loads(row["metadata_json"]) if row["metadata_json"] else None
        except Exception:
            metadata = None
        if isinstance(metadata, dict):
            _add_images_dir_files(
                assets, _metadata_path_values(metadata, _ASSET_METADATA_PATH_KEYS), images_dir
            )
    return sorted(assets.values(), key=lambda path: str(path))


def _metadata_path_values(entry: dict, keys: tuple[str, ...] | None = None) -> list:
    values = [entry.get(key) for key in (keys or _CALIBRATION_ENTRY_PATH_KEYS)]
    companions = entry.get("companion_paths")
    if isinstance(companions, list):
        values.extend(companions)
    return [value for value in values if value and isinstance(value, str)]


def _add_images_dir_files(assets: dict[str, Path], values: list, images_dir: Path) -> None:
    """Add each existing file among ``values`` that lies inside the images folder."""
    try:
        root = images_dir.resolve()
    except (OSError, ValueError):
        return
    for value in values:
        try:
            path = _resolve_local_asset_path(value, images_dir)
            if path is None or not path.is_file():
                continue
            if root in path.resolve().parents:
                assets[str(path.resolve())] = path
        except (OSError, ValueError):
            continue


def _restore_archive_asset(
    path_value: str | None,
    src_base_dir: Path,
    dest_base_dir: Path,
    *,
    copy_file: bool,
    warnings: list[str],
    warning_label: str,
    copied: dict[Path, Path] | None = None,
) -> str | None:
    """The destination path for a bundle row's asset, copying it when asked.

    The result never points outside ``dest_base_dir``: a refused or missing
    asset gets an unused placeholder path inside it, which resolves to no
    file, never to one on the importing computer or to another
    observation's file of the same name.
    """
    if not path_value:
        return path_value
    rel = _bundle_relative_asset_path(path_value)
    src_path = src_base_dir / rel if rel is not None else None
    try:
        inside = src_path is not None and src_path.resolve(strict=False).is_relative_to(
            src_base_dir.resolve(strict=False)
        )
        is_file = inside and src_path.is_file()
    except (OSError, ValueError):
        # ValueError: an embedded NUL in a crafted path.
        inside = is_file = False
    if not inside:
        # Keep no path that points outside the images folder: the row keeps
        # only the bare file name, like a row whose bundled file is missing.
        warnings.append(f"Skipped unsafe bundled {warning_label} path: {path_value}")
        return _missing_asset_placeholder(dest_base_dir, path_value)
    if not is_file:
        warnings.append(f"Missing bundled {warning_label}: {path_value}")
        return _missing_asset_placeholder(dest_base_dir, path_value)
    dest_path = dest_base_dir / rel
    if copy_file:
        dest_path = _copy_without_overwrite(src_path, dest_path, copied)
    return str(dest_path)


# Keys of a calibration's ``measurements_json`` ``images[]``/``auto_images[]``
# entries that later code reads as file paths (the same list as
# ``utils.archive.full_backup._json_image_entries``), plus ``companion_paths``.
_CALIBRATION_ENTRY_PATH_KEYS = (
    "source_path", "source_filepath", "original_path", "selected_path", "path", "working_path",
)
# Path keys of ``calibration_assets.metadata_json`` that backups and exports
# read (``utils.archive.full_backup``), plus ``companion_paths``.
_ASSET_METADATA_PATH_KEYS = ("source_path", "working_path", "original_path", "local_path")


def _bundled_suffix_for_absolute_path(path_value: str, src_base_dir: Path) -> str:
    """The bundle-relative path an exported absolute metadata path was packed at.

    The legacy export relativizes only ``images[].path`` but packs files that
    live under its images folder at their path relative to it, so an absolute
    ``source_path`` such as ``.../images/calibrations/<key>/a.jpg`` is in the
    bundle as ``calibrations/<key>/a.jpg``. Return the longest such suffix
    that names a bundled file, or ``path_value`` unchanged.
    """
    text = str(path_value)
    if not (PureWindowsPath(text).is_absolute() or Path(text).is_absolute()):
        return path_value
    parts = [part for part in PureWindowsPath(text).parts[1:] if part not in {"", "/", "\\"}]
    for start in range(len(parts) - 1):
        suffix = parts[start:]
        if any(part in {".", ".."} for part in suffix):
            continue
        try:
            if (src_base_dir / Path(*suffix)).is_file():
                return "/".join(suffix)
        except (OSError, ValueError):
            return path_value
    return path_value


def _restore_calibration_metadata_paths(
    loaded: dict,
    src_base_dir: Path,
    dest_base_dir: Path,
    *,
    warnings: list[str],
    copied: dict[Path, Path] | None,
) -> None:
    """Rebase every path a bundled calibration's metadata names into the bundle.

    A path that is not a bundled file becomes an unused placeholder inside
    the images folder, never a path to a file on the importing computer.
    """
    for collection in ("images", "auto_images"):
        entries = loaded.get(collection)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if isinstance(entry, dict):
                _restore_metadata_entry_paths(
                    entry,
                    _CALIBRATION_ENTRY_PATH_KEYS,
                    src_base_dir,
                    dest_base_dir,
                    warnings=warnings,
                    copied=copied,
                )


def _restore_metadata_entry_paths(
    entry: dict,
    keys: tuple[str, ...],
    src_base_dir: Path,
    dest_base_dir: Path,
    *,
    warnings: list[str],
    copied: dict[Path, Path] | None,
) -> None:
    """Rebase ``entry[key]`` for each key, and ``entry["companion_paths"]``."""
    for key in keys:
        value = entry.get(key)
        if not value:
            continue
        if not isinstance(value, str):
            entry.pop(key, None)
            continue
        entry[key] = _restore_archive_asset(
            _bundled_suffix_for_absolute_path(value, src_base_dir),
            src_base_dir,
            dest_base_dir,
            copy_file=True,
            warnings=warnings,
            warning_label="calibration auxiliary image",
            copied=copied,
        )
    companions = entry.get("companion_paths")
    if companions is None:
        return
    if not isinstance(companions, list):
        entry.pop("companion_paths", None)
        return
    entry["companion_paths"] = [
        _restore_archive_asset(
            _bundled_suffix_for_absolute_path(companion, src_base_dir),
            src_base_dir,
            dest_base_dir,
            copy_file=True,
            warnings=warnings,
            warning_label="calibration companion file",
            copied=copied,
        )
        for companion in companions
        if companion and isinstance(companion, str)
    ]


def _missing_asset_placeholder(dest_base_dir: Path, path_value: str) -> str:
    """An absolute path inside the images folder that no file will ever have.

    Rows keep a path (``images.filepath`` is NOT NULL) and the original file
    name for the owner, while a relative or bare name could resolve to an
    unrelated file already in the images folder.
    """
    # A drive ("C:x") or NUL in the kept name could make the join on Windows
    # leave the placeholder folder, or make later path calls raise.
    name = PureWindowsPath(str(path_value)).name.replace(":", "_").replace("\x00", "_")
    if name in {"", ".", ".."}:
        name = "missing"
    return str(dest_base_dir / f".missing-import-{uuid.uuid4().hex}" / name)


def _bundle_relative_asset_path(path_value: str) -> Path | None:
    """Where a bundle row's asset path lives inside the bundle, or None if unsafe.

    A relative path is taken as written and must not climb out with ``..``.
    An absolute path (older exports kept paths outside the images folder
    absolute) names a file the export archived as ``images/<name>``; it never
    names a file on the importing computer.
    """
    text = str(path_value)
    if PureWindowsPath(text).is_absolute() or Path(text).is_absolute():
        name = PureWindowsPath(text).name
        if not name or name in {".", ".."}:
            return None
        return Path(name)
    # A Windows export stores relative paths with backslashes, while its zip
    # members use "/": read both separators on every platform.
    parts = PureWindowsPath(text).parts
    if not parts or any(part in {"..", ""} for part in parts):
        return None
    return Path(*parts)


def _copy_without_overwrite(src: Path, dest: Path, copied: dict[Path, Path] | None = None) -> Path:
    """Copy src to dest, or to a free sibling name when dest is taken.

    Existing files belong to observations already in this database; an import
    never replaces or shares them (deleting either observation would remove
    the other's file, and on a case-insensitive disk two spellings of one
    name would hide that they share it). Within one import, the same bundled
    file referenced twice is copied once (``copied``).
    """
    if copied is not None and src in copied:
        return copied[src]
    dest.parent.mkdir(parents=True, exist_ok=True)
    candidate = dest
    counter = 1
    # is_symlink: a dangling link "does not exist" but copy2 would follow it.
    while candidate.exists() or candidate.is_symlink():
        candidate = dest.with_name(f"{dest.stem}_import{counter}{dest.suffix}")
        counter += 1
    shutil.copy2(src, candidate)
    if copied is not None:
        copied[src] = candidate
    return candidate


def _backfill_imported_image_provenance(
    data: dict,
    image_table_columns: set[str],
) -> None:
    """Fill missing provenance fields when importing legacy image rows."""
    if not image_table_columns:
        return

    provenance_columns = {
        "source_role",
        "file_purpose",
        "original_mime_type",
        "working_mime_type",
    }
    if not provenance_columns.intersection(image_table_columns):
        return

    source_path = str(data.get("original_filepath") or data.get("filepath") or "").strip()
    working_path = str(data.get("filepath") or source_path or "").strip()
    if not source_path and not working_path:
        return

    provenance = build_local_image_provenance(
        source_path,
        working_path,
        image_type=data.get("image_type"),
    )
    for column_name, column_value in provenance.items():
        if column_name not in image_table_columns:
            continue
        if not str(data.get(column_name) or "").strip():
            data[column_name] = column_value


def _copy_table_schema(src_conn: sqlite3.Connection, dest_conn: sqlite3.Connection, table: str) -> None:
    row = src_conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
        (table,),
    ).fetchone()
    if row and row[0]:
        dest_conn.execute(row[0])


def _copy_table_rows(
    src_conn: sqlite3.Connection,
    dest_conn: sqlite3.Connection,
    table: str,
    transform_row=None,
) -> int:
    src_conn.row_factory = sqlite3.Row
    cursor = src_conn.execute(f"SELECT * FROM {table}")
    rows = cursor.fetchall()
    if not rows:
        return 0
    columns = list(rows[0].keys())
    placeholders = ", ".join(["?"] * len(columns))
    insert_sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"
    values = []
    for row in rows:
        data = dict(row)
        if transform_row:
            data = transform_row(data)
        values.append([data.get(col) for col in columns])
    dest_conn.executemany(insert_sql, values)
    return len(values)


class EnhancedBundleExportBlocked(RuntimeError):
    """The reference library holds content this build may not put in a bundle."""


def _guard_enhanced_bundle_export(reference_path: Path) -> None:
    """Enforce the minimum-supported-desktop-version policy on export.

    A desktop that has never opened an upgraded library has no write barrier,
    so importing an enhanced bundle there would insert a legacy-only
    projection of it (contract sections 6 and 11). Until the gate is open,
    this build therefore refuses to *produce* such a bundle rather than
    exporting one that an unsupported desktop would quietly mangle. Nothing is
    stripped: the refusal is the whole mechanism, and stored content is
    untouched.
    """
    if enhanced_bundle_export_enabled() or not reference_path.exists():
        return
    connection = sqlite3.connect(reference_path)
    try:
        blocked = reference_library_has_enhanced_rows(connection)
    finally:
        connection.close()
    if blocked:
        raise EnhancedBundleExportBlocked(ENHANCED_BUNDLE_BLOCKED_MESSAGE)


def _normalize_reference_row_key(row: dict | None) -> str:
    payload = {
        str(key): row.get(key)
        for key in sorted((row or {}).keys())
        if str(key) not in {"id", "updated_at"}
    }
    return json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def _open_source_db_connection() -> sqlite3.Connection:
    """Open the main DB for bundle export with a lightweight preflight.

    On some systems the first SQLite open in a short-lived process can report
    an intermittent "unable to open database file" during immediate follow-up
    metadata queries. A quick warm-up connection avoids that flake.
    """
    db_path = get_database_path()
    warm_conn = sqlite3.connect(db_path, timeout=10)
    try:
        warm_conn.execute("SELECT name FROM sqlite_master LIMIT 1").fetchone()
    finally:
        warm_conn.close()
    conn = sqlite3.connect(db_path, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def export_database_bundle(
    zip_path: str,
    *,
    include_observations: bool = True,
    include_images: bool = True,
    include_measurements: bool = True,
    include_calibrations: bool = True,
    include_reference_values: bool = True,
    progress_cb: Callable[[str, int, int], None] | None = None,
) -> None:
    """Export selected data to a zip file."""
    if include_measurements:
        include_images = True
    if include_images:
        include_observations = True

    images_dir = get_images_dir()
    ref_path = get_reference_database_path()
    if include_reference_values:
        # Refuse before any temporary file, copy or zip entry exists, so a
        # blocked export leaves nothing half-written behind.
        _guard_enhanced_bundle_export(ref_path)
    include_main_db = any(
        [include_observations, include_images, include_measurements, include_calibrations]
    )
    temp_dir = Path(tempfile.mkdtemp())
    portable_reference_path = temp_dir / "reference_values.db"
    objectives_path = get_objectives_path()

    selected_tables: list[str] = []
    if include_observations:
        selected_tables.append("observations")
        # observation_reference_uses lives in the main DB and only makes
        # sense when observations are exported (its rows carry local
        # observation FKs).
        selected_tables.append("observation_reference_uses")
    if include_images or include_measurements:
        selected_tables.append("images")
    if include_measurements:
        selected_tables.extend(["spore_measurements", "spore_annotations"])
    if include_calibrations:
        selected_tables.extend(["calibrations", "calibration_assets"])

    image_files: list[Path] = []
    if include_images and images_dir.exists():
        image_files = [path for path in images_dir.rglob("*") if path.is_file()]

    calibration_asset_files: list[Path] = []
    source_db_path = get_database_path()
    if include_calibrations and not include_images and source_db_path.exists():
        preview_conn = _open_source_db_connection()
        try:
            calibration_asset_files = _collect_calibration_asset_paths(preview_conn, images_dir)
        finally:
            preview_conn.close()

    total_steps = max(
        1,
        len(selected_tables)
        + (1 if include_main_db else 0)
        + len(image_files)
        + len(calibration_asset_files)
        + (1 if include_calibrations and objectives_path.exists() else 0)
        + (1 if include_reference_values and ref_path.exists() else 0),
    )
    completed_steps = 0

    def _emit_progress(text: str) -> None:
        if progress_cb is not None:
            progress_cb(text, completed_steps, total_steps)

    try:
        db_path = temp_dir / "mushrooms.db"
        src_conn = None
        if include_main_db:
            src_conn = _open_source_db_connection()
            dest_conn = sqlite3.connect(db_path)

            for table in selected_tables:
                table_exists = src_conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                    (table,),
                ).fetchone()
                if not table_exists:
                    continue
                _emit_progress(f"Exporting table: {table}...")
                _copy_table_schema(src_conn, dest_conn, table)

                def _transform(data, table_name=table):
                    if table_name == "images":
                        data["filepath"] = _relativize_path(data.get("filepath"), images_dir)
                        data["original_filepath"] = _relativize_path(
                            data.get("original_filepath"), images_dir
                        )
                    if table_name == "calibrations":
                        data["image_filepath"] = _relativize_path(
                            data.get("image_filepath"), images_dir
                        )
                        measurements_json = data.get("measurements_json")
                        if measurements_json:
                            try:
                                loaded = json.loads(measurements_json)
                            except Exception:
                                loaded = None
                            if isinstance(loaded, dict):
                                for entry in loaded.get("images", []):
                                    if isinstance(entry, dict) and entry.get("path"):
                                        entry["path"] = _relativize_path(
                                            entry.get("path"), images_dir
                                        )
                                data["measurements_json"] = json.dumps(loaded, ensure_ascii=False)
                    if table_name == "calibration_assets":
                        data["local_path"] = _relativize_path(data.get("local_path"), images_dir)
                        data["original_path"] = _relativize_path(
                            data.get("original_path"), images_dir
                        )
                        metadata_json = data.get("metadata_json")
                        if metadata_json:
                            try:
                                loaded_metadata = (
                                    json.loads(metadata_json)
                                    if isinstance(metadata_json, str)
                                    else metadata_json
                                )
                            except Exception:
                                loaded_metadata = None
                            if isinstance(loaded_metadata, dict):
                                for key in ("source_path", "working_path", "original_path", "local_path"):
                                    if key in loaded_metadata and loaded_metadata[key]:
                                        loaded_metadata[key] = _relativize_path(
                                            loaded_metadata.get(key), images_dir
                                        )
                                data["metadata_json"] = json.dumps(loaded_metadata, ensure_ascii=False)
                    return data

                _copy_table_rows(src_conn, dest_conn, table, transform_row=_transform)
                completed_steps += 1
                _emit_progress(f"Exported table: {table}.")

            dest_conn.commit()
            dest_conn.close()
        elif include_calibrations and source_db_path.exists():
            src_conn = _open_source_db_connection()

        if include_calibrations and not include_images:
            calibration_asset_files = _collect_calibration_asset_paths(src_conn, images_dir)

        if include_reference_values and ref_path.exists():
            with sqlite3.connect(ref_path) as source_reference, sqlite3.connect(
                portable_reference_path
            ) as portable_reference:
                source_reference.backup(portable_reference)
            with sqlite3.connect(portable_reference_path) as portable_reference:
                portable_reference.execute("PRAGMA journal_mode=DELETE")
                portable_reference.execute("PRAGMA secure_delete=ON")
                for table in (
                    "reference_cloud_sync_state",
                    "reference_cloud_tombstones",
                ):
                    exists = portable_reference.execute(
                        "SELECT 1 FROM sqlite_master "
                        "WHERE type='table' AND name=?",
                        (table,),
                    ).fetchone()
                    if exists is not None:
                        portable_reference.execute(f"DELETE FROM {table}")
                portable_reference.commit()
                portable_reference.execute("VACUUM")

        with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            if include_main_db and db_path.exists():
                _emit_progress("Adding database file...")
                zf.write(db_path, arcname="mushrooms.db")
                completed_steps += 1
                _emit_progress("Database file added.")
            if include_images and image_files:
                for idx, path in enumerate(image_files, start=1):
                    zf.write(path, arcname=_archive_image_arcname(path, images_dir))
                    completed_steps += 1
                    if idx == 1 or idx == len(image_files) or idx % 10 == 0:
                        _emit_progress(f"Adding images... ({idx}/{len(image_files)})")
            elif calibration_asset_files:
                for idx, path in enumerate(calibration_asset_files, start=1):
                    zf.write(path, arcname=_archive_image_arcname(path, images_dir))
                    completed_steps += 1
                    if idx == 1 or idx == len(calibration_asset_files) or idx % 10 == 0:
                        _emit_progress(
                            f"Adding calibration images... ({idx}/{len(calibration_asset_files)})"
                        )
            if include_calibrations and objectives_path.exists():
                _emit_progress("Adding objective profiles...")
                zf.write(objectives_path, arcname="objectives.json")
                completed_steps += 1
                _emit_progress("Objective profiles added.")
            if include_reference_values and ref_path.exists():
                _emit_progress("Adding reference values...")
                zf.write(portable_reference_path, arcname="reference_values.db")
                completed_steps += 1
                _emit_progress("Reference values added.")
        completed_steps = total_steps
        _emit_progress("Export complete.")
    finally:
        if src_conn is not None:
            src_conn.close()
        shutil.rmtree(temp_dir, ignore_errors=True)


# A bundle import merges another library's records into this one as new
# records, so it is a fork: mirror portable import and drop every cloud
# identity and sync-state value, then mint fresh sync keys. Without this two
# local rows can share one cloud_id.
_BUNDLE_OBSERVATION_CLEARED_FIELDS = (
    "cloud_id", "synced_at", "sync_error_code", "sync_error_message",
    "sync_blocked_reason", "sync_blocked_at", "mosaic_signature", "region_id",
    # A bundle's folder names a folder on the exporting computer; on this one
    # it could name any folder, which a later taxon edit would move.
    "folder_path",
)
_BUNDLE_IMAGE_CLEARED_FIELDS = ("cloud_id", "synced_at")
_BUNDLE_MEASUREMENT_CLEARED_FIELDS = ("cloud_id",)


def _unsafe_objective_key_map(
    src_cur: sqlite3.Cursor | None,
    objectives_path: Path,
    warnings: list[str],
    existing_keys=(),
) -> dict[str, str]:
    """Fresh local keys for bundled objective keys that are not plain names.

    An objective key names a folder under the calibrations folder, so a key
    that is an absolute path or holds ``..`` or a separator could later make
    deleting the objective remove an unrelated folder. Such keys, from
    ``objectives.json`` or ``calibrations.objective_key``, get a fresh key.
    """
    keys: set[str] = set()
    if objectives_path.exists():
        try:
            bundled = json.loads(objectives_path.read_text(encoding="utf-8"))
        except Exception:
            bundled = None
        if isinstance(bundled, dict):
            keys.update(str(key) for key in bundled)
    if src_cur is not None:
        try:
            src_cur.execute("SELECT DISTINCT objective_key FROM calibrations")
        except sqlite3.OperationalError:
            pass
        else:
            keys.update(
                str(row[0]).strip() for row in src_cur.fetchall()
                if row[0] is not None and str(row[0]).strip()
            )
    # A key that differs from another only in letter case, or in trailing
    # dots or spaces, names the same folder on macOS and Windows.
    accepted: set[str] = {str(key) for key in existing_keys}
    key_map: dict[str, str] = {}
    for key in sorted(keys):
        if not is_safe_objective_key(key) or aliases_existing_key(key, accepted):
            key_map[key] = fresh_objective_key(key)
            warnings.append(
                f"Replaced unsafe bundled objective key {key!r} with {key_map[key]!r}."
            )
        else:
            accepted.add(key)
    return key_map


def _bundle_row_dict(row: sqlite3.Row) -> dict:
    """A bundle row keyed by lower-case column name.

    SQLite matches column names case-insensitively, so a crafted bundle
    column such as ``Observation_Id`` would slip past the importer's checks
    on ``observation_id`` and still land in that destination column. Every
    destination column name is lower case.
    """
    data: dict = {}
    for key in row.keys():
        canonical = str(key).lower()
        if canonical in data:
            raise ValueError(f"Bundle row has duplicate column {key!r}.")
        data[canonical] = row[key]
    return data


def _table_column_names(cursor: sqlite3.Cursor, table: str) -> set[str]:
    try:
        cursor.execute(f"PRAGMA table_info({table})")
    except sqlite3.OperationalError:
        return set()
    return {str(row[1] or "").strip() for row in cursor.fetchall() if str(row[1] or "").strip()}


def _fork_bundle_row(data: dict, dest_columns: set[str], cleared_fields: tuple[str, ...]) -> None:
    for field in cleared_fields:
        if field in data or field in dest_columns:
            data[field] = None
    if "sync_key" in data or "sync_key" in dest_columns:
        data["sync_key"] = new_sync_key()
    # A forked row is a new record: never a candidate for legacy recovery.
    if "legacy_recovery_pending" in data or "legacy_recovery_pending" in dest_columns:
        data["legacy_recovery_pending"] = 0


def import_database_bundle(
    zip_path: str,
    *,
    include_observations: bool = True,
    include_images: bool = True,
    include_measurements: bool = True,
    include_calibrations: bool = True,
    include_reference_values: bool = True,
) -> dict:
    """Import selected data from a bundle into the current DB."""
    if include_measurements:
        include_images = True
    if include_images:
        include_observations = True

    temp_dir = Path(tempfile.mkdtemp())
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(temp_dir)

        src_db_path = temp_dir / "mushrooms.db"
        if any([include_observations, include_images, include_measurements, include_calibrations]):
            if not src_db_path.exists():
                raise FileNotFoundError("No mushrooms.db found in bundle.")

        src_images_dir = temp_dir / "images"
        dest_images_dir = get_images_dir()
        if include_images or include_calibrations:
            dest_images_dir.mkdir(parents=True, exist_ok=True)
        warnings: list[str] = []
        # One copy per bundled file, however many rows reference it.
        copied_assets: dict[Path, Path] = {}

        src_conn = None
        src_cur = None
        if src_db_path.exists():
            src_conn = sqlite3.connect(src_db_path)
            src_conn.row_factory = sqlite3.Row
            src_cur = src_conn.cursor()

        dest_conn = get_connection()
        dest_conn.row_factory = sqlite3.Row
        dest_cur = dest_conn.cursor()

        existing_objective_keys: set[str] = set()
        if include_calibrations:
            existing_objective_keys.update(str(key) for key in load_objectives())
            try:
                existing_objective_keys.update(
                    str(row[0]) for row in dest_cur.execute(
                        "SELECT DISTINCT objective_key FROM calibrations "
                        "WHERE objective_key IS NOT NULL"
                    ).fetchall()
                )
            except sqlite3.OperationalError:
                pass
        objective_key_map = _unsafe_objective_key_map(
            src_cur, temp_dir / "objectives.json", warnings, existing_objective_keys
        )

        obs_map: dict[int, int] = {}
        img_map: dict[int, int] = {}
        skipped_orphan_images = 0
        meas_map: dict[int, int] = {}
        imported_calibrations = 0
        imported_refs = 0
        imported_objectives = 0
        fallback_objectives: dict[str, dict] = {}
        image_table_columns: set[str] = set()
        calibration_table_columns: set[str] = set()
        calibration_asset_table_columns: set[str] = set()
        existing_calibration_uuids: set[str] = set()
        existing_calibration_asset_uuids: set[str] = set()
        calibration_id_map: dict[int, int] = {}
        calibration_uuid_map: dict[str, int] = {}

        if (include_images or include_measurements) and src_cur is not None:
            try:
                dest_cur.execute("PRAGMA table_info(images)")
                image_table_columns = {
                    str(row[1] or "").strip()
                    for row in dest_cur.fetchall()
                    if str(row[1] or "").strip()
                }
            except sqlite3.OperationalError:
                image_table_columns = set()

        if include_calibrations and src_cur is not None:
            try:
                dest_cur.execute("PRAGMA table_info(calibrations)")
                calibration_table_columns = {row[1] for row in dest_cur.fetchall()}
            except sqlite3.OperationalError:
                calibration_table_columns = set()

            try:
                dest_cur.execute("PRAGMA table_info(calibration_assets)")
                calibration_asset_table_columns = {row[1] for row in dest_cur.fetchall()}
            except sqlite3.OperationalError:
                calibration_asset_table_columns = set()

            if "calibration_uuid" in calibration_table_columns:
                try:
                    dest_cur.execute(
                        """
                        SELECT calibration_uuid
                        FROM calibrations
                        WHERE calibration_uuid IS NOT NULL
                          AND TRIM(calibration_uuid) != ''
                        """
                    )
                    existing_calibration_uuids = {
                        str(row[0]).strip()
                        for row in dest_cur.fetchall()
                        if row[0] is not None and str(row[0]).strip()
                    }
                except sqlite3.OperationalError:
                    existing_calibration_uuids = set()

            if "asset_uuid" in calibration_asset_table_columns:
                try:
                    dest_cur.execute(
                        """
                        SELECT asset_uuid
                        FROM calibration_assets
                        WHERE asset_uuid IS NOT NULL
                          AND TRIM(asset_uuid) != ''
                        """
                    )
                    existing_calibration_asset_uuids = {
                        str(row[0]).strip()
                        for row in dest_cur.fetchall()
                        if row[0] is not None and str(row[0]).strip()
                    }
                except sqlite3.OperationalError:
                    existing_calibration_asset_uuids = set()

        if include_observations and src_cur is not None:
            observation_table_columns = _table_column_names(dest_cur, "observations")
            src_cur.execute("SELECT * FROM observations ORDER BY id")
            for row in src_cur.fetchall():
                data = _bundle_row_dict(row)
                data.pop("id", None)
                _fork_bundle_row(
                    data, observation_table_columns, _BUNDLE_OBSERVATION_CLEARED_FIELDS
                )
                if "sync_status" in data or "sync_status" in observation_table_columns:
                    data["sync_status"] = "local"
                # B2 sync state belongs to this library's own binding.
                for state_column in ("sync_edit_seq", "sync_link_generation", "sync_held", "sync_child_pending"):
                    if state_column in data:
                        data[state_column] = 0
                if "portable_cloud_identity_pending" in observation_table_columns:
                    data["portable_cloud_identity_pending"] = 1
                columns = [k for k in data.keys()]
                values = [data[k] for k in columns]
                placeholders = ", ".join(["?"] * len(columns))
                dest_cur.execute(
                    f"INSERT INTO observations ({', '.join(columns)}) VALUES ({placeholders})",
                    values
                )
                obs_map[row["id"]] = dest_cur.lastrowid

        # ``observation_reference_uses`` lives in the main DB. Import
        # after observations so we can remap ``observation_id``. The
        # ``id`` UUID is preserved and used as an idempotency key. Cross-
        # database FK to ``reference_measurement_sets`` is enforced later
        # in the reference-DB step and reported as a warning for any
        # remaining unresolved attachments rather than silently dropping
        # historical evidence.
        imported_ref_uses = 0
        updated_ref_uses = 0
        preserved_dangling_use_ids: list[str] = []
        if include_observations and src_cur is not None:
            init_observation_reference_uses_schema(dest_conn)
            uses_exists = src_cur.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' "
                "AND name='observation_reference_uses'"
            ).fetchone()
            if uses_exists:
                for row in src_cur.execute(
                    "SELECT * FROM observation_reference_uses ORDER BY id"
                ).fetchall():
                    data = _bundle_row_dict(row)
                    use_id = data.get("id")
                    src_observation_id = data.get("observation_id")
                    if src_observation_id in obs_map:
                        data["observation_id"] = obs_map[src_observation_id]
                    else:
                        warnings.append(
                            "Skipped observation_reference_use for missing observation "
                            f"{src_observation_id!r}."
                        )
                        continue
                    existing_use = dest_cur.execute(
                        "SELECT id, reference_revision FROM observation_reference_uses "
                        "WHERE id = ?",
                        (use_id,),
                    ).fetchone()
                    columns = [k for k in data.keys()]
                    values = [data[k] for k in columns]
                    if existing_use is None:
                        placeholders = ", ".join("?" for _ in columns)
                        dest_cur.execute(
                            f"INSERT INTO observation_reference_uses "
                            f"({', '.join(columns)}) VALUES ({placeholders})",
                            values,
                        )
                        imported_ref_uses += 1
                    else:
                        src_rev = int(data.get("reference_revision") or 0)
                        dest_rev = int(existing_use["reference_revision"] or 0)
                        if src_rev > dest_rev:
                            assignments = ", ".join(
                                f"{col} = ?" for col in columns if col != "id"
                            )
                            update_values = [
                                data[col] for col in columns if col != "id"
                            ]
                            update_values.append(use_id)
                            dest_cur.execute(
                                f"UPDATE observation_reference_uses "
                                f"SET {assignments} WHERE id = ?",
                                update_values,
                            )
                            record_use_mutation_intent(dest_conn, str(use_id))
                            updated_ref_uses += 1
                    preserved_dangling_use_ids.append(str(use_id))

        if (include_images or include_measurements) and src_cur is not None:
            src_cur.execute("SELECT * FROM images ORDER BY id")
            for row in src_cur.fetchall():
                data = _bundle_row_dict(row)
                old_image_id = data.pop("id", None)
                old_obs_id = data.get("observation_id")
                if include_observations and old_obs_id in obs_map:
                    data["observation_id"] = obs_map[old_obs_id]
                elif include_observations and old_obs_id is not None:
                    # The parent is not in the bundle: keeping the source id
                    # would attach the image to whichever local observation
                    # has that number. Its measurements and annotations are
                    # skipped below because the image does not map.
                    warnings.append(
                        "Skipped image for missing observation "
                        f"{old_obs_id!r}: {data.get('filepath')}"
                    )
                    skipped_orphan_images += 1
                    continue
                elif not include_observations:
                    data["observation_id"] = None
                if not include_calibrations:
                    data["calibration_id"] = None
                if data.get("objective_name") in objective_key_map:
                    data["objective_name"] = objective_key_map[data["objective_name"]]

                restored_path = _restore_archive_asset(
                    data.get("filepath"),
                    src_images_dir,
                    dest_images_dir,
                    copy_file=include_images,
                    warnings=warnings,
                    warning_label="image file",
                    copied=copied_assets,
                )
                if restored_path is not None:
                    data["filepath"] = restored_path

                restored_original = _restore_archive_asset(
                    data.get("original_filepath"),
                    src_images_dir,
                    dest_images_dir,
                    copy_file=include_images,
                    warnings=warnings,
                    warning_label="original image file",
                    copied=copied_assets,
                )
                if restored_original is not None:
                    data["original_filepath"] = restored_original

                _backfill_imported_image_provenance(data, image_table_columns)
                _fork_bundle_row(data, image_table_columns, _BUNDLE_IMAGE_CLEARED_FIELDS)

                columns = [k for k in data.keys()]
                values = [data[k] for k in columns]
                placeholders = ", ".join(["?"] * len(columns))
                dest_cur.execute(
                    f"INSERT INTO images ({', '.join(columns)}) VALUES ({placeholders})",
                    values
                )
                img_map[old_image_id] = dest_cur.lastrowid

        if include_measurements and src_cur is not None:
            # A bundle whose images were all skipped as orphans still imports
            # its observations; their measurements are skipped with them.
            if not img_map and not skipped_orphan_images:
                raise ValueError("Cannot import measurements without images.")
            measurement_table_columns = _table_column_names(dest_cur, "spore_measurements")
            src_cur.execute("SELECT * FROM spore_measurements ORDER BY id")
            for row in src_cur.fetchall():
                data = _bundle_row_dict(row)
                old_id = data.pop("id", None)
                old_image_id = data.get("image_id")
                if old_image_id in img_map:
                    data["image_id"] = img_map[old_image_id]
                else:
                    warnings.append(
                        f"Skipped measurement {old_id!r} for missing image {old_image_id!r}."
                    )
                    continue
                _fork_bundle_row(
                    data, measurement_table_columns, _BUNDLE_MEASUREMENT_CLEARED_FIELDS
                )
                columns = [k for k in data.keys()]
                values = [data[k] for k in columns]
                placeholders = ", ".join(["?"] * len(columns))
                dest_cur.execute(
                    f"INSERT INTO spore_measurements ({', '.join(columns)}) VALUES ({placeholders})",
                    values
                )
                meas_map[old_id] = dest_cur.lastrowid

            src_cur.execute("SELECT * FROM spore_annotations ORDER BY id")
            for row in src_cur.fetchall():
                data = _bundle_row_dict(row)
                data.pop("id", None)
                old_image_id = data.get("image_id")
                old_meas_id = data.get("measurement_id")
                if old_image_id in img_map:
                    data["image_id"] = img_map[old_image_id]
                else:
                    continue
                if old_meas_id in meas_map:
                    data["measurement_id"] = meas_map[old_meas_id]
                else:
                    data["measurement_id"] = None
                columns = [k for k in data.keys()]
                values = [data[k] for k in columns]
                placeholders = ", ".join(["?"] * len(columns))
                dest_cur.execute(
                    f"INSERT INTO spore_annotations ({', '.join(columns)}) VALUES ({placeholders})",
                    values
                )

        if include_calibrations and src_cur is not None:
            src_cur.execute("SELECT * FROM calibrations ORDER BY id")
            for row in src_cur.fetchall():
                data = _bundle_row_dict(row)
                old_calibration_id = data.pop("id", None)
                objective_key = str(data.get("objective_key") or "").strip()
                if objective_key in objective_key_map:
                    objective_key = objective_key_map[objective_key]
                    data["objective_key"] = objective_key
                calibration_uuid = None
                if "calibration_uuid" in calibration_table_columns:
                    calibration_uuid = str(data.get("calibration_uuid") or "").strip()
                    if not calibration_uuid:
                        calibration_uuid = str(uuid.uuid4())
                    if calibration_uuid in existing_calibration_uuids:
                        existing_row = dest_cur.execute(
                            "SELECT id FROM calibrations WHERE calibration_uuid = ?",
                            (calibration_uuid,),
                        ).fetchone()
                        if existing_row and existing_row[0] is not None:
                            if old_calibration_id is not None:
                                try:
                                    calibration_id_map[int(old_calibration_id)] = int(existing_row[0])
                                except (TypeError, ValueError):
                                    pass
                            calibration_uuid_map[calibration_uuid] = int(existing_row[0])
                        warnings.append(
                            f"Skipped calibration import for duplicate calibration_uuid {calibration_uuid}."
                        )
                        continue
                    data["calibration_uuid"] = calibration_uuid
                else:
                    data.pop("calibration_uuid", None)

                restored_image = _restore_archive_asset(
                    data.get("image_filepath"),
                    src_images_dir,
                    dest_images_dir,
                    copy_file=True,
                    warnings=warnings,
                    warning_label="calibration image",
                    copied=copied_assets,
                )
                if restored_image is not None:
                    data["image_filepath"] = restored_image

                measurements_json = data.get("measurements_json")
                if measurements_json:
                    try:
                        loaded = json.loads(measurements_json)
                    except Exception:
                        loaded = None
                    if isinstance(loaded, dict):
                        _restore_calibration_metadata_paths(
                            loaded,
                            src_images_dir,
                            dest_images_dir,
                            warnings=warnings,
                            copied=copied_assets,
                        )
                        data["measurements_json"] = json.dumps(loaded, ensure_ascii=False)

                if objective_key and objective_key not in fallback_objectives:
                    fallback_objectives[objective_key] = {
                        "microns_per_pixel": data.get("microns_per_pixel"),
                        "target_sampling_pct": data.get("target_sampling_pct"),
                        "resample_scale_factor": data.get("resample_scale_factor"),
                    }

                columns = [k for k in data.keys()]
                values = [data[k] for k in columns]
                placeholders = ", ".join(["?"] * len(columns))
                dest_cur.execute(
                    f"INSERT INTO calibrations ({', '.join(columns)}) VALUES ({placeholders})",
                    values
                )
                new_calibration_id = int(dest_cur.lastrowid or 0)
                if old_calibration_id is not None and new_calibration_id > 0:
                    try:
                        calibration_id_map[int(old_calibration_id)] = new_calibration_id
                    except (TypeError, ValueError):
                        pass
                if "calibration_uuid" in calibration_table_columns and calibration_uuid:
                    calibration_uuid_map[calibration_uuid] = new_calibration_id
                if "calibration_uuid" in calibration_table_columns:
                    existing_calibration_uuids.add(data["calibration_uuid"])
                imported_calibrations += 1

            if calibration_asset_table_columns:
                try:
                    src_cur.execute("SELECT * FROM calibration_assets ORDER BY id")
                except sqlite3.OperationalError:
                    pass
                else:
                    for row in src_cur.fetchall():
                        data = _bundle_row_dict(row)
                        old_asset_id = data.pop("id", None)
                        source_calibration_id = data.get("calibration_id")
                        try:
                            source_calibration_id_int = (
                                int(source_calibration_id) if source_calibration_id is not None else None
                            )
                        except (TypeError, ValueError):
                            source_calibration_id_int = None
                        source_calibration_uuid = str(data.get("calibration_uuid") or "").strip()

                        dest_calibration_id = None
                        if source_calibration_id_int is not None:
                            dest_calibration_id = calibration_id_map.get(source_calibration_id_int)
                        if dest_calibration_id is None and source_calibration_uuid:
                            dest_calibration_id = calibration_uuid_map.get(source_calibration_uuid)
                        if dest_calibration_id is None and source_calibration_uuid:
                            row_match = dest_cur.execute(
                                "SELECT id FROM calibrations WHERE calibration_uuid = ?",
                                (source_calibration_uuid,),
                            ).fetchone()
                            if row_match and row_match[0] is not None:
                                dest_calibration_id = int(row_match[0])
                                calibration_uuid_map[source_calibration_uuid] = dest_calibration_id
                        if dest_calibration_id is None:
                            warnings.append(
                                "Skipped calibration asset import for missing calibration link: "
                                f"{source_calibration_uuid or source_calibration_id!r}."
                            )
                            continue

                        data["calibration_id"] = dest_calibration_id
                        if "calibration_uuid" in calibration_asset_table_columns:
                            if not source_calibration_uuid:
                                row_match = dest_cur.execute(
                                    "SELECT calibration_uuid FROM calibrations WHERE id = ?",
                                    (dest_calibration_id,),
                                ).fetchone()
                                if row_match and row_match[0] is not None:
                                    data["calibration_uuid"] = str(row_match[0]).strip() or None
                            else:
                                data["calibration_uuid"] = source_calibration_uuid
                        else:
                            data.pop("calibration_uuid", None)

                        data["local_path"] = _restore_archive_asset(
                            data.get("local_path"),
                            src_images_dir,
                            dest_images_dir,
                            copy_file=include_calibrations,
                            warnings=warnings,
                            warning_label="calibration asset file",
                            copied=copied_assets,
                        )
                        data["original_path"] = _restore_archive_asset(
                            data.get("original_path"),
                            src_images_dir,
                            dest_images_dir,
                            copy_file=include_calibrations,
                            warnings=warnings,
                            warning_label="calibration asset original file",
                            copied=copied_assets,
                        )
                        # Backups and exports read file paths from the asset
                        # metadata too: rebase them like the row's own paths.
                        asset_metadata = data.get("metadata_json")
                        if asset_metadata:
                            try:
                                loaded_asset_metadata = json.loads(asset_metadata)
                            except Exception:
                                loaded_asset_metadata = None
                            if isinstance(loaded_asset_metadata, dict):
                                _restore_metadata_entry_paths(
                                    loaded_asset_metadata,
                                    _ASSET_METADATA_PATH_KEYS,
                                    src_images_dir,
                                    dest_images_dir,
                                    warnings=warnings,
                                    copied=copied_assets,
                                )
                                data["metadata_json"] = json.dumps(
                                    loaded_asset_metadata, ensure_ascii=False
                                )
                            else:
                                # Unreadable metadata cannot be checked.
                                data["metadata_json"] = "{}"
                        asset_uuid = str(data.get("asset_uuid") or "").strip()
                        if not asset_uuid:
                            asset_uuid = str(uuid.uuid4())
                            data["asset_uuid"] = asset_uuid
                        if asset_uuid and asset_uuid in existing_calibration_asset_uuids:
                            warnings.append(
                                f"Skipped calibration asset import for duplicate asset_uuid {asset_uuid}."
                            )
                            continue

                        if asset_uuid and "asset_uuid" in calibration_asset_table_columns:
                            existing_calibration_asset_uuids.add(asset_uuid)
                        columns = [k for k in data.keys()]
                        values = [data[k] for k in columns]
                        placeholders = ", ".join(["?"] * len(columns))
                        dest_cur.execute(
                            f"INSERT INTO calibration_assets ({', '.join(columns)}) VALUES ({placeholders})",
                            values,
                        )

            objectives_bundle_path = temp_dir / "objectives.json"
            existing_objectives = load_objectives()
            merged_objectives = dict(existing_objectives)
            if objectives_bundle_path.exists():
                try:
                    bundled_objectives = json.loads(objectives_bundle_path.read_text(encoding="utf-8"))
                except Exception:
                    bundled_objectives = None
                if isinstance(bundled_objectives, dict):
                    for key, value in bundled_objectives.items():
                        if not isinstance(value, dict):
                            continue
                        key = objective_key_map.get(str(key), str(key))
                        merged_objectives[key] = dict(value)
                    imported_objectives = len(
                        {
                            str(key)
                            for key, value in bundled_objectives.items()
                            if isinstance(value, dict)
                        }
                    )
            for key, value in fallback_objectives.items():
                if key not in merged_objectives:
                    merged_objectives[key] = dict(value)
                    imported_objectives += 1
            if merged_objectives != existing_objectives:
                save_objectives(merged_objectives)

        imported_library_rows = {name: 0 for name in _REFERENCE_LIBRARY_TABLES}
        updated_library_rows = {name: 0 for name in _REFERENCE_LIBRARY_TABLES}
        measurement_set_rejections = {
            name: 0 for name in _MEASUREMENT_SET_SURFACED_OUTCOMES
        }
        if include_reference_values:
            ref_path = temp_dir / "reference_values.db"
            if ref_path.exists():
                ref_src = sqlite3.connect(ref_path)
                ref_src.row_factory = sqlite3.Row
                ref_cur = ref_src.cursor()
                ref_dest = get_reference_connection()
                ref_dest.row_factory = sqlite3.Row
                init_reference_library_schema(ref_dest)
                ref_dest_cur = ref_dest.cursor()
                existing_ref_keys = {
                    _normalize_reference_row_key(dict(row))
                    for row in ref_dest_cur.execute("SELECT * FROM reference_values").fetchall()
                }
                ref_cur.execute("SELECT * FROM reference_values ORDER BY id")
                for row in ref_cur.fetchall():
                    data = dict(row)
                    row_key = _normalize_reference_row_key(data)
                    if row_key in existing_ref_keys:
                        continue
                    data.pop("id", None)
                    columns = [k for k in data.keys()]
                    values = [data[k] for k in columns]
                    placeholders = ", ".join(["?"] * len(columns))
                    ref_dest_cur.execute(
                        f"INSERT INTO reference_values ({', '.join(columns)}) VALUES ({placeholders})",
                        values,
                    )
                    existing_ref_keys.add(row_key)
                    imported_refs += 1

                # Import normalized library tables in parent → child order.
                # Upserts are keyed by UUID and revision-aware: incoming rows
                # only replace destination rows when their revision is higher,
                # so re-importing the same bundle is a safe no-op.
                for library_table in _REFERENCE_LIBRARY_TABLES:
                    table_exists = ref_cur.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                        (library_table,),
                    ).fetchone()
                    if not table_exists:
                        continue
                    for src_lib_row in ref_cur.execute(
                        f"SELECT * FROM {library_table}"
                    ).fetchall():
                        outcome = _upsert_library_row_by_revision(
                            dict(src_lib_row),
                            ref_dest,
                            table=library_table,
                        )
                        if outcome == "inserted":
                            imported_library_rows[library_table] += 1
                        elif outcome == "updated":
                            updated_library_rows[library_table] += 1
                        elif outcome in measurement_set_rejections:
                            measurement_set_rejections[outcome] += 1
                            warnings.append(
                                "Did not import reference measurement set "
                                f"{src_lib_row['id']!r}: {outcome}."
                            )
                if ref_cur.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                    (_REFERENCE_FORK_TABLE,),
                ).fetchone():
                    for source in ref_cur.execute(
                        "SELECT * FROM curated_reference_forks ORDER BY curated_measurement_set_id,bundle_revision"
                    ).fetchall():
                        source = dict(source)
                        validate_frozen_curated_provenance(
                            source["source_envelope_json"], source["source_sha256"],
                            curated_measurement_set_id=source["curated_measurement_set_id"],
                            bundle_revision=source["bundle_revision"],
                            sporely_taxon_id=source["sporely_taxon_id"],
                        )
                        existing = ref_dest_cur.execute(
                            "SELECT * FROM curated_reference_forks WHERE curated_measurement_set_id=? AND bundle_revision=?",
                            (source["curated_measurement_set_id"], source["bundle_revision"]),
                        ).fetchone()
                        if existing is not None:
                            immutable = (
                                "sporely_taxon_id", "reference_work_id", "taxon_treatment_id",
                                "reference_measurement_set_id",
                            )
                            if any(existing[key] != source[key] for key in immutable) or not same_fork_provenance(
                                existing["source_envelope_json"], existing["source_sha256"],
                                source["source_envelope_json"], source["source_sha256"],
                            ):
                                raise ValueError("curated reference fork provenance conflicts during import")
                            continue
                        columns = [key for key in source]
                        ref_dest_cur.execute(
                            f"INSERT INTO curated_reference_forks ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
                            [source[key] for key in columns],
                        )
                ref_dest.commit()
                ref_dest.close()
                ref_src.close()

        # Detect and report — but do not drop — observation reference
        # uses whose measurement-set UUID is missing from the
        # destination library after the whole import completes. The row
        # itself is preserved because it carries a public-safe snapshot
        # of the reference at the time of attachment; losing that
        # historical evidence is a much worse outcome than a visible
        # warning.
        unresolved_ref_uses: list[str] = []
        if preserved_dangling_use_ids:
            ref_dest_check = get_reference_connection()
            try:
                ref_dest_check.row_factory = sqlite3.Row
                init_reference_library_schema(ref_dest_check)
                unresolved_ref_uses = _find_unresolved_ref_use_set_ids(
                    dest_conn,
                    ref_dest_check,
                )
            finally:
                ref_dest_check.close()
            if unresolved_ref_uses:
                warnings.append(
                    "Preserved "
                    f"{len(unresolved_ref_uses)} observation_reference_use(s) "
                    "with missing library measurement sets after import "
                    "(snapshots retained; run reference-library repair to "
                    "restore or reattach the source records)."
                )

        dest_conn.commit()
        return {
            "observations": len(obs_map),
            "images": len(img_map),
            "measurements": len(meas_map),
            "calibrations": imported_calibrations,
            "objectives": imported_objectives,
            "reference_values": imported_refs,
            "reference_works": imported_library_rows["reference_works"],
            "reference_taxon_treatments": imported_library_rows[
                "reference_taxon_treatments"
            ],
            "reference_measurement_sets": imported_library_rows[
                "reference_measurement_sets"
            ],
            "reference_library_updates": updated_library_rows,
            "reference_measurement_set_rejections": measurement_set_rejections,
            "observation_reference_uses": imported_ref_uses,
            "observation_reference_uses_updated": updated_ref_uses,
            "unresolved_observation_reference_uses": unresolved_ref_uses,
            "warnings": warnings,
        }
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)
